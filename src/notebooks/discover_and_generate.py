# Databricks notebook source
from datalake_socotec.utils.spark_utils import get_spark_session
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
import os
from delta.tables import DeltaTable
from databricks.sdk.runtime import dbutils
import json
import io, csv
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.user_credential import UserCredential



# COMMAND ----------
def get_metadata_for_catalog(spark: SparkSession, catalog: str, schema: str) -> DataFrame:
    """
    Récupère les métadonnées des tables et colonnes avec PySpark.
    """
    # Tables
    tables_df = (
        spark.table(f"{catalog}.information_schema.tables")
        .filter(F.col("table_schema") == schema)
        .select(
            F.lit(catalog).alias("catalog_name"),
            F.col("table_schema"),
            F.col("table_name"),
            F.lit(None).cast("string").alias("column_name"),
            F.col("comment"),
            F.lit("table").alias("type")
        )
    )
    
    # Colonnes
    columns_df = (
        spark.table(f"{catalog}.information_schema.columns")
        .filter(F.col("table_schema") == schema)
        .select(
            F.lit(catalog).alias("catalog_name"),
            F.col("table_schema"),
            F.col("table_name"),
            F.col("column_name"),
            F.col("comment"),
            F.lit("column").alias("type")
        )
    )
    
    return tables_df.unionByName(columns_df)

def generate_column_comments_with_retry(df_metadata: DataFrame, max_retries: int = 3) -> DataFrame:
    """Génère les commentaires pour les colonnes avec vérification et relance."""
    
    # Colonnes à traiter initialement (sans commentaire)
    original_columns_to_process = (
        df_metadata
        .filter(
            (F.col("type") == "column") &
            ((F.col("comment").isNull()) | (F.trim(F.col("comment")) == ""))
        )
        .select("catalog_name", "table_schema", "table_name", "column_name")
    )
    
    original_count = original_columns_to_process.count()
    print(f"{original_count} colonnes à traiter initialement")
    
    all_generated_comments = None
    retry_count = 0
    
    # Colonnes restantes à traiter
    remaining_columns = original_columns_to_process
    
    while retry_count < max_retries:
        current_count = remaining_columns.count()
        if current_count == 0:
            print("Toutes les colonnes ont des commentaires générés !")
            break
            
        print(f"Tentative {retry_count + 1}/{max_retries} - {current_count} colonnes à traiter")
        
        # Regrouper par table pour l'appel IA
        columns_grouped = (
            remaining_columns
            .groupBy("catalog_name", "table_schema", "table_name")
            .agg(F.collect_list("column_name").alias("cols"))
        )
        
        # Générer le prompt
        columns_with_prompt = (
            columns_grouped
            .withColumn("prompt",
                F.concat(
                    F.lit("For table "), F.col("table_name"),
                    F.lit(" (schema "), F.col("table_schema"),
                    F.lit(", catalog "), F.col("catalog_name"),
                    F.lit("), write one SHORT sentence (≤20 words) per column. "),
                    F.lit('Return JSON array [{"column":"NAME","comment":"TEXT"}] — no prose, JSON only. '),
                    F.lit("Columns: "),
                    F.concat_ws(", ", F.col("cols"))
                ))
        )
        
        # Appel à l'IA et nettoyage du JSON
        ai_response = (
            columns_with_prompt
            .repartition(32)
            .withColumn("raw_response",
                F.expr("ai_query('databricks-claude-sonnet-4', prompt, MAP('LANGUAGE','en','temperature','0.2'))"))
            .withColumn("json_clean",
                F.trim(
                    F.regexp_replace(
                        F.regexp_replace(
                            F.regexp_replace(
                                F.col("raw_response").cast("string"),
                                r"(?s)^```(?:json)?\s*", ""
                            ),
                            r"\s*```$", ""
                        ),
                        r",\s*([\]}])", r"\1"
                    )
                ))
        )
        
        # Schema pour le parsing JSON
        json_schema = ArrayType(
            StructType([
                StructField("column", StringType(), True),
                StructField("comment", StringType(), True)
            ])
        )
        
        # Parser le JSON et exploser en lignes
        current_batch_comments = (
            ai_response
            .withColumn("parsed_json", F.from_json("json_clean", json_schema))
            .select("catalog_name", "table_schema", "table_name",
                    F.explode_outer("parsed_json").alias("col_data"))
            .select(
                "catalog_name", "table_schema", "table_name",
                F.col("col_data.column").alias("column_name"),
                F.col("col_data.comment").alias("gen_comment")
            )
            # Filtrer les commentaires valides (non vides et non null)
            .filter(
                (F.col("gen_comment").isNotNull()) &
                (F.trim(F.col("gen_comment")) != "") &
                (F.col("column_name").isNotNull())
            )
        )
        
        current_generated_count = current_batch_comments.count()
        print(f"{current_generated_count} commentaires générés dans cette tentative")
        
        # Accumuler tous les commentaires générés
        if all_generated_comments is None:
            all_generated_comments = current_batch_comments
        else:
            all_generated_comments = all_generated_comments.unionByName(current_batch_comments)
        
        # Identifier les colonnes qui n'ont toujours pas de commentaires
        remaining_columns = (
            remaining_columns
            .join(
                current_batch_comments.select("catalog_name", "table_schema", "table_name", "column_name"),
                ["catalog_name", "table_schema", "table_name", "column_name"],
                "left_anti"  # Garde seulement les lignes qui ne matchent pas
            )
        )
        
        retry_count += 1
    
    # Vérification finale
    final_remaining = remaining_columns.count()
    if final_remaining > 0:
        print(f"{final_remaining} colonnes n'ont toujours pas de commentaires après {max_retries} tentatives")
    
    total_generated = all_generated_comments.count() if all_generated_comments else 0
    success_rate = (total_generated / original_count * 100) if original_count > 0 else 100
    print(f"Taux de réussite: {success_rate:.1f}% ({total_generated}/{original_count})")
    
    return all_generated_comments if all_generated_comments else original_columns_to_process.limit(0)


def generate_table_comments(df_metadata: DataFrame) -> DataFrame:
    """Génère les commentaires pour les tables sans description."""
    
    # Récupérer les colonnes par table pour le contexte
    columns_context = (
        df_metadata
        .filter(F.col("type") == "column")
        .groupBy("catalog_name", "table_schema", "table_name")
        .agg(F.collect_list("column_name").alias("all_columns"))
    )
    
    # Tables à traiter (sans commentaire)
    tables_to_process = (
        df_metadata
        .filter(
            (F.col("type") == "table") &
            ((F.col("comment").isNull()) | (F.trim(F.col("comment")) == ""))
        )
        .select("catalog_name", "table_schema", "table_name")
        .distinct()
    )
    
    # Joindre avec le contexte des colonnes
    tables_with_context = (
        tables_to_process
        .join(columns_context, ["catalog_name", "table_schema", "table_name"], "left")

    )
    
    # Générer le prompt et appeler l'IA
    tables_with_comments = (
        tables_with_context
        .withColumn("prompt",
            F.concat(
                F.lit("In ≤70 words, describe the purpose and role of table "),
                F.col("table_name"),
                F.lit(" (schema "), F.col("table_schema"),
                F.lit(", catalog "), F.col("catalog_name"), F.lit("). "),
                F.lit("Do not start with 'The table'. "),
                F.lit("Columns (context only, do not describe): "),
                F.concat_ws(", ", F.col("all_columns"))
            ))
        .withColumn("gen_comment",
            F.expr("ai_query('databricks-claude-sonnet-4', prompt, MAP('LANGUAGE','en','temperature','0.2','max_tokens','120'))"))
        .select("catalog_name", "table_schema", "table_name", "gen_comment")
    )
    
    return tables_with_comments


def generate_column_comments(df_metadata: DataFrame) -> DataFrame:
    """Génère les commentaires pour les colonnes sans description."""
    
    # Colonnes à traiter (sans commentaire), regroupées par table
    columns_to_process = (
        df_metadata
        .filter(
            (F.col("type") == "column") &
            ((F.col("comment").isNull()) | (F.trim(F.col("comment")) == ""))
        )
        .groupBy("catalog_name", "table_schema", "table_name")
        .agg(F.collect_list("column_name").alias("cols"))
    )
    
    # Générer le prompt
    columns_with_prompt = (
        columns_to_process
        .withColumn("prompt",
            F.concat(
                F.lit("For table "), F.col("table_name"),
                F.lit(" (schema "), F.col("table_schema"),
                F.lit(", catalog "), F.col("catalog_name"),
                F.lit("), write one SHORT sentence (≤20 words) per column. "),
                F.lit('Return JSON array [{"column":"NAME","comment":"TEXT"}] — no prose, JSON only. '),
                F.lit("Columns: "),
                F.concat_ws(", ", F.col("cols"))
            ))
    )
    
    # Appel à l'IA et nettoyage du JSON
    ai_response = (
        columns_with_prompt
        .repartition(32)
        .withColumn("raw_response",
            F.expr("ai_query('databricks-claude-sonnet-4', prompt, MAP('LANGUAGE','en','temperature','0.2'))"))
        .withColumn("json_clean",
            F.trim(
                F.regexp_replace(
                    F.regexp_replace(
                        F.regexp_replace(
                            F.col("raw_response").cast("string"),
                            r"(?s)^```(?:json)?\s*", ""
                        ),
                        r"\s*```$", ""
                    ),
                    r",\s*([\]}])", r"\1"
                )
            ))
    )
    
    # Schema pour le parsing JSON
    json_schema = ArrayType(
        StructType([
            StructField("column", StringType(), True),
            StructField("comment", StringType(), True)
        ])
    )
    
    # Parser le JSON et exploser en lignes
    columns_exploded = (
        ai_response
        .withColumn("parsed_json", F.from_json("json_clean", json_schema))
        .select("catalog_name", "table_schema", "table_name",
                F.explode_outer("parsed_json").alias("col_data"))
        .select(
            "catalog_name", "table_schema", "table_name",
            F.col("col_data.column").alias("column_name"),
            F.col("col_data.comment").alias("gen_comment")
        )
    )


    
    return columns_exploded

"""
def create_csv_share_point(rows: dict):
    # --- PARAMS SHAREPOINT (ton style) ---
    site_url = "https://socotecgroup.sharepoint.com"
    site_name = "sites/cataloguededonnes"
    relative_folder_path = "/sites/cataloguededonnes/Shared Documents/DataCatalog" 

    # Secrets (Databricks)
    secrets = json.loads(dbutils.secrets.get(scope="sharepoint_credentials", key="prod_datalake_user"))
    username = secrets["username"]
    password = secrets["password"]


    # --- UPLOAD CSV ---
    def upload_csv(ctx: ClientContext, server_relative_folder: str, filename: str, rows: list, delimiter: str = ";") -> str:
        
        rows: liste de dicts avec clés: object_name, table_or_column, comments
        
        # UTF-8-SIG pour Excel ; newline='' pour un CSV propre
        buffer = io.StringIO(newline="")
        writer = csv.DictWriter(buffer, fieldnames=["object_name", "table_or_column", "comments"], delimiter=delimiter, quoting=csv.QUOTE_MINIMAL)
        writer.writeheader()
        for r in rows:
            writer.writerow({
                "object_name": r.get("object_name", ""),
                "table_or_column": r.get("table_or_column", ""),
                "comments": r.get("comments", "")
            })

        data = buffer.getvalue().encode("utf-8-sig")  # BOM pour Excel
        folder = ensure_folder(ctx, server_relative_folder)
        uploaded = folder.upload_file(filename, io.BytesIO(data)).execute_query()
        return uploaded.serverRelativeUrl

    # --- TRANSFORMATION DE TES DONNÉES -> LIGNES CSV ---
    def build_csv_rows_for_table(row: dict) -> list:
        
        row attendu comme avant:
        {
            "catalog_name": ...,
            "table_schema": ...,
            "table_name": ...,
            "table_comment": ...,
            "columns": [
                {"column_name": "...", "comment": "..."},
                ...
            ]
        }
        
        out = []
        # 1) Ligne pour la table
        out.append({
            "object_name": row["table_name"],
            "table_or_column": "table",
            "comments": row.get("table_comment", "") or ""
        })
        # 2) Lignes pour les colonnes
        for c in (row.get("columns") or []):
            col_name = c.get("column_name") or c.get("name") or ""
            col_comment = c.get("comment") or c.get("column_comment") or ""
            out.append({
                "object_name": col_name,
                "table_or_column": "column",
                "comments": col_comment
            })
        return out
    
        # --- CONNEXION ---
    full_url = f"{site_url.rstrip('/')}/{site_name.lstrip('/')}"
    ctx = ClientContext(full_url).with_credentials(UserCredential(username, password))


    # Fallback FR/EN pour la doc library
    def ensure_folder(ctx: ClientContext, server_relative_path: str):
        return ctx.web.ensure_folder_path(server_relative_path).execute_query()

    try:
        ensure_folder(ctx, relative_folder_path)  # test "Documents partagés"
    except Exception:
        relative_folder_path = relative_folder_path.replace("Documents partagés", "Shared Documents")
        ensure_folder(ctx, relative_folder_path)


    # --- BOUCLE PRINCIPALE (UN CSV PAR TABLE) ---
    # rows = [...]  # ← ta liste initiale (catalog/schema/table/columns...)
    for row in rows:
        catalog = row["catalog_name"]
        schema  = row["table_schema"]
        table   = row["table_name"]

        # arborescence sous ton dossier base
        sp_folder = f"{relative_folder_path.rstrip('/')}/{catalog}/{schema}"
        csv_filename = f"{table}.csv"

        csv_rows = build_csv_rows_for_table(row)
        try:
            url_rel = upload_csv(ctx, sp_folder, csv_filename, csv_rows, delimiter=";")
            print(f"Écrit {url_rel}")
        except Exception as e:
            print(f"[ERREUR] {sp_folder}/{csv_filename} -> {e}")

"""
def create_json_files(catalog: StringType, schema: StringType, df_metadata: DataFrame, table_comments: DataFrame, column_comments: DataFrame):
    

    # Joindre les commentaires de tables
    df_with_table_comments = (
        df_metadata.alias("metadata")
        .filter(F.col("type") == "table")
        .join(
            table_comments.alias("table"),
            ["catalog_name", "table_schema", "table_name"],
            "left"
        )
        .withColumn(
            "table_comment",
            F.when(
                (F.col("comment").isNull()) | (F.trim(F.col("comment")) == ""),
                F.col("gen_comment")
            ).otherwise(F.col("comment"))
        )
        .drop("gen_comment", "comment")  # <-- string, pas F.col
    )

    print(df_with_table_comments.columns)


    # Joindre les commentaires de colonnes
    df_with_column_comments = (
        df_metadata.alias("metadata")
        .filter(F.col("type") == "column")
        .join(
            column_comments.alias("column"),
            ["catalog_name", "table_schema", "table_name", "column_name"],
            "left"
        )
        .withColumn(
            "column_comment",
            F.when(
                (F.col("comment").isNull()) | (F.trim(F.col("comment")) == ""),
                F.col("gen_comment")
            ).otherwise(F.col("comment"))
        )
        .drop("gen_comment", "comment")  # <-- string, pas F.col
    )

    print(df_with_column_comments.columns)


    # 1. Construire un dictionnaire colonne -> commentaire
    df_columns_grouped = (
        df_with_column_comments
        .groupBy("catalog_name", "table_schema", "table_name")
        .agg(
            F.map_from_entries(
                F.collect_list(
                    F.struct(
                        F.col("column_name"),
                        F.col("column_comment")
                    )
                )
            ).alias("columns")
        )
    )

    # 2. Joindre avec les commentaires de tables
    df_final = (
        df_with_table_comments
        .join(
            df_columns_grouped,
            ["catalog_name", "table_schema", "table_name"],
            "left"
        )
        .withColumn("columns", F.coalesce("columns", F.create_map()))  # map() vide si pas de colonnes
    )



    # Collecte (attention petit volume sinon driver explose)
    rows = df_final.collect()

    # create_csv_share_point(rows)  # appel à la fonction d'upload CSV vers SharePoint

    # Chemin de sortie DBFS
    # Dossier du fichier Python ou du notebook
    base_dir = os.path.dirname(os.path.abspath(__file__))  # si script Python
    # Si notebook Databricks, utilise os.getcwd()
    # base_dir = os.getcwd()

    # On remonte deux niveaux (grand-père)
    repo_root = os.path.abspath(os.path.join(base_dir, "..", ".."))

    # Chemin de sortie dans src/metadata
    output_path = os.path.join(repo_root, "src", "metadata")

    print("Ecriture vers :", output_path)

    for row in rows:
        catalog = row["catalog_name"]
        schema = row["table_schema"]
        table = row["table_name"]

        data = {
            "comment": row["table_comment"],
            "columns": row["columns"]
        }

        path = os.path.join(output_path, catalog, schema)
        os.makedirs(path, exist_ok=True)

        file_path = os.path.join(path, f"{table}.json")
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

        print(f"Écrit {file_path}")



# COMMAND ----------
def run(spark: SparkSession, catalogs: dict):
    """Fonction principale d'exécution."""
    
    # 1. Collecte des métadonnées
    print("Collecte des métadonnées...")
    
    for catalog, schemas in catalogs.items():
        for schema in schemas:
            df_metadata = get_metadata_for_catalog(spark, catalog, schema)
    
            
            print(f"{df_metadata.count()} éléments de métadonnées collectés")
            
            # 2. Génération des commentaires pour les tables
            print("Génération des commentaires de tables...")
            table_comments = generate_table_comments(df_metadata)
            print(f"{table_comments.count()} commentaires de tables générés")
            
            # 3. Génération des commentaires pour les colonnes
            print("Génération des commentaires de colonnes...")
            column_comments = generate_column_comments_with_retry(df_metadata)
            print(f"{column_comments.count()} commentaires de colonnes générés")

           
            
            # 5. Sauvegarde
            
            create_json_files(catalog, schema, df_metadata, table_comments, column_comments)
            
            

# COMMAND ----------
if __name__ == "__main__":
    spark = get_spark_session()
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    
    env = os.getenv("ENV", "dev")
    catalogs = {"gold": ["analyse_portefeuille"]}
    
    if env == "dev":
        run(spark, catalogs)
    else:
        print(f"Environment '{env}' != 'dev' - Exécution annulée")

# COMMAND ----------

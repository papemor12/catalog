# Databricks notebook source
from pyspark.sql import SparkSession
from datalake_socotec.utils.spark_utils import get_spark_session
import pyspark.sql.functions as F
from databricks.sdk.runtime import dbutils
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
import os, json
from pyspark.sql import Row

# COMMAND ----------
def run(spark: SparkSession,
        source_schema: StringType):

    # Dossier du fichier Python ou du notebook
    base_dir = os.path.dirname(os.path.abspath(__file__))  # si script Python
    # Si notebook Databricks, utilise os.getcwd()
    # base_dir = os.getcwd()

    # On remonte deux niveaux (grand-père)
    repo_root = os.path.abspath(os.path.join(base_dir, "..", ".."))

    # Chemin de sortie dans src/metadata
    input_path = os.path.join(repo_root, "src", "metadata", f"{source_schema}")

    rows = []

    for file_name in os.listdir(input_path):
        if not file_name.endswith(".json"):
            continue

        table_name = file_name.replace(".json", "")
        file_path = os.path.join(input_path, file_name)

        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        # 1) Ligne pour le commentaire de la table
        rows.append(Row(
            catalog_name="gold",
            table_schema="analyse_portefeuille",
            table_name=table_name,
            column_name=None,
            comment=data.get("comment"),
            is_table=True
        ))

        # 2) Lignes pour les colonnes
        for col, col_comment in data.get("columns", {}).items():
            rows.append(Row(
                catalog_name="gold",
                table_schema="analyse_portefeuille",
                table_name=table_name,
                column_name=col,
                comment=col_comment,
                is_table=False
            ))

    # Création du DataFrame
    df = spark.createDataFrame(rows)

    df_cleaned = (
        df
        .withColumn("comment_clean", F.regexp_replace(F.col("comment"), r"[\r\n]+", " "))
        .withColumn("comment_escaped", F.regexp_replace(F.col("comment_clean"), r'["\']', r'\\$0'))
    )


    df_sql = df_cleaned.withColumn(
        "sql",
        F.when(
            F.col("is_table"),
            F.concat(
                F.lit("ALTER TABLE `"),
                F.col("catalog_name"), F.lit("`.`"),
                F.col("table_schema"), F.lit("`.`"),
                F.col("table_name"),
                F.lit('` SET TBLPROPERTIES ("comment" = "'),
                F.col("comment_escaped"),
                F.lit('")')
            )
        ).otherwise(
            F.concat(
                F.lit("ALTER TABLE `"),
                F.col("catalog_name"), F.lit("`.`"),
                F.col("table_schema"), F.lit("`.`"),
                F.col("table_name"),
                F.lit("` ALTER COLUMN `"),
                F.col("column_name"),
                F.lit("` COMMENT '"),
                F.col("comment_escaped"),
                F.lit("'")
            )
        )
    ).select("sql")

    for row in df_sql.toLocalIterator():  # pas de collect massif
        stmt = row["sql"]
        print(f"Applying: {stmt}")
        #spark.sql(stmt)


# COMMAND ----------
if __name__ == "__main__":
    spark = get_spark_session()
    run(spark, "gold\\analyse_portefeuille")

# COMMAND ----------


    


from pyspark.sql.session import SparkSession
from databricks.connect import DatabricksSession
import logging
import os

LOGGER = logging.getLogger(__name__)


def get_spark_session():
    """
    Get the Spark session. If running with Databricks connect, use DatabricksSession.
    """
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    else:
        return DatabricksSession.builder.getOrCreate()

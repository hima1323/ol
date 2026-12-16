import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from common.config import SPARK_VER


def get_spark(app, kafka=False, shuffle=8, extra=None):
    b = (SparkSession.builder.appName(app)
         .master(os.getenv("SPARK_MASTER", "local[*]"))
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.shuffle.partitions", str(shuffle))
         .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
         .config("spark.ui.showConsoleProgress", "false"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    pkgs = [f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VER}"] if kafka else []
    spark = configure_spark_with_delta_pip(b, extra_packages=pkgs).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

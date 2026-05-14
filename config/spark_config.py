from pyspark.sql import SparkSession
from config.settings import ENV, BASE_DELTA_PATH


def build_spark_session(app_name: str = "BankingETL") -> SparkSession:
    if ENV == "databricks":
        return SparkSession.builder.appName(app_name).getOrCreate()

    return (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .getOrCreate()
    )

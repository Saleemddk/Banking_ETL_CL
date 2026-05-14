from pyspark.sql import SparkSession, DataFrame
from config.spark_config import build_spark_session

_spark = None

def get_spark_session() -> SparkSession:
    global _spark
    if _spark is None:
        _spark = build_spark_session()
    return _spark

def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)

def write_delta(df: DataFrame, path: str, mode: str = "append") -> None:
    df.write.format("delta").mode(mode).save(path)

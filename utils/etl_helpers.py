from datetime import datetime
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def generate_batch_id(batch_date: str) -> str:
    ts = datetime.utcnow().strftime("%H%M%S")
    return f"{batch_date}T{ts}Z"


def add_audit_columns(df: DataFrame, source_file: str, batch_id: str) -> DataFrame:
    return (
        df
        .withColumn("_ingestion_timestamp", F.lit(datetime.utcnow().isoformat()))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_batch_id", F.lit(batch_id))
    )


def compute_record_hash(df: DataFrame, tracked_cols: list) -> DataFrame:
    concat_expr = F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in tracked_cols])
    return df.withColumn("record_hash", F.md5(concat_expr))

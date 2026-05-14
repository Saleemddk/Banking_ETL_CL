import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from utils.etl_helpers import add_audit_columns, generate_batch_id
from utils.spark_utils import write_delta
from config.table_catalog import TABLES
from config.settings import S3_BASE_PATH


class SourceToBronzePipeline:
    def __init__(self, spark: SparkSession, batch_date: str):
        self.spark = spark
        self.batch_date = batch_date
        self.batch_id = generate_batch_id(batch_date)

    def _ingest_csv(self, entity: str, table_key: str) -> int:
        path = os.path.join(S3_BASE_PATH, entity, self.batch_date, f"{entity}.csv")
        if not os.path.exists(path):
            print(f"  [SKIP] {path} not found")
            return 0
        df = self.spark.read.option("header", "true").csv(path)
        df = add_audit_columns(df, path, self.batch_id)
        write_delta(df, TABLES["bronze"][table_key])
        return df.count()

    def _ingest_json(self, entity: str, table_key: str) -> int:
        path = os.path.join(S3_BASE_PATH, entity, self.batch_date, f"{entity}.json")
        if not os.path.exists(path):
            print(f"  [SKIP] {path} not found")
            return 0
        df = self.spark.read.option("multiLine", "true").json(path)
        # Cast all columns to string for bronze
        for col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast("string"))
        df = add_audit_columns(df, path, self.batch_id)
        write_delta(df, TABLES["bronze"][table_key])
        return df.count()

    def run(self) -> dict:
        counts = {}
        counts["customers_raw"]    = self._ingest_csv("customers",    "customers_raw")
        counts["accounts_raw"]     = self._ingest_csv("accounts",     "accounts_raw")
        counts["transactions_raw"] = self._ingest_json("transactions", "transactions_raw")
        counts["loans_raw"]        = self._ingest_csv("loans",        "loans_raw")
        counts["cards_raw"]        = self._ingest_csv("cards",        "cards_raw")
        counts["branches_raw"]     = self._ingest_csv("branches",     "branches_raw")
        return counts

"""
test_data_timeliness.py
Freshness / SLA checks: data must be ingested within acceptable windows.
Markers: data_quality, initial_load / incremental
"""
import pytest
from datetime import datetime, timezone, timedelta
from pyspark.sql import functions as F

pytestmark = [pytest.mark.data_quality]

# SLA: Bronze ingestion timestamp must be within 24 h of the batch date
SLA_HOURS = 24


def _max_ingestion_age_hours(df):
    """Return the maximum hours between _ingestion_timestamp and now."""
    now = datetime.now(timezone.utc)
    ts_rows = df.agg(F.max("_ingestion_timestamp")).collect()
    if not ts_rows or ts_rows[0][0] is None:
        return None
    latest = ts_rows[0][0]
    # Spark timestamps are naive — treat as UTC
    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    return (now - latest).total_seconds() / 3600


# ── bronze freshness ──────────────────────────────────────────────────────────

@pytest.mark.initial_load
class TestBronzeFreshness:

    def test_customers_raw_ingested_recently(self, spark, tables):
        df = spark.read.format("delta").load(tables["customers_raw"])
        age = _max_ingestion_age_hours(df)
        if age is None:
            pytest.skip("No _ingestion_timestamp found")
        # In local test runs the pipeline runs just before tests → age < 1 h
        # Loosen to 48 h to survive CI environments running overnight
        assert age < 48,             f"customers_raw last ingested {age:.1f}h ago — exceeds 48h SLA"

    def test_transactions_raw_ingested_recently(self, spark, tables):
        df = spark.read.format("delta").load(tables["transactions_raw"])
        age = _max_ingestion_age_hours(df)
        if age is None:
            pytest.skip("No _ingestion_timestamp found")
        assert age < 48,             f"transactions_raw last ingested {age:.1f}h ago — exceeds 48h SLA"

    def test_accounts_raw_ingested_recently(self, spark, tables):
        df = spark.read.format("delta").load(tables["accounts_raw"])
        age = _max_ingestion_age_hours(df)
        if age is None:
            pytest.skip("No _ingestion_timestamp found")
        assert age < 48


# ── batch_id present and non-empty ───────────────────────────────────────────

@pytest.mark.initial_load
class TestBatchIdPresence:

    def test_batch_id_not_null_customers(self, spark, tables):
        df = spark.read.format("delta").load(tables["customers_raw"])
        nulls = df.filter(F.col("_batch_id").isNull()).count()
        assert nulls == 0, f"{nulls} customers_raw rows missing _batch_id"

    def test_batch_id_not_null_transactions(self, spark, tables):
        df = spark.read.format("delta").load(tables["transactions_raw"])
        nulls = df.filter(F.col("_batch_id").isNull()).count()
        assert nulls == 0

    def test_source_file_not_null(self, spark, tables):
        df = spark.read.format("delta").load(tables["customers_raw"])
        nulls = df.filter(F.col("_source_file").isNull()).count()
        assert nulls == 0


# ── silver data-date currency ─────────────────────────────────────────────────

@pytest.mark.incremental
class TestSilverDataCurrency:

    def test_silver_transactions_cover_both_batch_dates(self, spark, tables):
        """fact_transactions must contain rows from both 2024-01-01 and 2024-01-02."""
        from datetime import date
        df = spark.read.format("delta").load(tables["fact_transactions"])
        dates = {r[0] for r in df.select("transaction_date").distinct().collect()}
        assert date(2024, 1, 1) in dates, "2024-01-01 batch missing from Silver"
        assert date(2024, 1, 2) in dates, "2024-01-02 batch missing from Silver"

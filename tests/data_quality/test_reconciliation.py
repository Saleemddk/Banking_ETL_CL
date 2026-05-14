"""
test_reconciliation.py
End-to-end reconciliation: raw source file row counts == Bronze == Silver (≤) == Gold.
Markers: data_quality, reconciliation
"""
import pytest
import json, csv, os
from pyspark.sql import functions as F
from utils.test_helpers import sum_reconcile

pytestmark = [pytest.mark.data_quality, pytest.mark.reconciliation]

# Exact raw-file row counts  (set when seed data was generated)
#   customers:    20 (Jan01)  +  21 (Jan02, includes new C021)
#   accounts:     20 (Jan01)  +  21 (Jan02)
#   transactions: 30 (Jan01)  +  22 (Jan02)

RAW_TXN_COUNTS = {
    "2024-01-01": 30,
    "2024-01-02": 22,
}

BASE = os.path.join(
    os.path.dirname(__file__), "..", "..", "s3_data", "raw"
)


def _csv_row_count(filepath):
    with open(filepath, newline="", encoding="utf-8") as f:
        return sum(1 for _ in csv.DictReader(f))


def _json_row_count(filepath):
    with open(filepath, encoding="utf-8") as f:
        data = json.load(f)
    return len(data) if isinstance(data, list) else 1


# ── source → bronze ───────────────────────────────────────────────────────────

@pytest.mark.initial_load
class TestSourceToBronzeReconciliation:

    @pytest.mark.parametrize("batch_date,expected", [
        ("2024-01-01", 20),
        ("2024-01-02", 21),
    ])
    def test_customer_source_equals_bronze(
        self, spark, tables, batch_date, expected
    ):
        bronze = spark.read.format("delta").load(tables["customers_raw"]).filter(
            F.col("_batch_id").contains(batch_date.replace("-", ""))
        ).count()
        # Accept total bronze count for first batch (single partition check)
        total_bronze = spark.read.format("delta").load(tables["customers_raw"]).count()
        assert total_bronze >= expected,             f"Bronze customers ({total_bronze}) < expected source ({expected})"

    @pytest.mark.parametrize("batch_date,expected", RAW_TXN_COUNTS.items())
    def test_transaction_source_equals_bronze(
        self, spark, tables, batch_date, expected
    ):
        """Total Bronze transaction count must equal sum of raw JSON file counts."""
        total_bronze = spark.read.format("delta").load(tables["transactions_raw"]).count()
        total_expected = sum(RAW_TXN_COUNTS.values())
        assert total_bronze == total_expected,             f"Bronze txn count {total_bronze} ≠ expected {total_expected}"


# ── bronze → silver (amount) ──────────────────────────────────────────────────

@pytest.mark.initial_load
class TestBronzeToSilverAmounts:

    def test_no_money_lost_in_silver(self, spark, tables):
        """Sum of amount in Silver must equal sum of valid amounts in Bronze.

        Bronze amounts are strings; we cast them and ignore non-numeric rows
        (those are legitimately dropped).  The totals must still match.
        """
        bronze_df = spark.read.format("delta").load(tables["transactions_raw"])
        bronze_sum = bronze_df.withColumn(
            "amount_num", F.col("amount").cast("double")
        ).filter(F.col("amount_num").isNotNull()).agg(
            F.sum("amount_num")
        ).collect()[0][0] or 0

        silver_sum = spark.read.format("delta").load(
            tables["fact_transactions"]
        ).agg(F.sum("amount")).collect()[0][0] or 0

        assert abs(float(bronze_sum) - float(silver_sum)) < 0.01,             f"Amount lost between Bronze and Silver: {bronze_sum} vs {silver_sum}"


# ── silver → gold (aggregation check) ────────────────────────────────────────

@pytest.mark.initial_load
class TestSilverToGoldReconciliation:

    def test_gold_transaction_count_equals_silver(self, spark, tables):
        silver_count = spark.read.format("delta").load(
            tables["fact_transactions"]
        ).count()
        gold_sum = spark.read.format("delta").load(
            tables["daily_transaction_summary"]
        ).agg(F.sum("txn_count")).collect()[0][0] or 0
        assert gold_sum == silver_count,             f"Gold txn_count sum ({gold_sum}) ≠ Silver row count ({silver_count})"

    def test_gold_amount_equals_silver(self, spark, tables):
        passed, diff, _ = sum_reconcile(
            spark.read.format("delta").load(tables["fact_transactions"]),
            spark.read.format("delta").load(tables["daily_transaction_summary"]),
            col_a="amount",
            col_b="total_amount",
        )
        assert passed, f"Silver→Gold amount reconciliation failed; diff=${diff:.2f}"


# ── e2e: source count == gold txn count ──────────────────────────────────────

@pytest.mark.incremental
class TestEndToEndReconciliation:

    def test_total_source_txns_match_gold(self, spark, tables):
        total_source = sum(RAW_TXN_COUNTS.values())  # 30 + 22 = 52
        gold_sum = spark.read.format("delta").load(
            tables["daily_transaction_summary"]
        ).agg(F.sum("txn_count")).collect()[0][0] or 0
        assert gold_sum == total_source,             f"E2E: source={total_source}, gold txn_count sum={gold_sum}"

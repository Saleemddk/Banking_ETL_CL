"""
test_data_consistency.py
Cross-layer consistency: counts and totals must be coherent across Bronze→Silver→Gold.
Markers: data_quality, reconciliation
"""
import pytest
from pyspark.sql import functions as F

pytestmark = [pytest.mark.data_quality, pytest.mark.reconciliation]


# ── count monotonicity ────────────────────────────────────────────────────────

@pytest.mark.initial_load
class TestCountConsistency:

    def test_bronze_gte_silver_customers(self, spark, tables):
        """Bronze may have dupes; Silver deduplicates — bronze count >= silver current."""
        bronze = spark.read.format("delta").load(tables["customers_raw"]).count()
        silver = spark.read.format("delta").load(tables["dim_customer"]).filter(
            F.col("is_current") == True
        ).count()
        assert bronze >= silver,             f"Bronze ({bronze}) should be >= Silver current rows ({silver})"

    def test_bronze_gte_silver_transactions(self, spark, tables):
        bronze = spark.read.format("delta").load(tables["transactions_raw"]).count()
        silver = spark.read.format("delta").load(tables["fact_transactions"]).count()
        assert bronze >= silver,             f"Bronze ({bronze}) < Silver ({silver}) — rows were invented"

    def test_silver_accounts_match_gold_balance_rows(self, spark, tables):
        """Every account in Gold customer_account_balance must exist in Silver dim_account."""
        gold_accounts = spark.read.format("delta").load(
            tables["customer_account_balance"]
        ).select("account_id").distinct()
        silver_accounts = spark.read.format("delta").load(
            tables["dim_account"]
        ).select("account_id").distinct()
        orphans = gold_accounts.join(silver_accounts, "account_id", "left_anti").count()
        assert orphans == 0,             f"{orphans} Gold account_ids not found in Silver dim_account"


# ── amount totals ─────────────────────────────────────────────────────────────

@pytest.mark.initial_load
class TestAmountConsistency:

    def test_silver_gold_amount_totals_match(self, spark, tables):
        silver_total = spark.read.format("delta").load(
            tables["fact_transactions"]
        ).agg(F.sum("amount")).collect()[0][0] or 0

        gold_total = spark.read.format("delta").load(
            tables["daily_transaction_summary"]
        ).agg(F.sum("total_amount")).collect()[0][0] or 0

        assert abs(float(silver_total) - float(gold_total)) < 0.01,             f"Silver total ${silver_total:.2f} ≠ Gold total ${gold_total:.2f}"

    def test_credit_debit_splits_sum_to_total(self, spark, tables):
        """In daily_transaction_summary: total_credits + total_debits == total_amount."""
        df = spark.read.format("delta").load(tables["daily_transaction_summary"])
        if df.count() == 0:
            pytest.skip("daily_transaction_summary empty")
        discrepancies = df.filter(
            F.abs(
                F.col("total_amount") - (F.col("total_credits") + F.col("total_debits"))
            ) > 0.01
        ).count()
        assert discrepancies == 0,             f"{discrepancies} rows where credits+debits ≠ total_amount"


# ── incremental consistency ───────────────────────────────────────────────────

@pytest.mark.incremental
class TestIncrementalConsistency:

    def test_silver_customer_count_grows_after_batch2(self, spark, tables):
        """After batch 2024-01-02, dim_customer current count should include C021."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        current = df.filter(F.col("is_current") == True).count()
        assert current >= 21,             f"Expected >=21 current customers after incremental load, got {current}"

    def test_history_count_grows_after_batch2(self, spark, tables):
        """Batch 2024-01-02 should create history rows for changed customers (C002, C003)."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        total = df.count()
        current = df.filter(F.col("is_current") == True).count()
        history = total - current
        assert history >= 2,             f"Expected >=2 history rows after SCD2 update, got {history}"

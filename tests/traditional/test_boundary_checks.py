"""
test_boundary_checks.py
Range / boundary validation for Silver and Gold layer numeric and date columns.
Markers: traditional, silver/gold, initial_load
"""
import pytest
from pyspark.sql import functions as F
from utils.test_helpers import range_check

pytestmark = [pytest.mark.traditional, pytest.mark.initial_load]


# ── transaction amounts ───────────────────────────────────────────────────────

@pytest.mark.silver
class TestTransactionAmountBounds:

    def test_amount_greater_than_zero(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        violations = range_check(df, "amount", min_val=0.01, max_val=None)
        assert violations == 0, f"{violations} transactions have amount <= 0"

    def test_amount_not_exceeding_limit(self, spark, tables):
        """Single transaction cap: $1,000,000."""
        df = spark.read.format("delta").load(tables["fact_transactions"])
        violations = range_check(df, "amount", min_val=None, max_val=1_000_000)
        assert violations == 0, f"{violations} transactions exceed $1,000,000"

    # Negative — bad fixture has negative amount
    def test_bad_accounts_negative_balance_detected(self, accounts_negative_balance_df):
        violations = range_check(
            accounts_negative_balance_df, "balance", min_val=0, max_val=None
        )
        assert violations > 0, "Should detect negative balances in bad fixture"


# ── customer age ──────────────────────────────────────────────────────────────

@pytest.mark.silver
class TestCustomerAgeBounds:

    def test_customer_age_between_18_and_120(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"]).filter(
            F.col("is_current") == True
        )
        today = F.current_date()
        age_df = df.withColumn(
            "age_years",
            F.floor(F.datediff(today, F.col("date_of_birth")) / 365.25)
        )
        violations = age_df.filter(
            (F.col("age_years") < 18) | (F.col("age_years") > 120)
        ).count()
        assert violations == 0, f"{violations} customers have invalid age"


# ── interest rates ────────────────────────────────────────────────────────────

@pytest.mark.silver
class TestInterestRateBounds:

    def test_loan_interest_rate_0_to_30_pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_loan_payments"])
        if df.count() == 0:
            pytest.skip("fact_loan_payments is empty")
        violations = range_check(df, "interest_rate", min_val=0.0, max_val=30.0)
        assert violations == 0, f"{violations} loans have rate outside 0–30%"


# ── date validity ─────────────────────────────────────────────────────────────

@pytest.mark.silver
class TestDateBounds:

    def test_transaction_date_not_in_future(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        future = df.filter(F.col("transaction_date") > F.current_date()).count()
        assert future == 0, f"{future} transactions have future dates"

    def test_effective_start_not_after_end(self, spark, tables):
        """SCD2: effective_start_date must be <= effective_end_date (when not null)."""
        df = spark.read.format("delta").load(tables["dim_customer"]).filter(
            F.col("effective_end_date").isNotNull()
        )
        bad = df.filter(
            F.col("effective_start_date") > F.col("effective_end_date")
        ).count()
        assert bad == 0, f"{bad} SCD2 rows where start_date > end_date"


# ── gold totals sanity ────────────────────────────────────────────────────────

@pytest.mark.gold
class TestGoldBounds:

    def test_net_balance_within_plausible_range(self, spark, tables):
        df = spark.read.format("delta").load(tables["customer_account_balance"])
        if df.count() == 0:
            pytest.skip("customer_account_balance empty")
        # Net balance per account should be between -$10M and +$10M for test data
        violations = df.filter(
            (F.col("net_balance") < -10_000_000) |
            (F.col("net_balance") > 10_000_000)
        ).count()
        assert violations == 0

    def test_daily_txn_count_positive(self, spark, tables):
        df = spark.read.format("delta").load(tables["daily_transaction_summary"])
        bad = df.filter(F.col("txn_count") <= 0).count()
        assert bad == 0, "txn_count in gold summary must be > 0"

"""
test_data_completeness.py
GE-style completeness thresholds: % non-null per column per layer.
Markers: data_quality, silver/gold, initial_load
"""
import pytest
from utils.test_helpers import completeness_pct

pytestmark = [pytest.mark.data_quality, pytest.mark.initial_load]


# ── dim_customer completeness ─────────────────────────────────────────────────

@pytest.mark.silver
class TestCustomerCompleteness:

    def test_customer_id_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        pct = completeness_pct(df, "customer_id")
        assert pct == 100.0, f"customer_id completeness {pct:.1f}% < 100%"

    def test_email_95pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        pct = completeness_pct(df, "email")
        assert pct >= 95.0, f"email completeness {pct:.1f}% < 95% threshold"

    def test_phone_80pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        pct = completeness_pct(df, "phone")
        assert pct >= 80.0, f"phone completeness {pct:.1f}% < 80% threshold"

    def test_first_name_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        pct = completeness_pct(df, "first_name")
        assert pct == 100.0

    # Negative — bad fixture has null customer_id
    def test_null_id_fixture_below_threshold(self, customers_null_id_df):
        pct = completeness_pct(customers_null_id_df, "customer_id")
        assert pct < 100.0, "Bad fixture must have incomplete customer_id"


# ── fact_transactions completeness ────────────────────────────────────────────

@pytest.mark.silver
class TestTransactionCompleteness:

    def test_transaction_id_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        pct = completeness_pct(df, "transaction_id")
        assert pct == 100.0

    def test_amount_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        pct = completeness_pct(df, "amount")
        assert pct == 100.0

    def test_account_id_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        pct = completeness_pct(df, "account_id")
        assert pct == 100.0


# ── dim_account completeness ──────────────────────────────────────────────────

@pytest.mark.silver
class TestAccountCompleteness:

    def test_account_id_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        pct = completeness_pct(df, "account_id")
        assert pct == 100.0

    def test_account_type_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        pct = completeness_pct(df, "account_type")
        assert pct == 100.0


# ── gold completeness ─────────────────────────────────────────────────────────

@pytest.mark.gold
class TestGoldCompleteness:

    def test_daily_summary_date_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["daily_transaction_summary"])
        pct = completeness_pct(df, "transaction_date")
        assert pct == 100.0

    def test_customer_account_balance_id_100pct(self, spark, tables):
        df = spark.read.format("delta").load(tables["customer_account_balance"])
        if df.count() == 0:
            pytest.skip("customer_account_balance empty")
        pct = completeness_pct(df, "account_id")
        assert pct == 100.0

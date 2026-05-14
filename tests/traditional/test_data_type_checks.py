"""
test_data_type_checks.py
Verify Silver layer columns have correct Spark data types after casting.
Markers: traditional, silver, initial_load
"""
import pytest
from pyspark.sql import types as T

pytestmark = [
    pytest.mark.traditional,
    pytest.mark.silver,
    pytest.mark.initial_load,
]


# ── helpers ──────────────────────────────────────────────────────────────────

def _dtype(df, col_name):
    """Return the Spark DataType of *col_name* in *df*."""
    return dict(df.dtypes)[col_name]


# ── dim_customer ──────────────────────────────────────────────────────────────

class TestDimCustomerTypes:

    def test_customer_id_is_string(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "customer_id") == "string"

    def test_date_of_birth_is_date(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "date_of_birth") == "date",             "date_of_birth should be DateType after Silver casting"

    def test_effective_start_date_is_date(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "effective_start_date") == "date"

    def test_effective_end_date_is_date_or_null(self, spark, tables):
        """effective_end_date must be DateType (nulls are fine)."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "effective_end_date") == "date"

    def test_is_current_is_boolean(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "is_current") == "boolean"

    def test_surrogate_key_is_string(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        assert _dtype(df, "surrogate_key") == "string"

    # Negative — bronze layer still stores everything as string
    def test_bronze_dob_is_string(self, spark, tables):
        df = spark.read.format("delta").load(tables["customers_raw"])
        assert _dtype(df, "date_of_birth") == "string",             "Bronze layer should keep raw strings — no casting"


# ── dim_account ───────────────────────────────────────────────────────────────

class TestDimAccountTypes:

    def test_credit_limit_is_decimal(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        # decimal(18,2) or double both acceptable
        dtype = _dtype(df, "credit_limit")
        assert "decimal" in dtype or dtype == "double",             f"credit_limit should be numeric, got {dtype}"

    def test_open_date_is_date(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        assert _dtype(df, "open_date") == "date"


# ── fact_transactions ─────────────────────────────────────────────────────────

class TestFactTransactionTypes:

    def test_amount_is_decimal(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        dtype = _dtype(df, "amount")
        assert "decimal" in dtype or dtype == "double",             f"amount must be numeric, got {dtype}"

    def test_transaction_date_is_date(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        assert _dtype(df, "transaction_date") == "date"

    def test_is_flagged_fraud_is_boolean(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        assert _dtype(df, "is_flagged_fraud") == "boolean"

    # Negative — bad fixture with string amounts
    def test_bad_amount_raises_cast_issue(self, transactions_bad_df):
        """The bad fixture has amount='one thousand'; casting to double yields null."""
        from pyspark.sql import functions as F
        casted = transactions_bad_df.withColumn(
            "amount_cast", F.col("amount").cast("double")
        )
        null_amounts = casted.filter(F.col("amount_cast").isNull()).count()
        assert null_amounts > 0, "String 'one thousand' should cast to null"


# ── gold layer ────────────────────────────────────────────────────────────────

class TestGoldTypes:

    def test_total_amount_is_numeric(self, spark, tables):
        df = spark.read.format("delta").load(tables["daily_transaction_summary"])
        dtype = _dtype(df, "total_amount")
        assert "decimal" in dtype or dtype == "double"

    def test_transaction_date_gold_is_date(self, spark, tables):
        df = spark.read.format("delta").load(tables["daily_transaction_summary"])
        assert _dtype(df, "transaction_date") == "date"

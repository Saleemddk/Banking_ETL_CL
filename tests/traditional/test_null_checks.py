"""Traditional ETL Test: Null Checks"""
import pytest
from pyspark.sql import functions as F
from utils.test_helpers import null_check, assert_no_nulls
from utils.spark_utils import read_delta

pytestmark = pytest.mark.traditional


@pytest.mark.bronze
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,mandatory_cols", [
    ("customers_raw",    ["_batch_id", "_ingestion_timestamp"]),
    ("accounts_raw",     ["_batch_id", "_ingestion_timestamp"]),
    ("transactions_raw", ["_batch_id", "_ingestion_timestamp"]),
    ("loans_raw",        ["_batch_id", "_ingestion_timestamp"]),
    ("cards_raw",        ["_batch_id", "_ingestion_timestamp"]),
    ("branches_raw",     ["_batch_id", "_ingestion_timestamp"]),
])
def test_bronze_audit_columns_not_null(spark, tables, table_key, mandatory_cols):
    df = read_delta(spark, tables["bronze"][table_key])
    violations = assert_no_nulls(df, mandatory_cols)
    assert not violations, f"bronze.{table_key}: null audit columns: {violations}"


@pytest.mark.bronze
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,pk_col", [
    ("customers_raw",    "customer_id"),
    ("accounts_raw",     "account_id"),
    ("transactions_raw", "transaction_id"),
    ("loans_raw",        "loan_id"),
    ("cards_raw",        "card_id"),
    ("branches_raw",     "branch_id"),
])
def test_bronze_source_pks_not_null(spark, tables, table_key, pk_col):
    df = read_delta(spark, tables["bronze"][table_key])
    nulls = null_check(df, [pk_col])
    assert nulls[pk_col] == 0, f"bronze.{table_key}.{pk_col}: {nulls[pk_col]} null PKs"


@pytest.mark.silver
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,mandatory_cols", [
    ("dim_customer", ["customer_id", "surrogate_key", "is_current", "effective_start_date", "record_hash"]),
    ("dim_account",  ["account_id", "customer_id", "surrogate_key", "is_current", "effective_start_date", "record_hash"]),
    ("dim_branch",   ["branch_id", "surrogate_key", "is_current", "effective_start_date"]),
    ("dim_card",     ["card_id", "customer_id", "account_id", "surrogate_key", "is_current", "effective_start_date"]),
])
def test_silver_dim_mandatory_cols_not_null(spark, tables, table_key, mandatory_cols):
    df = read_delta(spark, tables["silver"][table_key])
    violations = assert_no_nulls(df, mandatory_cols)
    assert not violations, f"silver.{table_key}: nulls in mandatory cols: {violations}"


@pytest.mark.silver
@pytest.mark.initial_load
@pytest.mark.parametrize("mandatory_cols", [
    ["transaction_id", "account_id", "customer_id", "transaction_date",
     "amount", "transaction_type", "is_flagged_fraud", "_batch_id"],
])
def test_silver_fact_transactions_mandatory_not_null(spark, tables, mandatory_cols):
    df = read_delta(spark, tables["silver"]["fact_transactions"])
    violations = assert_no_nulls(df, mandatory_cols)
    assert not violations, f"silver.fact_transactions: nulls: {violations}"


@pytest.mark.silver
@pytest.mark.initial_load
def test_silver_fact_loan_payments_mandatory_not_null(spark, tables):
    mandatory = ["payment_id", "loan_id", "customer_id", "payment_date",
                 "principal_paid", "interest_paid", "total_payment", "_batch_id"]
    df = read_delta(spark, tables["silver"]["fact_loan_payments"])
    violations = assert_no_nulls(df, mandatory)
    assert not violations, f"silver.fact_loan_payments nulls: {violations}"


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_daily_summary_no_null_keys(spark, tables):
    df = read_delta(spark, tables["gold"]["daily_transaction_summary"])
    violations = assert_no_nulls(df, ["transaction_date", "account_id", "transaction_count", "total_amount"])
    assert not violations, f"gold.daily_transaction_summary: {violations}"


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_customer_balance_no_null_keys(spark, tables):
    df = read_delta(spark, tables["gold"]["customer_account_balance"])
    violations = assert_no_nulls(df, ["customer_id", "account_id", "calculated_balance"])
    assert not violations, f"gold.customer_account_balance: {violations}"


def test_null_check_detects_null_ids(spark, customers_null_id_df):
    nulls = null_check(customers_null_id_df, ["customer_id"])
    assert nulls["customer_id"] > 0


def test_assert_no_nulls_returns_violations(spark, customers_null_id_df):
    violations = assert_no_nulls(customers_null_id_df, ["customer_id"])
    assert "customer_id" in violations

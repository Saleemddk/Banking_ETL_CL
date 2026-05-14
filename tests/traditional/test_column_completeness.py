"""Traditional ETL Test: Column Completeness"""
import pytest
from utils.test_helpers import columns_exist_check
from utils.spark_utils import read_delta

pytestmark = pytest.mark.traditional

BRONZE_COLS = {
    "customers_raw":    ["customer_id","first_name","last_name","email","phone","date_of_birth","address","city","state","zip_code","kyc_status","created_date","source_system","_ingestion_timestamp","_source_file","_batch_id"],
    "accounts_raw":     ["account_id","customer_id","account_type","account_status","open_date","close_date","current_balance","currency","branch_id","interest_rate","source_system","_ingestion_timestamp","_source_file","_batch_id"],
    "transactions_raw": ["transaction_id","account_id","customer_id","transaction_date","amount","transaction_type","channel","merchant_id","merchant_category","description","reference_number","source_system","_ingestion_timestamp","_source_file","_batch_id"],
    "loans_raw":        ["loan_id","customer_id","account_id","loan_type","principal_amount","interest_rate","term_months","start_date","end_date","loan_status","monthly_payment","source_system","_ingestion_timestamp","_source_file","_batch_id"],
    "cards_raw":        ["card_id","customer_id","account_id","card_type","card_number_last4","expiry_date","card_status","credit_limit","issued_date","source_system","_ingestion_timestamp","_source_file","_batch_id"],
    "branches_raw":     ["branch_id","branch_name","branch_code","address","city","state","zip_code","phone","manager_name","open_date","source_system","_ingestion_timestamp","_source_file","_batch_id"],
}
SILVER_COLS = {
    "dim_customer":      ["customer_id","first_name","last_name","email","phone","date_of_birth","address","city","state","zip_code","kyc_status","created_date","source_system","surrogate_key","effective_start_date","effective_end_date","is_current","record_hash"],
    "dim_account":       ["account_id","customer_id","account_type","account_status","open_date","close_date","current_balance","currency","branch_id","interest_rate","source_system","surrogate_key","effective_start_date","effective_end_date","is_current","record_hash"],
    "fact_transactions": ["transaction_id","account_id","customer_id","account_surrogate_key","customer_surrogate_key","transaction_date","amount","transaction_type","channel","merchant_id","merchant_category","description","reference_number","is_flagged_fraud","source_system","_batch_id"],
    "fact_loan_payments":["payment_id","loan_id","customer_id","loan_type","payment_date","principal_paid","interest_paid","total_payment","outstanding_balance","loan_status","_batch_id"],
}
GOLD_COLS = {
    "daily_transaction_summary": ["transaction_date","account_id","customer_id","transaction_count","total_amount","total_credits","total_debits","net_amount","flagged_count","_processed_date"],
    "customer_account_balance":  ["customer_id","account_id","first_name","last_name","account_type","account_status","calculated_balance","total_credits","total_debits","transaction_count","last_transaction_date","_processed_date"],
    "monthly_loan_performance":  ["year_month","loan_type","loan_count","total_principal_paid","total_interest_paid","total_repaid","avg_outstanding_balance","active_count","defaulted_count","_processed_date"],
}


@pytest.mark.bronze
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,expected_cols", BRONZE_COLS.items())
def test_bronze_columns_exist(spark, tables, table_key, expected_cols):
    missing = columns_exist_check(read_delta(spark, tables["bronze"][table_key]), expected_cols)
    assert not missing, f"bronze.{table_key}: missing columns: {missing}"


@pytest.mark.silver
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,expected_cols", SILVER_COLS.items())
def test_silver_columns_exist(spark, tables, table_key, expected_cols):
    missing = columns_exist_check(read_delta(spark, tables["silver"][table_key]), expected_cols)
    assert not missing, f"silver.{table_key}: missing columns: {missing}"


@pytest.mark.gold
@pytest.mark.initial_load
@pytest.mark.parametrize("table_key,expected_cols", GOLD_COLS.items())
def test_gold_columns_exist(spark, tables, table_key, expected_cols):
    missing = columns_exist_check(read_delta(spark, tables["gold"][table_key]), expected_cols)
    assert not missing, f"gold.{table_key}: missing columns: {missing}"


def test_columns_exist_check_detects_missing(spark, customers_good_df):
    missing = columns_exist_check(customers_good_df, ["customer_id", "nonexistent_column"])
    assert "nonexistent_column" in missing
    assert "customer_id" not in missing

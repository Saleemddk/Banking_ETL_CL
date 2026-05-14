"""Traditional ETL Test: Duplicate Checks"""
import pytest
from utils.test_helpers import dup_check, dup_details
from utils.spark_utils import read_delta

pytestmark = pytest.mark.traditional


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_customer_no_duplicate_surrogate_keys(spark, tables):
    df = read_delta(spark, tables["silver"]["dim_customer"])
    assert dup_check(df, ["surrogate_key"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_customer_one_current_per_natural_key(spark, tables):
    current = read_delta(spark, tables["silver"]["dim_customer"]).filter("is_current = true")
    assert dup_check(current, ["customer_id"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_account_no_duplicate_surrogate_keys(spark, tables):
    assert dup_check(read_delta(spark, tables["silver"]["dim_account"]), ["surrogate_key"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_account_one_current_per_natural_key(spark, tables):
    current = read_delta(spark, tables["silver"]["dim_account"]).filter("is_current = true")
    assert dup_check(current, ["account_id"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_branch_one_current_per_natural_key(spark, tables):
    current = read_delta(spark, tables["silver"]["dim_branch"]).filter("is_current = true")
    assert dup_check(current, ["branch_id"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_dim_card_one_current_per_natural_key(spark, tables):
    current = read_delta(spark, tables["silver"]["dim_card"]).filter("is_current = true")
    assert dup_check(current, ["card_id"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_fact_transactions_no_duplicate_pks(spark, tables):
    df = read_delta(spark, tables["silver"]["fact_transactions"])
    assert dup_check(df, ["transaction_id"]) == 0


@pytest.mark.silver
@pytest.mark.initial_load
def test_fact_loan_payments_no_duplicate_pks(spark, tables):
    assert dup_check(read_delta(spark, tables["silver"]["fact_loan_payments"]), ["payment_id"]) == 0


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_daily_summary_no_duplicate_grain(spark, tables):
    df = read_delta(spark, tables["gold"]["daily_transaction_summary"])
    assert dup_check(df, ["transaction_date", "account_id"]) == 0


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_customer_balance_no_duplicate_accounts(spark, tables):
    assert dup_check(read_delta(spark, tables["gold"]["customer_account_balance"]), ["account_id"]) == 0


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_loan_performance_no_duplicate_grain(spark, tables):
    assert dup_check(read_delta(spark, tables["gold"]["monthly_loan_performance"]), ["year_month", "loan_type"]) == 0


def test_dup_check_detects_duplicates(spark, customers_duplicates_df):
    assert dup_check(customers_duplicates_df, ["customer_id"]) > 0


def test_dup_details_shows_duplicate_rows(spark, customers_duplicates_df):
    assert dup_details(customers_duplicates_df, ["customer_id"]).count() > 0

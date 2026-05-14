"""Traditional ETL Test: Referential Integrity"""
import pytest
from pyspark.sql import functions as F
from utils.test_helpers import referential_check
from utils.spark_utils import read_delta

pytestmark = [pytest.mark.traditional, pytest.mark.silver, pytest.mark.initial_load]


def test_transactions_account_id_fk(spark, tables):
    fact = read_delta(spark, tables["silver"]["fact_transactions"])
    dim  = read_delta(spark, tables["silver"]["dim_account"]).select("account_id").distinct()
    assert referential_check(fact, dim, "account_id", "account_id") == 0


def test_transactions_customer_id_fk(spark, tables):
    fact = read_delta(spark, tables["silver"]["fact_transactions"])
    dim  = read_delta(spark, tables["silver"]["dim_customer"]).select("customer_id").distinct()
    assert referential_check(fact, dim, "customer_id", "customer_id") == 0


def test_transactions_account_surrogate_key_fk(spark, tables):
    fact = (read_delta(spark, tables["silver"]["fact_transactions"])
            .filter(F.col("account_surrogate_key").isNotNull()))
    dim  = read_delta(spark, tables["silver"]["dim_account"]).select("surrogate_key").distinct()
    assert referential_check(fact, dim, "account_surrogate_key", "surrogate_key") == 0


def test_transactions_customer_surrogate_key_fk(spark, tables):
    fact = (read_delta(spark, tables["silver"]["fact_transactions"])
            .filter(F.col("customer_surrogate_key").isNotNull()))
    dim  = read_delta(spark, tables["silver"]["dim_customer"]).select("surrogate_key").distinct()
    assert referential_check(fact, dim, "customer_surrogate_key", "surrogate_key") == 0


def test_account_customer_fk(spark, tables):
    accounts  = (read_delta(spark, tables["silver"]["dim_account"])
                 .filter(F.col("is_current") == True).select("account_id", "customer_id"))
    customers = read_delta(spark, tables["silver"]["dim_customer"]).select("customer_id").distinct()
    assert referential_check(accounts, customers, "customer_id", "customer_id") == 0


def test_account_branch_fk(spark, tables):
    accounts = (read_delta(spark, tables["silver"]["dim_account"])
                .filter(F.col("is_current") == True)
                .filter(F.col("branch_id").isNotNull()))
    branches = read_delta(spark, tables["silver"]["dim_branch"]).select("branch_id").distinct()
    assert referential_check(accounts, branches, "branch_id", "branch_id") == 0


def test_card_account_fk(spark, tables):
    cards    = read_delta(spark, tables["silver"]["dim_card"]).filter(F.col("is_current") == True)
    accounts = read_delta(spark, tables["silver"]["dim_account"]).select("account_id").distinct()
    assert referential_check(cards, accounts, "account_id", "account_id") == 0


def test_loan_payments_loan_id_fk(spark, tables):
    payments = read_delta(spark, tables["silver"]["fact_loan_payments"])
    loans    = read_delta(spark, tables["bronze"]["loans_raw"]).select("loan_id").distinct()
    assert referential_check(payments, loans, "loan_id", "loan_id") == 0


def test_referential_check_detects_orphan_fk(spark, tables, transactions_orphan_fk_df):
    dim = read_delta(spark, tables["silver"]["dim_account"]).select("account_id").distinct()
    assert referential_check(transactions_orphan_fk_df, dim, "account_id", "account_id") > 0

"""
Traditional ETL Test: Row Counts
Validates that row counts are consistent across all three layers.

Rules:
  Source -> Bronze : counts must match exactly
  Bronze -> Silver : silver count <= bronze count (dedup removes dupes)
  Silver -> Gold   : aggregate counts must reconcile
"""
import os
import pytest
from pyspark.sql import functions as F
from utils.test_helpers import count_check, count_within_tolerance
from utils.spark_utils import read_delta

pytestmark = pytest.mark.traditional


@pytest.mark.bronze
@pytest.mark.initial_load
@pytest.mark.parametrize("entity,source_date,bronze_table", [
    ("customers",    "2024-01-01", "customers_raw"),
    ("accounts",     "2024-01-01", "accounts_raw"),
    ("loans",        "2024-01-01", "loans_raw"),
    ("cards",        "2024-01-01", "cards_raw"),
    ("branches",     "2024-01-01", "branches_raw"),
])
def test_source_to_bronze_csv_count(spark, tables, entity, source_date, bronze_table):
    """CSV source file row count must equal bronze table row count for that batch."""
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    source_path = os.path.join(project_root, "s3_data", "raw", entity, source_date, f"{entity}.csv")
    source_df = spark.read.option("header", "true").csv(source_path)
    bronze_df = (
        read_delta(spark, tables["bronze"][bronze_table])
        .filter(F.col("_batch_id").startswith(source_date))
    )
    src_cnt, tgt_cnt, passed = count_check(source_df, bronze_df, label=entity)
    assert passed, (
        f"[{entity}] Source->Bronze count mismatch: source={src_cnt}, bronze={tgt_cnt}"
    )


@pytest.mark.bronze
@pytest.mark.initial_load
def test_source_to_bronze_json_transactions(spark, tables):
    """JSON transaction file count must equal bronze count for 2024-01-01."""
    import json
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(project_root, "s3_data", "raw", "transactions", "2024-01-01", "transactions.json")
    with open(path) as f:
        source_count = len(json.load(f))
    bronze_count = (
        read_delta(spark, tables["bronze"]["transactions_raw"])
        .filter(F.col("_batch_id").startswith("2024-01-01"))
        .count()
    )
    assert source_count == bronze_count, (
        f"Transactions JSON->Bronze mismatch: source={source_count}, bronze={bronze_count}"
    )


@pytest.mark.silver
@pytest.mark.initial_load
def test_bronze_to_silver_customers_dedup(spark, tables):
    bronze_count = (
        read_delta(spark, tables["bronze"]["customers_raw"])
        .filter(F.col("_batch_id").startswith("2024-01-01"))
        .select("customer_id").distinct().count()
    )
    silver_current_count = (
        read_delta(spark, tables["silver"]["dim_customer"])
        .filter(F.col("is_current") == True).count()
    )
    assert silver_current_count >= bronze_count, (
        f"Silver current customers ({silver_current_count}) < bronze batch-1 unique ({bronze_count})"
    )


@pytest.mark.silver
@pytest.mark.initial_load
def test_silver_fact_transactions_total_count(spark, tables):
    bronze_total = (
        read_delta(spark, tables["bronze"]["transactions_raw"])
        .filter(F.col("transaction_id").isNotNull()).count()
    )
    silver_total = read_delta(spark, tables["silver"]["fact_transactions"]).count()
    assert silver_total <= bronze_total
    assert count_within_tolerance(bronze_total, silver_total, tolerance_pct=5.0), (
        f"Silver transactions ({silver_total}) is >5% less than bronze ({bronze_total})"
    )


@pytest.mark.silver
@pytest.mark.initial_load
def test_bronze_accounts_to_silver_dim(spark, tables):
    bronze_unique = (
        read_delta(spark, tables["bronze"]["accounts_raw"])
        .select("account_id").distinct().count()
    )
    silver_current = (
        read_delta(spark, tables["silver"]["dim_account"])
        .filter(F.col("is_current") == True).count()
    )
    assert silver_current >= bronze_unique, (
        f"Silver dim_account current ({silver_current}) < bronze unique ({bronze_unique})"
    )


@pytest.mark.gold
@pytest.mark.initial_load
def test_silver_to_gold_account_coverage(spark, tables):
    silver_accounts = (
        read_delta(spark, tables["silver"]["fact_transactions"])
        .select("account_id").distinct().count()
    )
    gold_accounts = read_delta(spark, tables["gold"]["customer_account_balance"]).count()
    assert gold_accounts <= silver_accounts
    assert gold_accounts > 0, "Gold customer_account_balance is empty!"


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_daily_summary_not_empty(spark, tables):
    count = read_delta(spark, tables["gold"]["daily_transaction_summary"]).count()
    assert count > 0, "gold.daily_transaction_summary is empty"


@pytest.mark.gold
@pytest.mark.initial_load
def test_gold_loan_performance_not_empty(spark, tables):
    count = read_delta(spark, tables["gold"]["monthly_loan_performance"]).count()
    assert count > 0, "gold.monthly_loan_performance is empty"


def test_bad_data_duplicate_source_detected(spark):
    df_a = spark.range(10).toDF("id")
    df_b = spark.range(8).toDF("id")
    src, tgt, passed = count_check(df_a, df_b)
    assert not passed
    assert src == 10
    assert tgt == 8

"""Traditional ETL Test: SCD Type 2 — 8 correctness scenarios"""
import pytest
from pyspark.sql import functions as F
from utils.test_helpers import (
    scd2_current_check, scd2_history_check,
    scd2_no_overlap_check, scd2_end_date_null_for_current, dup_check,
)
from utils.spark_utils import read_delta

pytestmark = [pytest.mark.traditional, pytest.mark.scd, pytest.mark.silver]


def dim_customer(spark, tables):
    return read_delta(spark, tables["silver"]["dim_customer"])

def dim_account(spark, tables):
    return read_delta(spark, tables["silver"]["dim_account"])


@pytest.mark.incremental
def test_scd2_customer_one_current_per_id(spark, tables):
    assert scd2_current_check(dim_customer(spark, tables), "customer_id") == 0

@pytest.mark.incremental
def test_scd2_account_one_current_per_id(spark, tables):
    assert scd2_current_check(dim_account(spark, tables), "account_id") == 0

@pytest.mark.incremental
def test_scd2_c002_email_change_creates_history(spark, tables):
    df = dim_customer(spark, tables).filter(F.col("customer_id") == "C002")
    assert df.count() == 2
    assert df.filter(F.col("is_current") == False).count() == 1
    assert df.filter(F.col("is_current") == True).count() == 1
    new_email = df.filter(F.col("is_current") == True).select("email").collect()[0]["email"]
    assert "new" in new_email or new_email != "s.chen@email.com"

@pytest.mark.incremental
def test_scd2_c003_address_change_creates_history(spark, tables):
    df = dim_customer(spark, tables).filter(F.col("customer_id") == "C003")
    assert df.count() == 2

@pytest.mark.incremental
def test_scd2_c001_unchanged_has_one_row(spark, tables):
    df = dim_customer(spark, tables).filter(F.col("customer_id") == "C001")
    assert df.count() == 1
    assert df.filter(F.col("is_current") == True).count() == 1

@pytest.mark.incremental
def test_scd2_customer_no_date_gaps(spark, tables):
    assert scd2_history_check(dim_customer(spark, tables), "customer_id") == 0

@pytest.mark.incremental
def test_scd2_customer_no_date_overlap(spark, tables):
    assert scd2_no_overlap_check(dim_customer(spark, tables), "customer_id") == 0

@pytest.mark.incremental
def test_scd2_c021_new_customer_has_one_row(spark, tables):
    df = dim_customer(spark, tables).filter(F.col("customer_id") == "C021")
    assert df.count() == 1
    row = df.collect()[0]
    assert row["is_current"] == True
    assert str(row["effective_start_date"]) == "2024-01-02"
    assert row["effective_end_date"] is None

@pytest.mark.incremental
def test_scd2_unchanged_accounts_have_one_row(spark, tables):
    df = dim_account(spark, tables)
    multi = df.groupBy("account_id").count().filter(F.col("count") > 1)
    assert multi.count() == 0

@pytest.mark.incremental
def test_scd2_current_records_have_null_end_date(spark, tables):
    assert scd2_end_date_null_for_current(dim_customer(spark, tables)) == 0

@pytest.mark.incremental
def test_scd2_expired_records_have_non_null_end_date(spark, tables):
    expired = (dim_customer(spark, tables)
               .filter(F.col("is_current") == False)
               .filter(F.col("effective_end_date").isNull()).count())
    assert expired == 0

@pytest.mark.incremental
def test_scd2_c001_hash_stable_across_batches(spark, tables):
    hashes = (dim_customer(spark, tables)
              .filter(F.col("customer_id") == "C001")
              .select("record_hash").distinct())
    assert hashes.count() == 1

@pytest.mark.incremental
def test_scd2_c002_has_different_hashes(spark, tables):
    hashes = (dim_customer(spark, tables)
              .filter(F.col("customer_id") == "C002")
              .select("record_hash").distinct())
    assert hashes.count() == 2

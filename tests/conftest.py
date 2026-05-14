"""
conftest.py — Shared fixtures for the banking ETL test suite.

REAL-WORLD APPROACH:
  - Run the pipeline manually first (from CLI), THEN run tests for that layer.
  - NO autouse pipeline bootstrap.

LAYER-BY-LAYER WORKFLOW:
  Step 1:  python pipelines/main.py --batch-date 2024-01-01 --layers bronze
           pytest tests/ -v -m "bronze and initial_load"
  Step 2:  python pipelines/main.py --batch-date 2024-01-01 --layers silver
           pytest tests/ -v -m "silver and initial_load"
  Step 3:  python pipelines/main.py --batch-date 2024-01-01 --layers gold
           pytest tests/ -v -m "gold and initial_load"
  Step 4:  python pipelines/main.py --batch-date 2024-01-02 --layers bronze
  Step 5:  python pipelines/main.py --batch-date 2024-01-02 --layers silver
           pytest tests/ -v -m "silver and incremental"
  Step 6:  python pipelines/main.py --batch-date 2024-01-02 --layers gold
           pytest tests/ -v
"""
import os
import sys
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DecimalType
from config.spark_config import build_spark_session
from config.table_catalog import TABLES


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = build_spark_session("BankingETL-Tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def tables():
    return TABLES


@pytest.fixture(scope="session")
def batch_date_initial():
    return "2024-01-01"


@pytest.fixture(scope="session")
def batch_date_incremental():
    return "2024-01-02"


@pytest.fixture(scope="session")
def project_root():
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ------ Bad data fixtures ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------

@pytest.fixture(scope="session")
def customers_null_id_df(spark):
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("first_name",  StringType(), True),
        StructField("email",       StringType(), True),
    ])
    data = [
        (None,   "Alice",  "alice@email.com"),
        ("C099", "Bob",    "bob@email.com"),
        (None,   "Carol",  "carol@email.com"),
        ("C100", "Dave",   "dave@email.com"),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="session")
def customers_duplicates_df(spark):
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("first_name",  StringType(), True),
        StructField("email",       StringType(), True),
    ])
    data = [
        ("C001", "John",  "john@email.com"),
        ("C001", "John",  "john@email.com"),   # duplicate
        ("C002", "Sarah", "sarah@email.com"),
        ("C002", "Sarah", "sarah@email.com"),   # duplicate
        ("C003", "Mike",  "mike@email.com"),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="session")
def transactions_orphan_fk_df(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("account_id",     StringType(), True),
        StructField("customer_id",    StringType(), True),
        StructField("amount",         StringType(), True),
    ])
    data = [
        ("T001", "X999", "C001", "100.00"),   # X999 does not exist in dim_account
        ("T002", "A001", "C001", "200.00"),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="session")
def accounts_negative_balance_df(spark):
    from pyspark.sql.types import DecimalType
    schema = StructType([
        StructField("account_id",      StringType(), True),
        StructField("customer_id",     StringType(), True),
        StructField("current_balance", StringType(), True),
    ])
    data = [
        ("A001", "C001", "1500.00"),
        ("A002", "C002", "-500.00"),    # negative
        ("A003", "C003", "200.00"),
        ("A004", "C004", "-1200.00"),   # negative
    ]
    df = spark.createDataFrame(data, schema)
    from pyspark.sql import functions as F
    return df.withColumn("current_balance", F.col("current_balance").cast("decimal(18,2)"))


# ------ Good data fixtures ------------------------------------------------------------------------------------------------------------------------------------------------------------------------

@pytest.fixture(scope="session")
def customers_good_df(spark):
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("first_name",  StringType(), True),
        StructField("last_name",   StringType(), True),
        StructField("email",       StringType(), True),
        StructField("kyc_status",  StringType(), True),
    ])
    data = [
        ("C001", "John",  "Smith", "john.smith@email.com",  "VERIFIED"),
        ("C002", "Sarah", "Chen",  "s.chen@email.com",      "VERIFIED"),
        ("C003", "Mike",  "Jones", "m.jones@email.com",     "PENDING"),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture(scope="session")
def transactions_good_df(spark):
    schema = StructType([
        StructField("transaction_id",   StringType(), True),
        StructField("account_id",       StringType(), True),
        StructField("customer_id",      StringType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("amount",           StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("channel",          StringType(), True),
    ])
    data = [
        ("T001", "A001", "C001", "2024-01-01", "250.00",   "DEBIT",  "ONLINE"),
        ("T002", "A001", "C001", "2024-01-01", "1500.00",  "CREDIT", "ATM"),
        ("T003", "A002", "C001", "2024-01-01", "88.00",    "DEBIT",  "MOBILE"),
        ("T004", "A003", "C002", "2024-01-01", "15000.00", "DEBIT",  "ONLINE"),  # fraud: >10k ONLINE
        ("T005", "A004", "C002", "2024-01-01", "5000.00",  "CREDIT", "BRANCH"),
    ]
    from pyspark.sql import functions as F
    df = spark.createDataFrame(data, schema)
    return df.withColumn("amount", F.col("amount").cast("decimal(18,2)"))

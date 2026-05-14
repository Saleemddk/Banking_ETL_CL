import os
from datetime import date, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DateType, BooleanType, IntegerType
from delta.tables import DeltaTable
from utils.spark_utils import read_delta, write_delta
from utils.etl_helpers import compute_record_hash
from config.table_catalog import TABLES
from config.settings import FRAUD_AMOUNT_THRESHOLD, SCD2_END_DATE_SENTINEL, DIM_DATE_START, DIM_DATE_END

CUSTOMER_SCD2_COLS = ["address", "city", "state", "zip_code", "email", "phone", "kyc_status"]
ACCOUNT_SCD2_COLS  = ["account_status", "current_balance", "close_date", "interest_rate"]


class BronzeToSilverPipeline:
    def __init__(self, spark: SparkSession, batch_date: str):
        self.spark = spark
        self.batch_date = batch_date

    # ------ helpers ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _scd2_merge(self, new_df: DataFrame, table_path: str,
                    nk_col: str, tracked_cols: list):
        import os
        new_df = compute_record_hash(new_df, tracked_cols)
        new_df = (
            new_df
            .withColumn("effective_start_date", F.lit(self.batch_date).cast(DateType()))
            .withColumn("effective_end_date", F.lit(None).cast(DateType()))
            .withColumn("is_current", F.lit(True))
        )

        if not os.path.exists(table_path):
            write_delta(new_df, table_path, mode="overwrite")
            return

        target = DeltaTable.forPath(self.spark, table_path)

        # Expire changed records
        target.alias("t").merge(
            new_df.alias("s"),
            f"t.{nk_col} = s.{nk_col} AND t.is_current = true AND t.record_hash != s.record_hash"
        ).whenMatchedUpdate(set={
            "is_current": "false",
            "effective_end_date": f"s.effective_start_date",
        }).execute()

        # Insert new / changed records (skip unchanged)
        existing_current = (
            read_delta(self.spark, table_path)
            .filter(F.col("is_current") == True)
            .select(nk_col, "record_hash")
        )
        to_insert = new_df.join(
            existing_current,
            on=(new_df[nk_col] == existing_current[nk_col]) &
               (new_df["record_hash"] == existing_current["record_hash"]),
            how="left_anti"
        )
        if to_insert.count() > 0:
            write_delta(to_insert, table_path, mode="append")

    # ------ dim_customer ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_dim_customer(self):
        df = (
            read_delta(self.spark, TABLES["bronze"]["customers_raw"])
            .filter(F.col("_batch_id").startswith(self.batch_date))
            .filter(F.col("customer_id").isNotNull())
            .dropDuplicates(["customer_id"])
            .withColumn("email", F.lower(F.trim(F.col("email"))))
            .withColumn("date_of_birth", F.col("date_of_birth").cast(DateType()))
            .withColumn("created_date",  F.col("created_date").cast(DateType()))
        )
        from pyspark.sql.functions import monotonically_increasing_id, concat, lit
        df = df.withColumn("surrogate_key",
                           F.concat(F.lit("CUST-"), F.col("customer_id"), F.lit("-"), F.lit(self.batch_date)))
        self._scd2_merge(df, TABLES["silver"]["dim_customer"], "customer_id", CUSTOMER_SCD2_COLS)

    # ------ dim_account ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_dim_account(self):
        df = (
            read_delta(self.spark, TABLES["bronze"]["accounts_raw"])
            .filter(F.col("_batch_id").startswith(self.batch_date))
            .filter(F.col("account_id").isNotNull())
            .dropDuplicates(["account_id"])
            .withColumn("current_balance", F.col("current_balance").cast(DecimalType(18, 2)))
            .withColumn("interest_rate",   F.col("interest_rate").cast(DecimalType(8, 4)))
            .withColumn("open_date",       F.col("open_date").cast(DateType()))
            .withColumn("close_date",      F.col("close_date").cast(DateType()))
        )
        df = df.withColumn("surrogate_key",
                           F.concat(F.lit("ACCT-"), F.col("account_id"), F.lit("-"), F.lit(self.batch_date)))
        self._scd2_merge(df, TABLES["silver"]["dim_account"], "account_id", ACCOUNT_SCD2_COLS)

    # ------ dim_branch ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_dim_branch(self):
        import os
        path = TABLES["silver"]["dim_branch"]
        if os.path.exists(path):
            return  # branches don't change
        df = (
            read_delta(self.spark, TABLES["bronze"]["branches_raw"])
            .filter(F.col("branch_id").isNotNull())
            .dropDuplicates(["branch_id"])
        )
        df = compute_record_hash(df, ["branch_name", "address", "city", "state"])
        df = (df
              .withColumn("surrogate_key", F.concat(F.lit("BR-"), F.col("branch_id")))
              .withColumn("effective_start_date", F.lit(self.batch_date).cast(DateType()))
              .withColumn("effective_end_date", F.lit(None).cast(DateType()))
              .withColumn("is_current", F.lit(True)))
        write_delta(df, path, mode="overwrite")

    # ------ dim_card ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_dim_card(self):
        import os
        path = TABLES["silver"]["dim_card"]
        if os.path.exists(path):
            return
        df = (
            read_delta(self.spark, TABLES["bronze"]["cards_raw"])
            .filter(F.col("card_id").isNotNull())
            .dropDuplicates(["card_id"])
            .withColumn("credit_limit", F.col("credit_limit").cast(DecimalType(12, 2)))
            .withColumn("issued_date",  F.col("issued_date").cast(DateType()))
        )
        df = compute_record_hash(df, ["card_status", "credit_limit"])
        df = (df
              .withColumn("surrogate_key", F.concat(F.lit("CARD-"), F.col("card_id")))
              .withColumn("effective_start_date", F.lit(self.batch_date).cast(DateType()))
              .withColumn("effective_end_date", F.lit(None).cast(DateType()))
              .withColumn("is_current", F.lit(True)))
        write_delta(df, path, mode="overwrite")

    # ------ dim_date ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_dim_date(self):
        import os
        path = TABLES["silver"]["dim_date"]
        if os.path.exists(path):
            return
        start = date.fromisoformat(DIM_DATE_START)
        end   = date.fromisoformat(DIM_DATE_END)
        days  = (end - start).days + 1
        date_list = [start + timedelta(days=i) for i in range(days)]
        rows = []
        for d in date_list:
            rows.append((
                int(d.strftime("%Y%m%d")),
                d,
                d.year,
                d.month,
                d.day,
                (d.month - 1) // 3 + 1,
                d.isocalendar()[1],
                d.weekday() >= 5,
                d.strftime("%B"),
                d.strftime("%A"),
            ))
        df = self.spark.createDataFrame(rows, [
            "date_key", "calendar_date", "year", "month", "day",
            "quarter", "week_of_year", "is_weekend", "month_name", "day_name"
        ])
        df = df.withColumn("calendar_date", F.col("calendar_date").cast(DateType()))
        write_delta(df, path, mode="overwrite")

    # ------ fact_transactions ---------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_fact_transactions(self):
        bronze = (
            read_delta(self.spark, TABLES["bronze"]["transactions_raw"])
            .filter(F.col("_batch_id").startswith(self.batch_date))
            .filter(F.col("transaction_id").isNotNull())
            .withColumn("amount", F.col("amount").cast(DecimalType(18, 2)))
            .withColumn("transaction_date", F.col("transaction_date").cast(DateType()))
            .withColumn("is_flagged_fraud",
                        (F.col("amount") > FRAUD_AMOUNT_THRESHOLD) &
                        (F.col("channel") == "ONLINE"))
        )
        # Lookup surrogate keys
        dim_acct = (read_delta(self.spark, TABLES["silver"]["dim_account"])
                    .filter(F.col("is_current") == True)
                    .select(F.col("account_id"), F.col("surrogate_key").alias("account_surrogate_key")))
        dim_cust = (read_delta(self.spark, TABLES["silver"]["dim_customer"])
                    .filter(F.col("is_current") == True)
                    .select(F.col("customer_id"), F.col("surrogate_key").alias("customer_surrogate_key")))

        fact = (bronze
                .join(dim_acct, on="account_id", how="left")
                .join(dim_cust, on="customer_id", how="left"))
        write_delta(fact, TABLES["silver"]["fact_transactions"], mode="append")

    # ------ fact_loan_payments ------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _load_fact_loan_payments(self):
        import os
        path = TABLES["silver"]["fact_loan_payments"]
        if os.path.exists(path):
            return
        df = (
            read_delta(self.spark, TABLES["bronze"]["loans_raw"])
            .filter(F.col("loan_id").isNotNull())
            .withColumn("principal_amount", F.col("principal_amount").cast(DecimalType(18, 2)))
            .withColumn("monthly_payment",  F.col("monthly_payment").cast(DecimalType(18, 2)))
            .withColumn("interest_rate",    F.col("interest_rate").cast(DecimalType(8, 4)))
            .withColumn("term_months",      F.col("term_months").cast(IntegerType()))
            .withColumn("start_date",       F.col("start_date").cast(DateType()))
            .withColumn("end_date",         F.col("end_date").cast(DateType()))
        )
        # Derive payment columns from loan data
        df = (df
              .withColumn("payment_id",
                          F.concat(F.col("loan_id"), F.lit("-"), F.lit(self.batch_date)))
              .withColumn("payment_date",     F.lit(self.batch_date).cast(DateType()))
              .withColumn("principal_paid",   (F.col("monthly_payment") * F.lit(0.7)).cast(DecimalType(18, 2)))
              .withColumn("interest_paid",    (F.col("monthly_payment") * F.lit(0.3)).cast(DecimalType(18, 2)))
              .withColumn("total_payment",    F.col("monthly_payment"))
              .withColumn("outstanding_balance",
                          (F.col("principal_amount") - F.col("principal_paid")).cast(DecimalType(18, 2)))
              .withColumn("loan_status",      F.col("loan_status"))
              .withColumn("_batch_id",        F.lit(self.batch_date)))
        write_delta(df, path, mode="overwrite")

    def run(self):
        self._load_dim_date()
        self._load_dim_branch()
        self._load_dim_card()
        self._load_dim_customer()
        self._load_dim_account()
        self._load_fact_transactions()
        self._load_fact_loan_payments()

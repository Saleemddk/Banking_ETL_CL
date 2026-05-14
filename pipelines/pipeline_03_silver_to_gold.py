from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from utils.spark_utils import read_delta, write_delta
from config.table_catalog import TABLES


class SilverToGoldPipeline:
    def __init__(self, spark: SparkSession, batch_date: str):
        self.spark = spark
        self.batch_date = batch_date

    def _daily_transaction_summary(self):
        fact = read_delta(self.spark, TABLES["silver"]["fact_transactions"])
        summary = (
            fact.groupBy("transaction_date", "account_id", "customer_id")
            .agg(
                F.count("transaction_id").alias("transaction_count"),
                F.sum("amount").cast(DecimalType(18, 2)).alias("total_amount"),
                F.sum(F.when(F.col("transaction_type") == "CREDIT", F.col("amount"))
                      .otherwise(F.lit(0))).cast(DecimalType(18, 2)).alias("total_credits"),
                F.sum(F.when(F.col("transaction_type") == "DEBIT", F.col("amount"))
                      .otherwise(F.lit(0))).cast(DecimalType(18, 2)).alias("total_debits"),
                F.sum(F.when(F.col("is_flagged_fraud") == True, F.lit(1))
                      .otherwise(F.lit(0))).alias("flagged_count"),
            )
            .withColumn("net_amount",
                        (F.col("total_credits") - F.col("total_debits")).cast(DecimalType(18, 2)))
            .withColumn("_processed_date", F.lit(self.batch_date))
        )
        write_delta(summary, TABLES["gold"]["daily_transaction_summary"], mode="overwrite")

    def _customer_account_balance(self):
        fact = read_delta(self.spark, TABLES["silver"]["fact_transactions"])
        dim_cust = (read_delta(self.spark, TABLES["silver"]["dim_customer"])
                    .filter(F.col("is_current") == True)
                    .select("customer_id", "first_name", "last_name"))
        dim_acct = (read_delta(self.spark, TABLES["silver"]["dim_account"])
                    .filter(F.col("is_current") == True)
                    .select("account_id", "account_type", "account_status"))

        agg = (
            fact.groupBy("account_id", "customer_id")
            .agg(
                F.sum(F.when(F.col("transaction_type") == "CREDIT", F.col("amount"))
                      .otherwise(F.lit(0))).cast(DecimalType(18, 2)).alias("total_credits"),
                F.sum(F.when(F.col("transaction_type") == "DEBIT", F.col("amount"))
                      .otherwise(F.lit(0))).cast(DecimalType(18, 2)).alias("total_debits"),
                F.count("transaction_id").alias("transaction_count"),
                F.max("transaction_date").alias("last_transaction_date"),
            )
            .withColumn("calculated_balance",
                        (F.col("total_credits") - F.col("total_debits")).cast(DecimalType(18, 2)))
        )
        result = (agg
                  .join(dim_cust, on="customer_id", how="left")
                  .join(dim_acct, on="account_id",  how="left")
                  .withColumn("_processed_date", F.lit(self.batch_date)))
        write_delta(result, TABLES["gold"]["customer_account_balance"], mode="overwrite")

    def _monthly_loan_performance(self):
        loans = read_delta(self.spark, TABLES["silver"]["fact_loan_payments"])
        result = (
            loans
            .withColumn("year_month", F.date_format(F.col("payment_date"), "yyyy-MM"))
            .groupBy("year_month", "loan_type")
            .agg(
                F.count("loan_id").alias("loan_count"),
                F.sum("principal_paid").cast(DecimalType(18, 2)).alias("total_principal_paid"),
                F.sum("interest_paid").cast(DecimalType(18, 2)).alias("total_interest_paid"),
                F.sum("total_payment").cast(DecimalType(18, 2)).alias("total_repaid"),
                F.avg("outstanding_balance").cast(DecimalType(18, 2)).alias("avg_outstanding_balance"),
                F.sum(F.when(F.col("loan_status") == "ACTIVE", 1).otherwise(0)).alias("active_count"),
                F.sum(F.when(F.col("loan_status") == "DEFAULTED", 1).otherwise(0)).alias("defaulted_count"),
            )
            .withColumn("_processed_date", F.lit(self.batch_date))
        )
        write_delta(result, TABLES["gold"]["monthly_loan_performance"], mode="overwrite")

    def _fraud_indicators(self):
        fact = read_delta(self.spark, TABLES["silver"]["fact_transactions"])
        flagged = (
            fact.filter(F.col("is_flagged_fraud") == True)
            .groupBy("customer_id", "account_id")
            .agg(
                F.count("transaction_id").alias("flagged_count"),
                F.sum("amount").cast("decimal(18,2)").alias("total_flagged_amount"),
                F.max("transaction_date").alias("last_flagged_date"),
            )
            .withColumn("_processed_date", F.lit(self.batch_date))
        )
        write_delta(flagged, TABLES["gold"]["fraud_indicators"], mode="overwrite")

    def run(self):
        self._daily_transaction_summary()
        self._customer_account_balance()
        self._monthly_loan_performance()
        self._fraud_indicators()

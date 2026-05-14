"""
test_transformation_logic.py
Verify business-rule transformations applied by the Silver and Gold pipelines.
Markers: traditional, silver/gold, initial_load / incremental
"""
import pytest
from pyspark.sql import functions as F

pytestmark = [pytest.mark.traditional]


# ── fraud flagging ────────────────────────────────────────────────────────────

@pytest.mark.silver
@pytest.mark.initial_load
class TestFraudFlagLogic:

    def test_large_online_txn_flagged(self, spark, tables):
        """Transactions >$10k via ONLINE channel must have is_flagged_fraud=True."""
        df = spark.read.format("delta").load(tables["fact_transactions"])
        large_online = df.filter(
            (F.col("amount") > 10000) & (F.col("channel") == "ONLINE")
        )
        assert large_online.count() > 0, "Seed data must include large ONLINE txns"
        not_flagged = large_online.filter(F.col("is_flagged_fraud") == False).count()
        assert not_flagged == 0,             f"{not_flagged} large-ONLINE txns were NOT flagged — rule broken"

    def test_small_txn_not_flagged(self, spark, tables):
        """Transactions <==$10k should not be flagged (unless other rules)."""
        df = spark.read.format("delta").load(tables["fact_transactions"])
        small = df.filter(F.col("amount") <= 10000)
        # Among small txns, none should be fraud-flagged by the amount rule
        wrongly_flagged = small.filter(
            (F.col("is_flagged_fraud") == True) & (F.col("channel") == "ONLINE")
        ).count()
        assert wrongly_flagged == 0

    def test_branch_online_combo_not_flagged(self, spark, tables):
        """$15k at BRANCH should NOT be flagged (only ONLINE triggers the rule)."""
        df = spark.read.format("delta").load(tables["fact_transactions"])
        large_branch = df.filter(
            (F.col("amount") > 10000) & (F.col("channel") == "BRANCH")
        )
        if large_branch.count() == 0:
            pytest.skip("No large BRANCH transactions in seed data")
        flagged = large_branch.filter(F.col("is_flagged_fraud") == True).count()
        assert flagged == 0, "BRANCH channel >$10k must NOT be fraud-flagged"


# ── email normalisation ───────────────────────────────────────────────────────

@pytest.mark.silver
@pytest.mark.initial_load
class TestEmailNormalisation:

    def test_email_is_lowercase(self, spark, tables):
        """Silver dim_customer emails must be all-lowercase."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        mixed_case = df.filter(
            F.col("email") != F.lower(F.col("email"))
        ).count()
        assert mixed_case == 0,             f"{mixed_case} customer emails still have uppercase letters"


# ── balance derivation (Gold) ─────────────────────────────────────────────────

@pytest.mark.gold
@pytest.mark.initial_load
class TestBalanceDerivation:

    def test_balance_equals_credits_minus_debits(self, spark, tables):
        """customer_account_balance.net_balance == total_credits - total_debits."""
        df = spark.read.format("delta").load(tables["customer_account_balance"])
        if df.count() == 0:
            pytest.skip("customer_account_balance is empty")

        discrepancies = df.filter(
            F.abs(
                F.col("net_balance") - (F.col("total_credits") - F.col("total_debits"))
            ) > 0.01
        ).count()
        assert discrepancies == 0,             f"{discrepancies} rows where net_balance ≠ credits − debits"

    def test_total_credits_non_negative(self, spark, tables):
        df = spark.read.format("delta").load(tables["customer_account_balance"])
        if df.count() == 0:
            pytest.skip("customer_account_balance is empty")
        neg = df.filter(F.col("total_credits") < 0).count()
        assert neg == 0, "total_credits must never be negative"


# ── daily transaction summary aggregation ─────────────────────────────────────

@pytest.mark.gold
@pytest.mark.initial_load
class TestDailyTransactionSummary:

    def test_transaction_count_matches_silver(self, spark, tables):
        """Sum of txn_count in gold must equal total rows in silver fact_transactions."""
        silver_count = spark.read.format("delta").load(
            tables["fact_transactions"]
        ).count()
        gold_sum = spark.read.format("delta").load(
            tables["daily_transaction_summary"]
        ).agg(F.sum("txn_count")).collect()[0][0] or 0
        assert gold_sum == silver_count,             f"Gold txn_count sum ({gold_sum}) ≠ Silver row count ({silver_count})"

    def test_gold_total_amount_matches_silver(self, spark, tables):
        """Sum of total_amount in gold must equal sum of amount in silver."""
        silver_sum = spark.read.format("delta").load(
            tables["fact_transactions"]
        ).agg(F.sum("amount")).collect()[0][0] or 0

        gold_sum = spark.read.format("delta").load(
            tables["daily_transaction_summary"]
        ).agg(F.sum("total_amount")).collect()[0][0] or 0

        assert abs(float(silver_sum) - float(gold_sum)) < 0.01,             f"Amount mismatch: silver={silver_sum}, gold={gold_sum}"


# ── SCD2 incremental: changed values visible in Silver ────────────────────────

@pytest.mark.silver
@pytest.mark.incremental
class TestIncrementalTransformations:

    def test_new_email_in_current_record(self, spark, tables):
        """After batch 2024-01-02, C002's current record has the new email."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        current_c002 = df.filter(
            (F.col("customer_id") == "C002") & (F.col("is_current") == True)
        )
        row = current_c002.collect()
        assert len(row) == 1
        assert row[0]["email"] == "sarah.chen.new@gmail.com",             f"Expected new email, got: {row[0]['email']}"

    def test_old_email_in_history_record(self, spark, tables):
        """C002's historical record should carry the original email."""
        df = spark.read.format("delta").load(tables["dim_customer"])
        hist_c002 = df.filter(
            (F.col("customer_id") == "C002") & (F.col("is_current") == False)
        )
        row = hist_c002.collect()
        assert len(row) >= 1
        assert row[0]["email"] == "sarah.chen@gmail.com",             f"Expected old email in history, got: {row[0]['email']}"

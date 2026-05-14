"""
test_data_accuracy.py
Domain / enum / regex accuracy checks — Silver layer.
Markers: data_quality, silver, initial_load
"""
import pytest
from utils.test_helpers import domain_check, regex_check

pytestmark = [pytest.mark.data_quality, pytest.mark.silver, pytest.mark.initial_load]

VALID_TXN_TYPES   = {"CREDIT", "DEBIT", "TRANSFER", "REVERSAL"}
VALID_CHANNELS    = {"ONLINE", "BRANCH", "ATM", "MOBILE"}
VALID_KYC         = {"VERIFIED", "PENDING", "FAILED"}
VALID_ACCT_TYPES  = {"CHECKING", "SAVINGS", "CREDIT", "LOAN"}
VALID_ACCT_STATUS = {"ACTIVE", "CLOSED", "SUSPENDED", "DORMANT"}
VALID_LOAN_TYPES  = {"MORTGAGE", "AUTO", "PERSONAL", "STUDENT"}
VALID_CARD_STATUS = {"ACTIVE", "BLOCKED", "EXPIRED", "SUSPENDED"}

US_STATES = {
    "AL","AK","AZ","AR","CA","CO","CT","DE","FL","GA","HI","ID","IL","IN",
    "IA","KS","KY","LA","ME","MD","MA","MI","MN","MS","MO","MT","NE","NV",
    "NH","NJ","NM","NY","NC","ND","OH","OK","OR","PA","RI","SC","SD","TN",
    "TX","UT","VT","VA","WA","WV","WI","WY","DC",
}

EMAIL_PATTERN = r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"


# ── transaction_type / channel ────────────────────────────────────────────────

class TestTransactionDomains:

    def test_transaction_type_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        violations = domain_check(df, "transaction_type", VALID_TXN_TYPES)
        assert violations == 0, f"{violations} rows with invalid transaction_type"

    def test_channel_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_transactions"])
        violations = domain_check(df, "channel", VALID_CHANNELS)
        assert violations == 0, f"{violations} rows with invalid channel"

    # Negative
    def test_bad_type_detected(self, transactions_bad_df):
        # Insert a known-bad type into the fixture
        from pyspark.sql import functions as F
        bad = transactions_bad_df.withColumn(
            "transaction_type", F.lit("WIRE_TRANSFER")
        )
        violations = domain_check(bad, "transaction_type", VALID_TXN_TYPES)
        assert violations > 0, "WIRE_TRANSFER is not a valid type — should be caught"


# ── kyc_status ────────────────────────────────────────────────────────────────

class TestKycDomain:

    def test_kyc_status_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        violations = domain_check(df, "kyc_status", VALID_KYC)
        assert violations == 0, f"{violations} customers with invalid kyc_status"


# ── account domains ───────────────────────────────────────────────────────────

class TestAccountDomains:

    def test_account_type_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        violations = domain_check(df, "account_type", VALID_ACCT_TYPES)
        assert violations == 0

    def test_account_status_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_account"])
        violations = domain_check(df, "status", VALID_ACCT_STATUS)
        assert violations == 0


# ── loan / card domains ───────────────────────────────────────────────────────

class TestLoanCardDomains:

    def test_loan_type_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["fact_loan_payments"])
        if df.count() == 0:
            pytest.skip("fact_loan_payments empty")
        violations = domain_check(df, "loan_type", VALID_LOAN_TYPES)
        assert violations == 0

    def test_card_status_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_card"])
        if df.count() == 0:
            pytest.skip("dim_card empty")
        violations = domain_check(df, "card_status", VALID_CARD_STATUS)
        assert violations == 0


# ── email regex ───────────────────────────────────────────────────────────────

class TestEmailRegex:

    def test_email_format_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        violations = regex_check(df, "email", EMAIL_PATTERN)
        assert violations == 0, f"{violations} customers have malformed email"

    # Negative
    def test_malformed_email_detected(self, customers_null_id_df):
        """The null-id fixture includes a malformed email 'not-an-email'."""
        violations = regex_check(customers_null_id_df, "email", EMAIL_PATTERN)
        assert violations > 0, "Malformed email should be detected by regex check"


# ── US state codes ────────────────────────────────────────────────────────────

class TestStateCode:

    def test_state_codes_valid(self, spark, tables):
        df = spark.read.format("delta").load(tables["dim_customer"])
        violations = domain_check(df, "state", US_STATES)
        assert violations == 0, f"{violations} customers have invalid state code"

from pyspark.sql.types import StructType, StructField, StringType

_AUDIT = [
    StructField("_ingestion_timestamp", StringType(), True),
    StructField("_source_file",         StringType(), True),
    StructField("_batch_id",            StringType(), True),
]

CUSTOMERS_BRONZE = StructType([
    StructField("customer_id",   StringType(), True),
    StructField("first_name",    StringType(), True),
    StructField("last_name",     StringType(), True),
    StructField("email",         StringType(), True),
    StructField("phone",         StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("address",       StringType(), True),
    StructField("city",          StringType(), True),
    StructField("state",         StringType(), True),
    StructField("zip_code",      StringType(), True),
    StructField("kyc_status",    StringType(), True),
    StructField("created_date",  StringType(), True),
    StructField("source_system", StringType(), True),
] + _AUDIT)

ACCOUNTS_BRONZE = StructType([
    StructField("account_id",      StringType(), True),
    StructField("customer_id",     StringType(), True),
    StructField("account_type",    StringType(), True),
    StructField("account_status",  StringType(), True),
    StructField("open_date",       StringType(), True),
    StructField("close_date",      StringType(), True),
    StructField("current_balance", StringType(), True),
    StructField("currency",        StringType(), True),
    StructField("branch_id",       StringType(), True),
    StructField("interest_rate",   StringType(), True),
    StructField("source_system",   StringType(), True),
] + _AUDIT)

TRANSACTIONS_BRONZE = StructType([
    StructField("transaction_id",   StringType(), True),
    StructField("account_id",       StringType(), True),
    StructField("customer_id",      StringType(), True),
    StructField("transaction_date", StringType(), True),
    StructField("amount",           StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("channel",          StringType(), True),
    StructField("merchant_id",      StringType(), True),
    StructField("merchant_category",StringType(), True),
    StructField("description",      StringType(), True),
    StructField("reference_number", StringType(), True),
    StructField("source_system",    StringType(), True),
] + _AUDIT)

LOANS_BRONZE = StructType([
    StructField("loan_id",          StringType(), True),
    StructField("customer_id",      StringType(), True),
    StructField("account_id",       StringType(), True),
    StructField("loan_type",        StringType(), True),
    StructField("principal_amount", StringType(), True),
    StructField("interest_rate",    StringType(), True),
    StructField("term_months",      StringType(), True),
    StructField("start_date",       StringType(), True),
    StructField("end_date",         StringType(), True),
    StructField("loan_status",      StringType(), True),
    StructField("monthly_payment",  StringType(), True),
    StructField("source_system",    StringType(), True),
] + _AUDIT)

CARDS_BRONZE = StructType([
    StructField("card_id",            StringType(), True),
    StructField("customer_id",        StringType(), True),
    StructField("account_id",         StringType(), True),
    StructField("card_type",          StringType(), True),
    StructField("card_number_last4",  StringType(), True),
    StructField("expiry_date",        StringType(), True),
    StructField("card_status",        StringType(), True),
    StructField("credit_limit",       StringType(), True),
    StructField("issued_date",        StringType(), True),
    StructField("source_system",      StringType(), True),
] + _AUDIT)

BRANCHES_BRONZE = StructType([
    StructField("branch_id",    StringType(), True),
    StructField("branch_name",  StringType(), True),
    StructField("branch_code",  StringType(), True),
    StructField("address",      StringType(), True),
    StructField("city",         StringType(), True),
    StructField("state",        StringType(), True),
    StructField("zip_code",     StringType(), True),
    StructField("phone",        StringType(), True),
    StructField("manager_name", StringType(), True),
    StructField("open_date",    StringType(), True),
    StructField("source_system",StringType(), True),
] + _AUDIT)

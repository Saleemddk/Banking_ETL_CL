from config.settings import BRONZE_PATH, SILVER_PATH, GOLD_PATH

TABLES = {
    "bronze": {
        "customers_raw":    f"{BRONZE_PATH}/customers_raw",
        "accounts_raw":     f"{BRONZE_PATH}/accounts_raw",
        "transactions_raw": f"{BRONZE_PATH}/transactions_raw",
        "loans_raw":        f"{BRONZE_PATH}/loans_raw",
        "cards_raw":        f"{BRONZE_PATH}/cards_raw",
        "branches_raw":     f"{BRONZE_PATH}/branches_raw",
    },
    "silver": {
        "dim_customer":       f"{SILVER_PATH}/dim_customer",
        "dim_account":        f"{SILVER_PATH}/dim_account",
        "dim_branch":         f"{SILVER_PATH}/dim_branch",
        "dim_card":           f"{SILVER_PATH}/dim_card",
        "dim_date":           f"{SILVER_PATH}/dim_date",
        "fact_transactions":  f"{SILVER_PATH}/fact_transactions",
        "fact_loan_payments": f"{SILVER_PATH}/fact_loan_payments",
    },
    "gold": {
        "daily_transaction_summary": f"{GOLD_PATH}/daily_transaction_summary",
        "customer_account_balance":  f"{GOLD_PATH}/customer_account_balance",
        "monthly_loan_performance":  f"{GOLD_PATH}/monthly_loan_performance",
        "fraud_indicators":          f"{GOLD_PATH}/fraud_indicators",
    },
}

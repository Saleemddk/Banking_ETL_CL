# Silver-to-Gold Specification (STM)

> **Pipeline**: `pipeline_03_silver_to_gold.py`
> **Pattern**: GROUP BY aggregations, JOINs, KPI derivations → overwrite Gold Delta tables

---

## daily_transaction_summary

**Source**: `fact_transactions`
**Grain**: One row per (transaction_date, account_id)

| Silver Column    | Gold Column       | Aggregation / Rule            |
|------------------|-------------------|-------------------------------|
| transaction_date | transaction_date  | GROUP BY key                  |
| account_id       | account_id        | GROUP BY key                  |
| transaction_id   | txn_count         | COUNT(transaction_id)         |
| amount           | total_amount      | SUM(amount)                   |
| amount WHERE type IN (CREDIT) | total_credits | SUM(amount)        |
| amount WHERE type IN (DEBIT, TRANSFER) | total_debits | SUM(amount) |
| is_flagged_fraud | fraud_count       | SUM(CAST is_flagged_fraud INT)|

---

## customer_account_balance

**Sources**: `dim_customer` (is_current=True) JOIN `dim_account` (is_current=True)
            JOIN `daily_transaction_summary`
**Grain**: One row per (customer_id, account_id)

| Source Column              | Gold Column        | Rule                              |
|----------------------------|--------------------|-----------------------------------|
| dim_customer.customer_id   | customer_id        | JOIN key                          |
| dim_customer.first_name    | first_name         | pass-through                      |
| dim_customer.last_name     | last_name          | pass-through                      |
| dim_account.account_id     | account_id         | JOIN key                          |
| dim_account.account_type   | account_type       | pass-through                      |
| SUM(total_credits)         | total_credits      | SUM across all dates              |
| SUM(total_debits)          | total_debits       | SUM across all dates              |
| total_credits - total_debits | net_balance      | derived column                    |
| MAX(transaction_date)      | last_transaction_date | most recent activity           |

---

## monthly_loan_performance

**Source**: `fact_loan_payments`
**Grain**: One row per (year_month, loan_type)

| Silver Column   | Gold Column          | Aggregation         |
|-----------------|----------------------|---------------------|
| start_date      | year_month           | date_format "yyyy-MM" GROUP BY |
| loan_type       | loan_type            | GROUP BY key        |
| loan_id         | loan_count           | COUNT(loan_id)      |
| principal_amount| total_principal      | SUM(principal_amount)|
| interest_rate   | avg_interest_rate    | AVG(interest_rate)  |

---

## fraud_indicators

**Source**: `fact_transactions` JOIN `dim_account` JOIN `dim_customer`
**Rules applied**:

| Rule                                              | Flag Column         |
|---------------------------------------------------|---------------------|
| amount > 10,000 AND channel = ONLINE              | is_large_online     |
| transaction_type = TRANSFER AND amount % 1000 = 0 | is_round_number     |
| HOUR(transaction_timestamp) BETWEEN 0 AND 4       | is_midnight_txn     |
| COUNT(flagged) > 3 in last 30 days per customer   | is_high_frequency   |

**Grain**: One row per (customer_id, account_id) with aggregated flag counts.

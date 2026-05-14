# Source-to-Bronze Specification (STM)

> **Pipeline**: `pipeline_01_source_to_bronze.py`
> **Pattern**: Read raw → add 3 audit columns → append to Delta (all columns remain StringType)

---

## Customers  (CRM CSV → `bronze/customers_raw`)

| Source Column    | Bronze Column       | Type   | Nullable | Transformation          |
|------------------|---------------------|--------|----------|-------------------------|
| customer_id      | customer_id         | string | N        | None (pass-through)     |
| first_name       | first_name          | string | N        | None                    |
| last_name        | last_name           | string | N        | None                    |
| email            | email               | string | Y        | None                    |
| phone            | phone               | string | Y        | None                    |
| date_of_birth    | date_of_birth       | string | Y        | None (raw string)       |
| address          | address             | string | Y        | None                    |
| city             | city                | string | Y        | None                    |
| state            | state               | string | Y        | None                    |
| zip_code         | zip_code            | string | Y        | None                    |
| kyc_status       | kyc_status          | string | Y        | None                    |
| credit_score     | credit_score        | string | Y        | None                    |
| *(generated)*    | _ingestion_timestamp| timestamp | N     | `current_timestamp()`   |
| *(generated)*    | _source_file        | string | N        | input_file_name()       |
| *(generated)*    | _batch_id           | string | N        | `YYYYMMDD_HHMMSS_uuid4` |

---

## Accounts  (Core Banking CSV → `bronze/accounts_raw`)

| Source Column | Bronze Column       | Type   | Nullable | Transformation |
|---------------|---------------------|--------|----------|----------------|
| account_id    | account_id          | string | N        | None           |
| customer_id   | customer_id         | string | N        | None           |
| account_type  | account_type        | string | N        | None           |
| balance       | balance             | string | Y        | None (raw)     |
| status        | status              | string | N        | None           |
| open_date     | open_date           | string | Y        | None (raw)     |
| close_date    | close_date          | string | Y        | None           |
| credit_limit  | credit_limit        | string | Y        | None           |
| branch_id     | branch_id           | string | Y        | None           |
| *(generated)* | _ingestion_timestamp | timestamp | N    | current_timestamp() |
| *(generated)* | _source_file        | string | N        | input_file_name()   |
| *(generated)* | _batch_id           | string | N        | batch UUID          |

---

## Transactions  (Core Banking JSON → `bronze/transactions_raw`)

| Source Column    | Bronze Column       | Type   | Nullable | Transformation |
|------------------|---------------------|--------|----------|----------------|
| transaction_id   | transaction_id      | string | N        | None           |
| account_id       | account_id          | string | N        | None           |
| transaction_type | transaction_type    | string | N        | None           |
| amount           | amount              | string | N        | None (raw)     |
| transaction_date | transaction_date    | string | N        | None (raw)     |
| channel          | channel             | string | Y        | None           |
| merchant         | merchant            | string | Y        | None           |
| description      | description         | string | Y        | None           |
| reference_id     | reference_id        | string | Y        | None           |
| *(generated)*    | _ingestion_timestamp| timestamp | N     | current_timestamp() |
| *(generated)*    | _source_file        | string | N        | input_file_name()   |
| *(generated)*    | _batch_id           | string | N        | batch UUID          |

---

## Loans  (Loan System CSV → `bronze/loans_raw`)

| Source Column   | Bronze Column        | Type   | Nullable |
|-----------------|----------------------|--------|----------|
| loan_id         | loan_id              | string | N        |
| customer_id     | customer_id          | string | N        |
| loan_type       | loan_type            | string | N        |
| principal_amount| principal_amount     | string | Y        |
| interest_rate   | interest_rate        | string | Y        |
| term_months     | term_months          | string | Y        |
| start_date      | start_date           | string | Y        |
| end_date        | end_date             | string | Y        |
| status          | status               | string | N        |
| *(generated)*   | _ingestion_timestamp | timestamp | N     |

---

## Cards  (Card Mgmt CSV → `bronze/cards_raw`)

| Source Column   | Bronze Column        | Type   | Nullable |
|-----------------|----------------------|--------|----------|
| card_id         | card_id              | string | N        |
| account_id      | account_id           | string | N        |
| card_type       | card_type            | string | N        |
| card_number_last4 | card_number_last4  | string | N        |
| expiry_date     | expiry_date          | string | Y        |
| card_status     | card_status          | string | N        |
| credit_limit    | credit_limit         | string | Y        |
| issued_date     | issued_date          | string | Y        |
| *(generated)*   | _ingestion_timestamp | timestamp | N     |

---

## Branches  (HR CSV → `bronze/branches_raw`)

| Source Column | Bronze Column        | Type   | Nullable |
|---------------|----------------------|--------|----------|
| branch_id     | branch_id            | string | N        |
| branch_name   | branch_name          | string | N        |
| city          | city                 | string | Y        |
| state         | state                | string | Y        |
| zip_code      | zip_code             | string | Y        |
| phone         | phone                | string | Y        |
| manager_id    | manager_id           | string | Y        |
| *(generated)* | _ingestion_timestamp | timestamp | N     |

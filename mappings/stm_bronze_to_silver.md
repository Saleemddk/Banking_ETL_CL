# Bronze-to-Silver Specification (STM)

> **Pipeline**: `pipeline_02_bronze_to_silver.py`
> **Pattern**: Cast types → cleanse → SCD2 merge (dims) / validate + FK lookup (facts)

---

## dim_customer  (SCD Type 2)

**Natural Key**: `customer_id`
**SCD2 Tracked Columns**: `email`, `phone`, `address`, `kyc_status`

| Bronze Column    | Silver Column        | Cast / Rule                               |
|------------------|----------------------|-------------------------------------------|
| customer_id      | customer_id          | string (PK)                               |
| first_name       | first_name           | trim()                                    |
| last_name        | last_name            | trim()                                    |
| email            | email                | lower(trim())                             |
| phone            | phone                | trim()                                    |
| date_of_birth    | date_of_birth        | cast(DateType) format `yyyy-MM-dd`        |
| address          | address              | trim()                                    |
| city             | city                 | trim()                                    |
| state            | state                | upper(trim())                             |
| zip_code         | zip_code             | trim()                                    |
| kyc_status       | kyc_status           | upper(trim())                             |
| credit_score     | credit_score         | cast(IntegerType)                         |
| *(generated)*    | surrogate_key        | sha2(customer_id + effective_start_date)  |
| *(generated)*    | effective_start_date | batch_date (DateType)                     |
| *(generated)*    | effective_end_date   | null → filled on expiry                   |
| *(generated)*    | is_current           | True on insert; False on expiry           |
| *(generated)*    | record_hash          | sha2(concat of tracked cols)              |

**SCD2 Merge Logic**:
1. Compute `record_hash` on incoming rows
2. EXPIRE: match on `customer_id + is_current=True + record_hash != new_hash` → set `is_current=False`, `effective_end_date=batch_date`
3. INSERT: new rows AND changed rows (left_anti on record_hash) → full new row

---

## dim_account  (SCD Type 2)

**Natural Key**: `account_id`
**SCD2 Tracked Columns**: `balance`, `status`, `close_date`

| Bronze Column | Silver Column        | Cast / Rule                  |
|---------------|----------------------|------------------------------|
| account_id    | account_id           | string (PK)                  |
| customer_id   | customer_id          | string (FK → dim_customer)   |
| account_type  | account_type         | upper(trim())                |
| balance       | balance              | cast(DecimalType(18,2))      |
| status        | status               | upper(trim())                |
| open_date     | open_date            | cast(DateType)               |
| close_date    | close_date           | cast(DateType) nullable      |
| credit_limit  | credit_limit         | cast(DecimalType(18,2))      |
| branch_id     | branch_id            | string (FK → dim_branch)     |
| *(generated)* | surrogate_key        | sha2(account_id + eff_start) |
| *(generated)* | effective_start_date | batch_date                   |
| *(generated)* | effective_end_date   | null                         |
| *(generated)* | is_current           | True                         |
| *(generated)* | record_hash          | sha2 of tracked cols         |

---

## fact_transactions

**Grain**: One row per transaction_id

| Bronze Column    | Silver Column        | Cast / Rule                                           |
|------------------|----------------------|-------------------------------------------------------|
| transaction_id   | transaction_id       | string (PK)                                           |
| account_id       | account_id           | string (FK → dim_account.account_id)                  |
| transaction_type | transaction_type     | upper(trim())                                         |
| amount           | amount               | cast(DecimalType(18,2)) — drop row if null after cast |
| transaction_date | transaction_date     | cast(DateType)                                        |
| channel          | channel              | upper(trim())                                         |
| merchant         | merchant             | trim() nullable                                       |
| description      | description          | trim() nullable                                       |
| reference_id     | reference_id         | trim() nullable                                       |
| *(derived)*      | is_flagged_fraud     | amount > 10000 AND channel = "ONLINE"                 |
| *(derived)*      | account_surrogate_key| dim_account.surrogate_key WHERE is_current=True       |

---

## fact_loan_payments

| Bronze Column    | Silver Column      | Cast / Rule            |
|------------------|--------------------|------------------------|
| loan_id          | loan_id            | string (PK)            |
| customer_id      | customer_id        | string (FK)            |
| loan_type        | loan_type          | upper(trim())          |
| principal_amount | principal_amount   | cast(DecimalType(18,2))|
| interest_rate    | interest_rate      | cast(DecimalType(5,2)) |
| term_months      | term_months        | cast(IntegerType)      |
| start_date       | start_date         | cast(DateType)         |
| end_date         | end_date           | cast(DateType) nullable|
| status           | status             | upper(trim())          |

---

## dim_card / dim_branch

Straight cast + trim; no SCD2 (treated as Type 1 / snapshot).

---

## dim_date  (generated once)

Date spine 2020-01-01 → 2030-12-31.

| Column       | Derivation                                |
|--------------|-------------------------------------------|
| date_key     | int YYYYMMDD                              |
| full_date    | DateType                                  |
| year         | year(full_date)                           |
| quarter      | quarter(full_date)                        |
| month        | month(full_date)                          |
| month_name   | date_format(full_date, "MMMM")            |
| week         | weekofyear(full_date)                     |
| day_of_week  | dayofweek(full_date)                      |
| day_name     | date_format(full_date, "EEEE")            |
| is_weekend   | dayofweek IN (1,7)                        |
| is_month_end | last_day(full_date) == full_date          |

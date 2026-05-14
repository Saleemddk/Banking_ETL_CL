# Banking ETL Testing — Complete Testing Guide

> **Environment**: PySpark 3.5.0 + Delta Lake 3.1.0 running locally
> **Architecture**: Bronze / Silver / Gold Medallion (Databricks-compatible)
> **Test Count**: ~90 pytest tests across 14 files

---

## Quick Start (3 Commands)

```bash
# 1  Install dependencies  (Java 11+ required for PySpark)
pip install -r requirements.txt

# 2  Run all pipelines to populate Delta tables
python pipelines/main.py --batch-date 2024-01-01
python pipelines/main.py --batch-date 2024-01-02

# 3  Run all tests with HTML report
pytest tests/ -v --html=reports/test_report.html --self-contained-html
```

---

## Layer-by-Layer Workflow  (mirrors real ETL QA practice)

```bash
# ── Bronze layer ────────────────────────────────────────────────────────────
python pipelines/main.py --batch-date 2024-01-01 --layers bronze
pytest tests/ -m "bronze and initial_load" -v

# ── Silver layer ────────────────────────────────────────────────────────────
python pipelines/main.py --batch-date 2024-01-01 --layers silver
pytest tests/ -m "silver and initial_load" -v

# ── Gold layer ──────────────────────────────────────────────────────────────
python pipelines/main.py --batch-date 2024-01-01 --layers gold
pytest tests/ -m "gold and initial_load" -v

# ── Incremental load (batch 2) ──────────────────────────────────────────────
python pipelines/main.py --batch-date 2024-01-02
pytest tests/ -m "incremental" -v
```

---

## Test Markers Reference

| Marker          | Meaning                                                  |
|-----------------|----------------------------------------------------------|
| `bronze`        | Tests targeting the Bronze (raw) layer                   |
| `silver`        | Tests targeting the Silver (cleansed/SCD2) layer         |
| `gold`          | Tests targeting the Gold (aggregated) layer              |
| `traditional`   | Classic ETL checks: counts, nulls, dupes, RI, types      |
| `data_quality`  | GE-style: completeness %, domain, timeliness, E2E recon  |
| `scd`           | SCD Type 2 specific scenarios                            |
| `reconciliation`| Cross-layer amount / count reconciliation                |
| `initial_load`  | Tests valid after 2024-01-01 pipeline run                |
| `incremental`   | Tests valid after 2024-01-02 pipeline run (requires both)|
| `fraud`         | Fraud-detection flag tests                               |
| `reversal`      | REVERSAL transaction-type tests                          |

### Useful filter combinations

```bash
pytest -m "traditional and bronze"            # Bronze traditional tests only
pytest -m "scd and incremental"               # SCD2 incremental tests
pytest -m "data_quality and reconciliation"   # E2E reconciliation
pytest -m "fraud or reversal"                 # Fraud & reversal scenarios
pytest -m "silver and not incremental"        # Silver initial-load only
```

---

## Test File Inventory

### Traditional ETL Tests (`tests/traditional/`)

| File                          | What it tests                                      | # Tests |
|-------------------------------|----------------------------------------------------|---------|
| `test_row_counts.py`          | Source ≈ Bronze ≥ Silver; Silver = Gold            | 8       |
| `test_null_checks.py`         | Mandatory fields never null; bad fixture detected  | 8       |
| `test_duplicate_checks.py`    | No duplicate PKs in Silver/Gold                    | 6       |
| `test_referential_integrity.py` | FK: fact_transactions → dim_account valid        | 4       |
| `test_scd_type2.py`           | 8 SCD2 scenarios across initial + incremental loads| 8       |
| `test_column_completeness.py` | All expected columns present per layer             | 9       |
| `test_data_type_checks.py`    | Silver columns cast to correct Spark types         | 11      |
| `test_transformation_logic.py`| Fraud flag, email lowercase, balance derivation    | 9       |
| `test_boundary_checks.py`     | Amount >0, age 18–120, rate 0–30%, valid dates     | 8       |

### Data Quality Tests (`tests/data_quality/`)

| File                          | What it tests                                      | # Tests |
|-------------------------------|----------------------------------------------------|---------|
| `test_data_completeness.py`   | % completeness thresholds per column (GE-style)    | 10      |
| `test_data_accuracy.py`       | Enum, regex, state-code domain checks              | 10      |
| `test_data_consistency.py`    | Cross-layer count & amount consistency             | 7       |
| `test_data_timeliness.py`     | Freshness SLA, batch_id presence                   | 7       |
| `test_reconciliation.py`      | E2E: raw source totals == Gold aggregates          | 7       |

---

## SCD Type 2 Test Scenarios (`test_scd_type2.py`)

| # | Scenario                            | Batch  | Assertion                                      |
|---|-------------------------------------|--------|------------------------------------------------|
| 1 | No duplicate current records        | Jan-01 | One `is_current=True` per natural key          |
| 2 | History count after incremental     | Jan-02 | ≥2 history rows (C002, C003 changed)           |
| 3 | Effective-date ordering             | Jan-02 | start_date < end_date for expired rows         |
| 4 | No date-range overlap               | Jan-02 | No two rows for same NK with overlapping dates |
| 5 | New customer inserted               | Jan-02 | C021 exists and is_current=True                |
| 6 | Unchanged customer not duplicated   | Jan-02 | Still exactly 1 current row for C001           |
| 7 | Null end_date for current record    | Jan-02 | All is_current=True rows have end_date IS NULL |
| 8 | record_hash uniqueness per version  | Jan-02 | No two rows for same NK share the same hash    |

---

## Fraud Detection Rules

| Rule                                              | Column Set          |
|---------------------------------------------------|---------------------|
| `amount > 10000 AND channel = 'ONLINE'`           | `is_flagged_fraud`  |
| Round-number transfers (`amount % 1000 = 0`)      | `fraud_indicators`  |
| Midnight transactions (hour 0–4)                  | `fraud_indicators`  |
| >3 flagged txns per customer in 30 days           | `fraud_indicators`  |

**Seed data contains**: T018 ($15,000 ONLINE Jan-01) and T019/T037 ($12,500 ONLINE) are flagged.

---

## Source Data Overview

| Entity       | Jan-01 Rows | Jan-02 Rows | Changes in Jan-02                  |
|--------------|-------------|-------------|-------------------------------------|
| Customers    | 20          | 21          | C002 email; C003 phone+addr; C021 new |
| Accounts     | 20          | 21          | A010 CLOSED; A021 new for C021      |
| Transactions | 30          | 22          | New reversals, structuring, midnight txns |
| Loans        | 8           | —           | Static snapshot                     |
| Cards        | 10          | —           | Static snapshot (CD010 SUSPENDED)   |
| Branches     | 5           | —           | Static snapshot                     |

---

## Delta Table Paths

All tables live under `delta_tables/` relative to the repo root.

| Logical Name                  | Delta Path                                  |
|-------------------------------|---------------------------------------------|
| `customers_raw`               | `delta_tables/bronze/customers_raw`         |
| `accounts_raw`                | `delta_tables/bronze/accounts_raw`          |
| `transactions_raw`            | `delta_tables/bronze/transactions_raw`      |
| `loans_raw`                   | `delta_tables/bronze/loans_raw`             |
| `cards_raw`                   | `delta_tables/bronze/cards_raw`             |
| `branches_raw`                | `delta_tables/bronze/branches_raw`          |
| `dim_customer`                | `delta_tables/silver/dim_customer`          |
| `dim_account`                 | `delta_tables/silver/dim_account`           |
| `fact_transactions`           | `delta_tables/silver/fact_transactions`     |
| `fact_loan_payments`          | `delta_tables/silver/fact_loan_payments`    |
| `dim_card`                    | `delta_tables/silver/dim_card`              |
| `dim_branch`                  | `delta_tables/silver/dim_branch`            |
| `daily_transaction_summary`   | `delta_tables/gold/daily_transaction_summary` |
| `customer_account_balance`    | `delta_tables/gold/customer_account_balance`  |
| `monthly_loan_performance`    | `delta_tables/gold/monthly_loan_performance`  |
| `fraud_indicators`            | `delta_tables/gold/fraud_indicators`          |

---

## Databricks Migration Checklist

| Local                           | Databricks Equivalent                              |
|---------------------------------|----------------------------------------------------|
| `delta_tables/bronze/`          | Unity Catalog `bronze.customers_raw`               |
| `s3_data/raw/`                  | `s3a://bank-datalake/raw/` (mount `/mnt/raw/`)     |
| `.master("local[*]")`           | `.getOrCreate()` (cluster provides master)         |
| `pipelines/main.py`             | Databricks Workflow with Task Dependencies         |
| `ENV="local"` in settings.py    | Job parameter `ENV=databricks`                     |
| `pytest tests/ -v`              | Databricks Test Runner / dbx CI integration        |

PySpark transformation code is **100% identical** between local and Databricks — only path resolution changes via `config/settings.py`.

---

## Troubleshooting

| Error                                     | Likely Cause                       | Fix                                          |
|-------------------------------------------|------------------------------------|----------------------------------------------|
| `JAVA_HOME not set`                       | Java not installed                 | Install Java 11+; set `JAVA_HOME`            |
| `delta-spark` ImportError                 | Package mismatch                   | `pip install -r requirements.txt` fresh venv  |
| `AnalysisException: Path does not exist`  | Pipeline not run yet               | Run `main.py` before `pytest`                |
| SCD2 test fails — 0 history rows          | Only ran Jan-01 batch              | Run `main.py --batch-date 2024-01-02` first  |
| `test_reconciliation` count mismatch      | Seed data changed                  | Update `RAW_TXN_COUNTS` dict in test file    |
| Tests hang (no output)                    | SparkSession starting up           | Normal — first run takes 30–60 s             |

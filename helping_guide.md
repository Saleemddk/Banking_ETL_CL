# Banking ETL Testing Repo — Helping Guide
# What Is Done & What You Still Need To Run

---

## CURRENT STATUS SUMMARY

| Item                        | Status        |
|-----------------------------|---------------|
| All code files written      | DONE          |
| All source data files       | DONE          |
| PySpark installed           | DONE          |
| delta-spark package         | NOT DONE      |
| pytest package              | NOT DONE      |
| Delta tables (Bronze/Silver/Gold) | NOT DONE |
| Test HTML report            | NOT DONE      |

---

## WHAT IS ALREADY DONE (No action needed)

### 1. All Source Data Files — Ready
Location: `banking_etl_testing/s3_data/raw/`

| File                                          | Rows | Notes                              |
|-----------------------------------------------|------|------------------------------------|
| s3_data/raw/customers/2024-01-01/customers.csv | 20  | C001 to C020, clean data           |
| s3_data/raw/customers/2024-01-02/customers.csv | 21  | C002 email changed, C003 phone+addr changed, C021 new |
| s3_data/raw/accounts/2024-01-01/accounts.csv  | 20   | A001 to A020, all ACTIVE           |
| s3_data/raw/accounts/2024-01-02/accounts.csv  | 21   | A010 CLOSED, A021 new for C021     |
| s3_data/raw/transactions/2024-01-01/transactions.json | 30 | Includes fraud txns (T018 $15k ONLINE) |
| s3_data/raw/transactions/2024-01-02/transactions.json | 22 | Reversals, structuring, midnight txns |
| s3_data/raw/loans/2024-01-01/loans.csv        | 8    | L001-L008: MORTGAGE, AUTO, PERSONAL, STUDENT |
| s3_data/raw/cards/2024-01-01/cards.csv        | 10   | CD001-CD010 (CD010 SUSPENDED)      |
| s3_data/raw/branches/2024-01-01/branches.csv  | 5    | BR001-BR005                        |
| s3_data/bad_data/customers_nulls.csv          | 5    | Null customer_id, bad email        |
| s3_data/bad_data/customers_duplicates.csv     | 5    | Duplicate customer_id rows         |
| s3_data/bad_data/accounts_negatives.csv       | 3    | Negative balances                  |
| s3_data/bad_data/transactions_bad_types.csv   | 3    | amount="one thousand", bad dates   |

---

### 2. All Pipeline Code — Ready
Location: `banking_etl_testing/pipelines/`

| File                              | What It Does                                              |
|-----------------------------------|-----------------------------------------------------------|
| pipeline_01_source_to_bronze.py   | Reads raw CSV/JSON, adds 3 audit columns, writes to Bronze Delta |
| pipeline_02_bronze_to_silver.py   | Casts types, cleanses, SCD2 merge for dims, FK lookup for facts |
| pipeline_03_silver_to_gold.py     | Aggregations: daily summary, customer balances, fraud indicators |
| main.py                           | Orchestrator — run with --batch-date and --layers args     |

---

### 3. All Configuration — Ready
Location: `banking_etl_testing/config/`

| File             | Purpose                                              |
|------------------|------------------------------------------------------|
| settings.py      | BASE_DELTA_PATH, S3_BASE_PATH, ENV switch (local/databricks) |
| spark_config.py  | build_spark_session() with Delta Lake extensions     |
| table_catalog.py | TABLES dict — maps logical name to Delta path        |

---

### 4. All Utility Files — Ready
Location: `banking_etl_testing/utils/`

| File             | Functions Inside                                         |
|------------------|----------------------------------------------------------|
| spark_utils.py   | get_spark_session(), read_delta(), write_delta()         |
| etl_helpers.py   | add_audit_columns(), generate_batch_id()                 |
| test_helpers.py  | 14 reusable assertion functions (see list below)         |

**test_helpers.py functions:**
- `count_check()` — compare source vs target row counts
- `null_check()` — count nulls per column
- `assert_no_nulls()` — assert mandatory fields have zero nulls
- `dup_check()` — count duplicate primary keys
- `referential_check()` — check FK orphan rows
- `scd2_current_check()` — one current record per natural key
- `scd2_history_check()` — history rows exist after incremental
- `scd2_no_overlap_check()` — no date range overlaps
- `scd2_end_date_null_for_current()` — current rows have null end date
- `completeness_pct()` — % non-null for a column
- `range_check()` — count values outside min/max bounds
- `domain_check()` — count values not in allowed set
- `regex_check()` — count values not matching a pattern
- `sum_reconcile()` — compare sum of two columns across two DataFrames

---

### 5. All 134 Tests Across 14 Files — Ready
Location: `banking_etl_testing/tests/`

#### Traditional ETL Tests (9 files, 91 tests)

| File                            | Tests | Markers                          | What It Checks                               |
|---------------------------------|-------|----------------------------------|----------------------------------------------|
| test_row_counts.py              | 9     | traditional, bronze/silver/gold  | Source == Bronze >= Silver; Silver == Gold   |
| test_null_checks.py             | 9     | traditional, bronze/silver/gold  | Mandatory fields never null                  |
| test_duplicate_checks.py        | 13    | traditional, silver/gold         | No duplicate PKs                             |
| test_referential_integrity.py   | 9     | traditional, silver              | FK: fact_transactions -> dim_account valid   |
| test_scd_type2.py               | 13    | traditional, scd, silver         | 8 SCD2 scenarios across initial+incremental  |
| test_column_completeness.py     | 4     | traditional, bronze/silver/gold  | All expected columns present per layer       |
| test_data_type_checks.py        | 15    | traditional, silver/gold         | Columns cast to correct Spark types          |
| test_transformation_logic.py    | 10    | traditional, silver/gold         | Fraud flag, email lowercase, balance math    |
| test_boundary_checks.py         | 9     | traditional, silver/gold         | Amount >0, age 18-120, rates 0-30%, dates   |

#### Data Quality Tests (5 files, 43 tests)

| File                        | Tests | Markers                         | What It Checks                              |
|-----------------------------|-------|---------------------------------|---------------------------------------------|
| test_data_completeness.py   | 12    | data_quality, silver/gold       | % completeness thresholds per column        |
| test_data_accuracy.py       | 11    | data_quality, silver            | Enum domains, email regex, US state codes   |
| test_data_consistency.py    | 7     | data_quality, reconciliation    | Cross-layer count and amount consistency    |
| test_data_timeliness.py     | 7     | data_quality, initial/incremental | Freshness SLA, batch_id presence          |
| test_reconciliation.py      | 6     | data_quality, reconciliation    | E2E: raw source totals == Gold aggregates   |

---

### 6. All Mapping Documents — Ready
Location: `banking_etl_testing/mappings/`

| File                      | Covers                                             |
|---------------------------|----------------------------------------------------|
| stm_source_to_bronze.md   | Every column: source -> bronze, type, transformation |
| stm_bronze_to_silver.md   | Cast rules, SCD2 tracked columns, merge logic      |
| stm_silver_to_gold.md     | Aggregation logic, grouping keys, KPI derivations  |

---

### 7. Schema Definitions — Ready
Location: `banking_etl_testing/schemas/`

- `bronze_schemas.py` — All StringType StructTypes + 3 audit columns
- `silver_schemas.py` — Typed schemas + SCD2 columns (surrogate_key, effective dates, is_current, record_hash)
- `gold_schemas.py` — Aggregated schemas

---

### 8. Test Fixtures — Ready
Location: `banking_etl_testing/fixtures/`

- `good_data/` — Happy-path Python dicts for customers, transactions, accounts
- `bad_data/` — Known-bad fixtures for negative tests (nulls, dupes, orphan FKs, negatives)

---

### 9. Docs — Ready

| File              | Purpose                                                  |
|-------------------|----------------------------------------------------------|
| README.md         | Project overview                                         |
| TESTING_GUIDE.md  | Full testing guide — markers, commands, SCD2 scenarios   |
| helping_guide.md  | This file — what is done, what to run                    |
| pytest.ini        | Marker definitions registered                            |
| requirements.txt  | All Python dependencies                                  |
| .gitignore        | Excludes delta_tables/, __pycache__, .env etc.           |

---

## WHAT YOU STILL NEED TO DO (3 steps only)

### Step 1 — Install Missing Packages

Open terminal, go to the repo folder, run:

```
cd D:\Automation\Practice\Python_Practice\banking_etl_testing
pip install -r requirements.txt
```

This installs:
- delta-spark==3.1.0
- pytest
- pytest-html
- faker

Time: 2-3 minutes

---

### Step 2 — Run Pipelines to Populate Delta Tables

Run these TWO commands (both are required — one per batch date):

```
python pipelines/main.py --batch-date 2024-01-01
python pipelines/main.py --batch-date 2024-01-02
```

**What this does:**
- Batch 2024-01-01: reads all raw files, creates Bronze + Silver + Gold Delta tables
- Batch 2024-01-02: reads incremental files, appends Bronze, runs SCD2 merge on Silver, refreshes Gold

**Time:** 3-5 minutes per batch (PySpark startup takes ~30-60 seconds)

**Note:** You must run BOTH batches before running tests. If you only run batch 1, the incremental tests will fail.

---

### Step 3 — Run the Tests

```
pytest tests/ -v --html=reports/test_report.html --self-contained-html
```

This runs all 134 tests and generates an HTML report at:
`banking_etl_testing/reports/test_report.html`

Open that file in your browser to see full results with pass/fail per test.

---

## USEFUL TEST COMMANDS (After Step 3 works)

### Run by layer

```
pytest tests/ -m "bronze and initial_load" -v
pytest tests/ -m "silver and initial_load" -v
pytest tests/ -m "gold and initial_load" -v
pytest tests/ -m "incremental" -v
```

### Run by category

```
pytest tests/traditional/ -v
pytest tests/data_quality/ -v
```

### Run specific test files

```
pytest tests/traditional/test_scd_type2.py -v
pytest tests/traditional/test_transformation_logic.py -v
pytest tests/data_quality/test_reconciliation.py -v
```

### Run fraud and reversal tests only

```
pytest -m "fraud or reversal" -v
```

### Run SCD2 tests only

```
pytest -m "scd" -v
```

---

## MARKER REFERENCE

| Marker          | What it selects                                      |
|-----------------|------------------------------------------------------|
| bronze          | Tests that check the Bronze (raw) layer              |
| silver          | Tests that check the Silver (cleansed/SCD2) layer    |
| gold            | Tests that check the Gold (aggregated) layer         |
| traditional     | Classic ETL: counts, nulls, dupes, RI, types         |
| data_quality    | GE-style: completeness %, domains, timeliness, recon |
| scd             | SCD Type 2 scenarios only                            |
| reconciliation  | Cross-layer amount and count reconciliation          |
| initial_load    | Tests valid after 2024-01-01 pipeline run            |
| incremental     | Tests valid after BOTH batch dates are run           |
| fraud           | Fraud detection flag tests                           |
| reversal        | REVERSAL transaction type tests                      |

---

## IF SOMETHING GOES WRONG

| Error Message                              | Cause                          | Fix                                          |
|--------------------------------------------|--------------------------------|----------------------------------------------|
| JAVA_HOME not set                          | Java not installed             | Install Java 11+, set JAVA_HOME env variable |
| ImportError: No module named delta         | pip install not done           | Run Step 1 again                             |
| AnalysisException: Path does not exist     | Pipelines not run yet          | Run Step 2 first                             |
| SCD2 tests fail with 0 history rows        | Only ran batch 2024-01-01      | Run batch 2024-01-02 pipeline too            |
| Tests hang with no output for 60 seconds   | PySpark starting up — normal   | Wait, it will start                          |
| test_reconciliation count mismatch         | Source data changed            | Update RAW_TXN_COUNTS in test_reconciliation.py |

---

## JAVA REQUIREMENT

PySpark needs Java 11 or later installed on your machine.

Check if Java is installed:
```
java -version
```

If not installed, download from: https://adoptium.net (free, open source)
After installing, make sure JAVA_HOME environment variable is set.

---

## DATABRICKS NOTES (When you move this to Databricks later)

| Local                        | Databricks Equivalent                         |
|------------------------------|-----------------------------------------------|
| delta_tables/bronze/         | Unity Catalog bronze.customers_raw            |
| s3_data/raw/                 | s3a://bank-datalake/raw/ (mount /mnt/raw/)    |
| .master("local[*]")          | .getOrCreate() — cluster provides master      |
| pipelines/main.py            | Databricks Workflow with Task Dependencies    |
| ENV="local" in settings.py   | Job parameter ENV=databricks                  |

All PySpark transformation code is 100% identical between local and Databricks.
Only the path settings change via config/settings.py.

---

## TOTAL COUNTS

| Category         | Count  |
|------------------|--------|
| Source data files | 13    |
| Pipeline files    | 4     |
| Test files        | 14    |
| Total test functions | 134 |
| Mapping documents | 3     |
| Schema files      | 3     |
| Utility files     | 3     |
| Config files      | 3     |
| Fixture files     | 6     |
| Doc files         | 4     |
| **Total files**   | **57** |

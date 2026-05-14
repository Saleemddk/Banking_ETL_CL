import os
from pathlib import Path

ENV = os.getenv("ENV", "local")

_repo_root = Path(__file__).parent.parent

if ENV == "local":
    BASE_DELTA_PATH = str(_repo_root / "delta_tables")
    S3_BASE_PATH    = str(_repo_root / "s3_data" / "raw")
else:
    BASE_DELTA_PATH = "/mnt/delta"
    S3_BASE_PATH    = "s3a://bank-datalake/raw"

BRONZE_PATH = f"{BASE_DELTA_PATH}/bronze"
SILVER_PATH = f"{BASE_DELTA_PATH}/silver"
GOLD_PATH   = f"{BASE_DELTA_PATH}/gold"

FRAUD_AMOUNT_THRESHOLD = 10_000.0
SCD2_END_DATE_SENTINEL = "9999-12-31"
DIM_DATE_START = "2020-01-01"
DIM_DATE_END   = "2030-12-31"

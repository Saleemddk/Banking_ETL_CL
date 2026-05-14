import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipelines.pipeline_01_source_to_bronze import SourceToBronzePipeline
from pipelines.pipeline_02_bronze_to_silver import BronzeToSilverPipeline
from pipelines.pipeline_03_silver_to_gold   import SilverToGoldPipeline
from utils.spark_utils import get_spark_session


def main():
    parser = argparse.ArgumentParser(description="Banking ETL Orchestrator")
    parser.add_argument("--batch-date", required=True, help="Batch date YYYY-MM-DD")
    parser.add_argument("--layers", nargs="+", default=["bronze", "silver", "gold"],
                        choices=["bronze", "silver", "gold"],
                        help="Layers to run (default: all)")
    args = parser.parse_args()

    spark = get_spark_session()
    print(f"\n=== ETL Run | batch-date={args.batch_date} | layers={args.layers} ===\n")

    if "bronze" in args.layers:
        print("--- Pipeline 01: Source → Bronze ---")
        p1 = SourceToBronzePipeline(spark, args.batch_date)
        counts = p1.run()
        for entity, cnt in counts.items():
            print(f"  [{entity}] {cnt} rows ingested")

    if "silver" in args.layers:
        print("\n--- Pipeline 02: Bronze → Silver ---")
        p2 = BronzeToSilverPipeline(spark, args.batch_date)
        p2.run()
        print("  Silver layer complete.")

    if "gold" in args.layers:
        print("\n--- Pipeline 03: Silver → Gold ---")
        p3 = SilverToGoldPipeline(spark, args.batch_date)
        p3.run()
        print("  Gold layer complete.")

    print("\n=== ETL Run complete ===\n")


if __name__ == "__main__":
    main()

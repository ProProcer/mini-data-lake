"""DLQ inspection and replay utility for ocean.quarantine.dlq_events."""

from __future__ import annotations

import argparse
import sys

sys.path.insert(0, "/opt/spark/work-dir")

import pyspark.sql.functions as F

from pipelines.spark.common import build_spark_session


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect and optionally replay DLQ records")
    parser.add_argument("--dataset", default=None, help="Filter by source_dataset")
    parser.add_argument("--mark-replayed", action="store_true", help="Mark inspected rows as replayed=true")
    args = parser.parse_args()

    spark = build_spark_session("mini-data-ocean-replay-dlq")
    spark.sparkContext.setLogLevel("WARN")

    dlq_df = spark.table("ocean.quarantine.dlq_events").filter(F.col("replayed") == F.lit(False))
    if args.dataset:
        dlq_df = dlq_df.filter(F.col("source_dataset") == args.dataset)

    summary = dlq_df.groupBy("source_dataset", "failure_reason").count().orderBy("source_dataset", F.desc("count"))
    print("=== Un-replayed DLQ Summary ===")
    summary.show(50, truncate=False)

    if args.mark_replayed:
        where_clause = "replayed = false"
        if args.dataset:
            where_clause += f" AND source_dataset = '{args.dataset}'"
        spark.sql(f"UPDATE ocean.quarantine.dlq_events SET replayed = true WHERE {where_clause}")
        print(f"Marked matching DLQ rows as replayed=true ({where_clause}).")

    spark.stop()


if __name__ == "__main__":
    main()

"""Create fragmented Iceberg benchmark table to measure small-file compaction & pruning."""

from __future__ import annotations

import sys

sys.path.insert(0, "/opt/spark/work-dir")

import pyspark.sql.functions as F

from pipelines.spark.common import build_spark_session


def main() -> None:
    spark = build_spark_session("mini-data-ocean-bench-setup")
    spark.sparkContext.setLogLevel("WARN")

    src = spark.table("ocean.silver.clickstream_events").cache()
    # Simulate 4 streaming micro-batch appends to produce 4x small files per day partition (~368 files)
    src.writeTo("ocean.silver.clickstream_bench").partitionedBy(
        F.days("event_ts")
    ).createOrReplace()
    for suffix in ("_r1", "_r2", "_r3"):
        src.withColumn("event_id", F.concat(F.col("event_id"), F.lit(suffix))).writeTo(
            "ocean.silver.clickstream_bench"
        ).append()
    src.unpersist()

    stats = spark.sql(
        "SELECT count(*) AS files, sum(file_size_in_bytes) AS bytes FROM ocean.silver.clickstream_bench.files"
    ).collect()[0]
    print(f"[BENCH SETUP] ocean.silver.clickstream_bench files={stats['files']} bytes={stats['bytes']}")
    spark.stop()


if __name__ == "__main__":
    main()

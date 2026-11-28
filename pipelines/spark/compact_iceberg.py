"""Run Iceberg rewrite_data_files small-file compaction and report file count metrics."""

from __future__ import annotations

import argparse
import sys

sys.path.insert(0, "/opt/spark/work-dir")

from pipelines.spark.common import build_spark_session


def compact_table(table: str, min_input_files: int = 2) -> None:
    spark = build_spark_session(f"mini-data-ocean-compact-{table}")
    spark.sparkContext.setLogLevel("WARN")

    before_files = spark.sql(f"SELECT count(*) AS cnt, coalesce(sum(file_size_in_bytes), 0) AS bytes FROM {table}.files").collect()[0]
    print(f"[BEFORE] {table}: files={before_files['cnt']}, bytes={before_files['bytes']}")

    res = spark.sql(
        f"CALL ocean.system.rewrite_data_files(table => '{table.removeprefix('ocean.')}', "
        f"options => map('min-input-files', '{min_input_files}'))"
    ).collect()
    print(f"[COMPACTION RESULT] {res}")

    after_files = spark.sql(f"SELECT count(*) AS cnt, coalesce(sum(file_size_in_bytes), 0) AS bytes FROM {table}.files").collect()[0]
    print(f"[AFTER]  {table}: files={after_files['cnt']}, bytes={after_files['bytes']}")
    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default="ocean.silver.clickstream_events")
    parser.add_argument("--min-input-files", type=int, default=2)
    args = parser.parse_args()
    compact_table(args.table, args.min_input_files)


if __name__ == "__main__":
    main()

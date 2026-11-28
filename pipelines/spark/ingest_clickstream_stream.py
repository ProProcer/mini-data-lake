"""PySpark Structured Streaming ingestion for Kafka/Redpanda clickstream events
with DLQ isolation, late-arrival deduplication, PII tokenization, and Iceberg schema evolution.
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid

sys.path.insert(0, "/opt/spark/work-dir")

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession, Window

from pipelines.spark.common import (
    ICEBERG_TO_SPARK_TYPES,
    build_spark_session,
    ensure_namespaces_and_dlq,
    load_contract,
    mask_pii_columns,
    write_dlq_records,
)


def _ensure_evolved_columns(spark: SparkSession, table_name: str, df: DataFrame) -> None:
    """Add any new columns from df to an existing Iceberg table without rewriting files."""
    if not spark.catalog.tableExists(table_name):
        return
    spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('write.spark.accept-any-schema'='true')")
    existing_cols = {f.name for f in spark.table(table_name).schema.fields}
    for field in df.schema.fields:
        if field.name not in existing_cols:
            sql_type = field.dataType.simpleString().upper()
            spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({field.name} {sql_type})")


def _align_df_to_table(spark: SparkSession, table_name: str, df: DataFrame) -> DataFrame:
    if not spark.catalog.tableExists(table_name):
        return df
    table_fields = spark.table(table_name).schema.fields
    aligned = df
    for field in table_fields:
        if field.name not in aligned.columns:
            aligned = aligned.withColumn(field.name, F.lit(None).cast(field.dataType))
    return aligned.select([f.name for f in table_fields])


def process_clickstream_microbatch(
    spark: SparkSession, batch_df: DataFrame, batch_id: int, contract: dict
) -> None:
    lines = [
        r[0]
        for r in batch_df.select(F.col("value").cast("string")).collect()
        if r[0] is not None
    ]
    if not lines:
        return

    run_batch_id = f"stream_{batch_id}_{uuid.uuid4().hex[:8]}"
    bronze_table = contract["target"]["bronze_table"]
    silver_table = contract["target"]["silver_table"]
    pk = contract["primary_key"]
    event_col = contract["event_time_column"]
    pii_cols = contract.get("pii_columns", [])
    allowed_types = contract.get("quality_rules", {}).get(
        "allowed_values", {}
    ).get("event_type", ["page_view", "search", "add_to_cart", "checkout_start"])

    # Parse JSON from parallelized micro-batch payload lines (avoids KafkaDataConsumer PythonRDD stalls)
    parsed_df = spark.read.option("columnNameOfCorruptRecord", "_corrupt_record").json(
        spark.sparkContext.parallelize(lines, 4)
    )

    if "_corrupt_record" not in parsed_df.columns:
        parsed_df = parsed_df.withColumn("_corrupt_record", F.lit(None).cast("string"))

    # Normalize core columns cleanly even if optional columns didn't appear in this micro-batch
    for col_spec in contract["schema"]:
        cname = col_spec["name"]
        ctype = col_spec["type"].lower()
        spark_type = ICEBERG_TO_SPARK_TYPES.get(ctype)
        if cname not in parsed_df.columns:
            parsed_df = parsed_df.withColumn(cname, F.lit(None).cast(spark_type))
        elif ctype in ("timestamp", "timestamptz"):
            parsed_df = parsed_df.withColumn(cname, F.to_timestamp(F.col(cname)))
        elif ctype != "string":
            parsed_df = parsed_df.withColumn(cname, F.col(cname).cast(spark_type))

    # Build raw_payload fallback for semantic validation failures
    non_corrupt_cols = [c for c in parsed_df.columns if c != "_corrupt_record"]
    with_payload = parsed_df.withColumn(
        "raw_payload",
        F.coalesce(F.col("_corrupt_record"), F.to_json(F.struct(*[F.col(c) for c in non_corrupt_cols]))),
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("corrupt_json_syntax"))
        .when(F.col(pk).isNull() | (F.trim(F.col(pk).cast("string")) == ""), F.lit(f"missing_{pk}"))
        .when(
            F.col("ecosystem_user_id").isNull() | (F.trim(F.col("ecosystem_user_id")) == ""),
            F.lit("missing_ecosystem_user_id"),
        )
        .when(F.col(event_col).isNull(), F.lit("invalid_or_missing_event_ts"))
        .when(~F.col("event_type").isin(allowed_types), F.lit("invalid_event_type"))
        .otherwise(F.lit(None).cast("string"))
    )

    flagged = with_payload.withColumn("failure_reason", reason)
    invalid_df = flagged.filter(F.col("failure_reason").isNotNull()).select("raw_payload", "failure_reason")
    dlq_count = write_dlq_records(spark, invalid_df, contract["name"], run_batch_id)

    valid_cols = sorted(non_corrupt_cols)
    valid_df = flagged.filter(F.col("failure_reason").isNull()).select(*valid_cols).cache()
    valid_count = valid_df.count()
    if valid_count == 0:
        valid_df.unpersist()
        print(f"[clickstream microbatch={batch_id}] valid=0 dlq={dlq_count}")
        return

    bronze_batch = (
        valid_df.withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_system", F.lit(contract["domain"]))
        .withColumn("batch_id", F.lit(run_batch_id))
    )
    valid_df.unpersist()

    if spark.catalog.tableExists(bronze_table):
        _ensure_evolved_columns(spark, bronze_table, bronze_batch)
        aligned_bronze = _align_df_to_table(spark, bronze_table, bronze_batch)
        aligned_bronze.writeTo(bronze_table).append()
    else:
        bronze_batch.writeTo(bronze_table).partitionedBy(F.days(event_col)).tableProperty(
            "write.spark.accept-any-schema", "true"
        ).createOrReplace()

    # Deduplicate + Mask PII -> Silver (supports late events & schema evolution via Iceberg MERGE)
    w = Window.partitionBy(pk).orderBy(F.col(event_col).desc(), F.col("ingested_at").desc())
    silver_batch = mask_pii_columns(
        bronze_batch.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn"),
        pii_cols,
    )

    if spark.catalog.tableExists(silver_table):
        _ensure_evolved_columns(spark, silver_table, silver_batch)
        spark.catalog.refreshTable(silver_table)
        aligned_silver = _align_df_to_table(spark, silver_table, silver_batch)
        existing_keys = spark.table(silver_table).select(pk)
        new_rows = aligned_silver.join(existing_keys, on=pk, how="left_anti").select(
            *aligned_silver.columns
        )
        new_rows.writeTo(silver_table).append()
    else:
        silver_batch.writeTo(silver_table).partitionedBy(F.days(event_col)).tableProperty(
            "write.spark.accept-any-schema", "true"
        ).createOrReplace()

    print(
        f"[clickstream microbatch={batch_id}] bronze_rows={bronze_batch.count()} | "
        f"silver_upserted={silver_batch.count()} | dlq_quarantined={dlq_count} | "
        f"cols={len(silver_batch.columns)}"
    )


def run_stream(continuous: bool = False) -> None:
    contract = load_contract("clickstream_events")
    spark = build_spark_session("mini-data-ocean-clickstream-stream")
    spark.sparkContext.setLogLevel("ERROR")
    ensure_namespaces_and_dlq(spark)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", contract["source"].get("bootstrap_servers", "redpanda:9092"))
    topic = contract["source"]["topic"]
    checkpoint_loc = "s3a://checkpoints/clickstream_events_v1/"

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 15000)
        .load()
    )

    writer = (
        kafka_stream.writeStream.foreachBatch(
            lambda df, bid: process_clickstream_microbatch(spark, df, bid, contract)
        )
        .option("checkpointLocation", checkpoint_loc)
    )

    if continuous:
        query = writer.trigger(processingTime="10 seconds").start()
        query.awaitTermination()
    else:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    run_stream(continuous=args.continuous)


if __name__ == "__main__":
    main()

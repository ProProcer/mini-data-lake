"""Batch & CDC PySpark ingestion from MinIO JSONL landing zone to Iceberg Bronze & Silver."""

from __future__ import annotations

import argparse
import sys
import uuid

sys.path.insert(0, "/opt/spark/work-dir")

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window

from pipelines.spark.common import (
    ICEBERG_TO_SPARK_TYPES,
    build_spark_session,
    ensure_namespaces_and_dlq,
    load_contract,
    mask_pii_columns,
    spark_schema_from_contract,
    write_dlq_records,
)


def _split_valid_and_invalid(raw_df: DataFrame, contract: dict) -> tuple[DataFrame, DataFrame]:
    raw_str_schema = spark_schema_from_contract(contract, as_strings=True)
    parsed = raw_df.withColumn(
        "p", F.from_json(F.col("raw_payload"), raw_str_schema, {"mode": "PERMISSIVE"})
    )

    pk = contract["primary_key"]
    event_col = contract["event_time_column"]
    rules = contract.get("quality_rules", {})
    non_neg_cols = rules.get("non_negative_columns", [])
    req_cols = rules.get("required_columns", [pk, "ecosystem_user_id", event_col])
    allowed_map = rules.get("allowed_values", {})

    # Flatten parsed string columns while keeping raw_payload
    flat = parsed.select(
        F.col("raw_payload"),
        F.col("p").isNull().alias("_json_null"),
        *[F.col(f"p.{c['name']}").alias(c["name"]) for c in contract["schema"]],
    )

    # Cast typed columns safely
    typed = flat
    for col_spec in contract["schema"]:
        cname = col_spec["name"]
        ctype = col_spec["type"].lower()
        if ctype in ("timestamp", "timestamptz"):
            typed = typed.withColumn(cname, F.to_timestamp(F.col(cname)))
        elif ctype != "string":
            typed = typed.withColumn(cname, F.col(cname).cast(ICEBERG_TO_SPARK_TYPES[ctype]))

    # Determine failure reason with explicit priority
    all_null_expr = F.lit(True)
    for col_spec in contract["schema"]:
        all_null_expr = all_null_expr & F.col(col_spec["name"]).isNull()

    reason = F.when(F.col("_json_null") | all_null_expr, F.lit("corrupt_json_syntax"))
    for rc in req_cols:
        reason = reason.when(
            F.col(rc).isNull() | (F.trim(F.col(rc).cast("string")) == ""),
            F.lit(f"missing_or_invalid_{rc}"),
        )
    for nnc in non_neg_cols:
        reason = reason.when(F.col(nnc).isNull() | (F.col(nnc) < 0), F.lit(f"negative_value:{nnc}"))
    for ac, allowed_vals in allowed_map.items():
        reason = reason.when(~F.col(ac).isin(allowed_vals), F.lit(f"invalid_enum:{ac}"))

    flagged = typed.withColumn("failure_reason", reason.otherwise(F.lit(None).cast("string")))
    invalid_df = flagged.filter(F.col("failure_reason").isNotNull()).select("raw_payload", "failure_reason")
    valid_cols = [c["name"] for c in contract["schema"]]
    valid_df = flagged.filter(F.col("failure_reason").isNull()).select(*valid_cols)
    return valid_df, invalid_df


def run_batch_ingestion(dataset_name: str, landing_override: str | None = None) -> None:
    contract = load_contract(dataset_name)
    spark = build_spark_session(f"mini-data-ocean-ingest-{dataset_name}")
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_dlq(spark)

    location = landing_override or contract["source"]["location"]
    batch_id = f"batch_{uuid.uuid4().hex[:12]}"
    event_col = contract["event_time_column"]
    dedup_col = contract["dedup_order_column"]
    pk = contract["primary_key"]
    bronze_table = contract["target"]["bronze_table"]
    silver_table = contract["target"]["silver_table"]

    raw_df = (
        spark.read.text(location)
        .withColumnRenamed("value", "raw_payload")
        .filter(F.trim(F.col("raw_payload")) != "")
    )
    valid_df, invalid_df = _split_valid_and_invalid(raw_df, contract)

    dlq_count = write_dlq_records(spark, invalid_df, dataset_name, batch_id)
    bronze_df = (
        valid_df.withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_system", F.lit(contract["domain"]))
        .withColumn("batch_id", F.lit(batch_id))
    )

    if spark.catalog.tableExists(bronze_table):
        bronze_df.writeTo(bronze_table).append()
    else:
        bronze_df.writeTo(bronze_table).partitionedBy(F.days(event_col)).createOrReplace()

    bronze_count = bronze_df.count()

    # Bronze -> Silver: deduplicate across all Bronze history + mask PII
    full_bronze = spark.table(bronze_table)
    w = Window.partitionBy(pk).orderBy(F.col(dedup_col).desc(), F.col("ingested_at").desc())
    deduped = (
        full_bronze.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    silver_df = mask_pii_columns(deduped, contract.get("pii_columns", []))
    silver_df.writeTo(silver_table).partitionedBy(F.days(event_col)).tableProperty(
        "write.spark.accept-any-schema", "true"
    ).createOrReplace()
    silver_count = silver_df.count()

    print(
        f"[{dataset_name}] batch_id={batch_id} | bronze_appended={bronze_count} | "
        f"silver_deduped={silver_count} | dlq_quarantined={dlq_count}"
    )
    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True, choices=["ecommerce_orders", "fintech_loyalty"])
    parser.add_argument("--landing-prefix", default=None)
    args = parser.parse_args()
    run_batch_ingestion(args.dataset, args.landing_prefix)


if __name__ == "__main__":
    main()

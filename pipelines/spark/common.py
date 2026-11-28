"""Shared SparkSession, contract loading, DLQ, and PII masking helpers."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.spark.pii_utils import get_pii_salt

ICEBERG_TO_SPARK_TYPES = {
    "string": StringType(),
    "int": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "float": DoubleType(),
    "boolean": BooleanType(),
    "timestamp": TimestampType(),
    "timestamptz": TimestampType(),
    "date": StringType(),
}


def build_spark_session(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def _fallback_parse_contract_yaml(text: str) -> dict[str, Any]:
    """Minimal fallback parser if PyYAML is absent inside the Spark container."""
    # Extract key fields cleanly via line scan if yaml module missing
    data: dict[str, Any] = {"schema": [], "pii_columns": [], "partition_by": [], "quality_rules": {}}
    lines = text.splitlines()
    section = None
    sub_section = None
    current_col: dict[str, Any] | None = None

    for raw in lines:
        if not raw.strip() or raw.strip().startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        stripped = raw.strip()
        if indent == 0 and ":" in stripped:
            k, v = stripped.split(":", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            sub_section = None
            if v:
                data[k] = True if v == "true" else (False if v == "false" else v)
                section = None
            else:
                section = k
                if k not in data:
                    data[k] = {} if k in ("source", "target", "quality_rules") else []
        elif section in ("source", "target") and indent == 2 and ":" in stripped:
            k, v = stripped.split(":", 1)
            data[section][k.strip()] = v.strip().strip('"').strip("'")
        elif section in ("pii_columns", "partition_by") and stripped.startswith("- "):
            data[section].append(stripped[2:].strip().strip('"').strip("'"))
        elif section == "schema":
            if stripped.startswith("- name:"):
                if current_col:
                    data["schema"].append(current_col)
                current_col = {"name": stripped.split(":", 1)[1].strip(), "nullable": True}
            elif current_col and ":" in stripped:
                k, v = stripped.split(":", 1)
                v = v.strip().strip('"').strip("'")
                current_col[k.strip()] = True if v == "true" else (False if v == "false" else v)
        elif section == "quality_rules":
            if indent == 2 and ":" in stripped:
                k, v = stripped.split(":", 1)
                k = k.strip()
                sub_section = k
                if k == "allowed_values":
                    data["quality_rules"]["allowed_values"] = {}
                else:
                    data["quality_rules"].setdefault(k, [])
            elif sub_section in ("non_negative_columns", "required_columns") and stripped.startswith("- "):
                data["quality_rules"][sub_section].append(stripped[2:].strip())
            elif sub_section == "allowed_values":
                if indent == 4 and stripped.endswith(":"):
                    current_allowed = stripped[:-1].strip()
                    data["quality_rules"]["allowed_values"][current_allowed] = []
                elif indent >= 6 and stripped.startswith("- "):
                    data["quality_rules"]["allowed_values"][current_allowed].append(stripped[2:].strip())
    if current_col:
        data["schema"].append(current_col)
    return data


def load_contract(dataset_name: str, config_dir: str | None = None) -> dict[str, Any]:
    base_dir = Path(config_dir or os.getenv("DATASETS_DIR", "/opt/spark/work-dir/config/datasets"))
    if not base_dir.exists():
        base_dir = Path("config/datasets")
    path = base_dir / f"{dataset_name}.yaml"
    text = path.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore

        return yaml.safe_load(text)
    except ImportError:
        return _fallback_parse_contract_yaml(text)


def spark_schema_from_contract(contract: dict[str, Any], as_strings: bool = False) -> StructType:
    fields = []
    for col in contract["schema"]:
        dtype = StringType() if as_strings else ICEBERG_TO_SPARK_TYPES.get(col["type"].lower(), StringType())
        fields.append(StructField(col["name"], dtype, True))
    return StructType(fields)


def ensure_namespaces_and_dlq(spark: SparkSession) -> None:
    for ns in ("bronze", "silver", "gold", "quarantine"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS ocean.{ns}")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS ocean.quarantine.dlq_events (
            dlq_id STRING,
            source_dataset STRING,
            raw_payload STRING,
            failure_reason STRING,
            ingested_at TIMESTAMP,
            batch_id STRING,
            replayed BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (source_dataset)
        """
    )


def mask_pii_columns(df: DataFrame, pii_cols: list[str], salt: str | None = None) -> DataFrame:
    """Replace raw PII columns with deterministic sha2 'tok_<hex>' hashes."""
    active_salt = salt if salt is not None else get_pii_salt()
    masked = df
    for col_name in pii_cols:
        if col_name in masked.columns:
            masked = masked.withColumn(
                f"{col_name}_hash",
                F.concat(
                    F.lit("tok_"),
                    F.sha2(F.concat(F.lit(active_salt), F.coalesce(F.col(col_name).cast("string"), F.lit(""))), 256),
                ),
            ).drop(col_name)
    return masked


def write_dlq_records(
    spark: SparkSession,
    invalid_df: DataFrame,
    dataset_name: str,
    batch_id: str,
    reason_col: str = "failure_reason",
    payload_col: str = "raw_payload",
) -> int:
    count = invalid_df.count()
    if count == 0:
        return 0
    dlq_df = invalid_df.select(
        F.expr("uuid()").alias("dlq_id"),
        F.lit(dataset_name).alias("source_dataset"),
        F.col(payload_col).cast("string").alias("raw_payload"),
        F.col(reason_col).cast("string").alias("failure_reason"),
        F.current_timestamp().alias("ingested_at"),
        F.lit(batch_id).alias("batch_id"),
        F.lit(False).alias("replayed"),
    )
    dlq_df.writeTo("ocean.quarantine.dlq_events").append()
    return count

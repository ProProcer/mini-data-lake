"""Pydantic v2 schema contracts for declarative dataset onboarding."""

from __future__ import annotations

import re
from enum import Enum
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator

ALLOWED_ICEBERG_TYPES = {
    "string",
    "int",
    "long",
    "double",
    "float",
    "boolean",
    "timestamp",
    "timestamptz",
    "date",
}

PARTITION_EXPR_RE = re.compile(
    r"^([a-zA-Z_][a-zA-Z0-9_]*|(days|hours|months|years)\([a-zA-Z_][a-zA-Z0-9_]*\)|bucket\(\d+,\s*[a-zA-Z_][a-zA-Z0-9_]*\))$"
)


class IngestionMode(str, Enum):
    BATCH = "batch"
    STREAM = "stream"
    BATCH_CDC = "batch_cdc"


class ColumnSpec(BaseModel):
    name: str = Field(..., min_length=1, pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$")
    type: str
    nullable: bool = True
    description: str = ""

    @field_validator("type")
    @classmethod
    def check_iceberg_type(cls, value: str) -> str:
        norm = value.strip().lower()
        if norm not in ALLOWED_ICEBERG_TYPES:
            raise ValueError(
                f"Unsupported type '{value}'. Allowed Iceberg types: {sorted(ALLOWED_ICEBERG_TYPES)}"
            )
        return norm


class SourceSpec(BaseModel):
    format: str = Field(..., pattern=r"^(json|parquet|csv|kafka)$")
    location: str | None = None
    topic: str | None = None
    bootstrap_servers: str | None = None

    @model_validator(mode="after")
    def validate_source_fields(self) -> "SourceSpec":
        if self.format == "kafka" and not self.topic:
            raise ValueError("Kafka source requires 'topic'")
        if self.format != "kafka" and not self.location:
            raise ValueError(f"File source '{self.format}' requires 'location'")
        return self


class TargetSpec(BaseModel):
    bronze_table: str = Field(..., pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*\.bronze\.[a-zA-Z_][a-zA-Z0-9_]*$")
    silver_table: str = Field(..., pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*\.silver\.[a-zA-Z_][a-zA-Z0-9_]*$")
    dlq_table: str = Field(..., pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*\.quarantine\.[a-zA-Z_][a-zA-Z0-9_]*$")


class QualityRules(BaseModel):
    non_negative_columns: list[str] = Field(default_factory=list)
    required_columns: list[str] = Field(default_factory=list)
    allowed_values: dict[str, list[Any]] = Field(default_factory=dict)


class DatasetContract(BaseModel):
    name: str = Field(..., min_length=2, pattern=r"^[a-z][a-z0-9_]*$")
    domain: str = Field(..., min_length=2)
    owner: str = Field(..., min_length=3)
    description: str = ""
    ingestion_mode: IngestionMode
    source: SourceSpec
    target: TargetSpec
    primary_key: str
    event_time_column: str
    dedup_order_column: str
    partition_by: list[str] = Field(default_factory=list)
    allow_schema_evolution: bool = True
    pii_columns: list[str] = Field(default_factory=list)
    schedule: str = "0 */6 * * *"
    schema_fields: list[ColumnSpec] = Field(..., alias="schema", min_length=1)
    quality_rules: QualityRules = Field(default_factory=QualityRules)

    model_config = {"populate_by_name": True}

    @field_validator("partition_by")
    @classmethod
    def check_partition_expressions(cls, values: list[str]) -> list[str]:
        for expr in values:
            if not PARTITION_EXPR_RE.match(expr.strip()):
                raise ValueError(f"Invalid partition expression: '{expr}'")
        return values

    @model_validator(mode="after")
    def validate_cross_field_consistency(self) -> "DatasetContract":
        col_names = {c.name for c in self.schema_fields}
        if len(col_names) != len(self.schema_fields):
            raise ValueError("Duplicate column names detected in schema")

        for ref_label, col_name in [
            ("primary_key", self.primary_key),
            ("event_time_column", self.event_time_column),
            ("dedup_order_column", self.dedup_order_column),
        ]:
            if col_name not in col_names:
                raise ValueError(f"{ref_label} '{col_name}' does not exist in schema")

        missing_pii = [c for c in self.pii_columns if c not in col_names]
        if missing_pii:
            raise ValueError(f"pii_columns missing from schema: {missing_pii}")

        if self.ingestion_mode == IngestionMode.STREAM and self.source.format != "kafka":
            raise ValueError("Stream ingestion_mode requires source.format='kafka'")

        for rule_col in self.quality_rules.required_columns + self.quality_rules.non_negative_columns:
            if rule_col not in col_names:
                raise ValueError(f"Quality rule column '{rule_col}' does not exist in schema")

        for allowed_col in self.quality_rules.allowed_values:
            if allowed_col not in col_names:
                raise ValueError(f"Allowed-values rule column '{allowed_col}' does not exist in schema")

        return self


def load_contract_from_yaml(path: str | Path) -> DatasetContract:
    """Parse and validate a dataset YAML contract file."""
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"YAML file '{path}' must define a mapping at root")
    return DatasetContract.model_validate(raw)


def load_all_contracts(directory: str | Path) -> list[DatasetContract]:
    """Load and validate every *.yaml / *.yml contract in a directory."""
    dir_path = Path(directory)
    files = sorted(list(dir_path.glob("*.yaml")) + list(dir_path.glob("*.yml")))
    if not files:
        raise FileNotFoundError(f"No YAML dataset contracts found in '{dir_path}'")
    return [load_contract_from_yaml(f) for f in files]

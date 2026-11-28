"""Governed catalog metadata discovery from Trino + dbt schema.yml descriptions."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from analytics.common import query_trino_df
from services.llm_analyst.guardrail import ALLOWED_GOLD_TABLES, ALLOWED_POSTGRES_TABLES

DBT_SCHEMA_PATH = Path("pipelines/dbt/models/gold/schema.yml")


def load_dbt_descriptions() -> dict[str, dict[str, Any]]:
    if not DBT_SCHEMA_PATH.exists():
        return {}
    raw = yaml.safe_load(DBT_SCHEMA_PATH.read_text(encoding="utf-8"))
    out: dict[str, dict[str, Any]] = {}
    for m in raw.get("models", []):
        out[m["name"]] = {
            "description": m.get("description", ""),
            "columns": {c["name"]: c.get("description", "") for c in m.get("columns", [])},
        }
    return out


def fetch_governed_catalog() -> list[dict[str, Any]]:
    """Return allowlisted Gold and Postgres operational tables with columns and descriptions."""
    dbt_docs = load_dbt_descriptions()
    tables: list[dict[str, Any]] = []

    gold_df = query_trino_df(
        "SELECT table_name, column_name, data_type "
        "FROM iceberg.information_schema.columns "
        "WHERE table_schema = 'gold' "
        "ORDER BY table_name, ordinal_position",
        catalog="iceberg",
        schema="gold",
    )
    for tbl_name, grp in gold_df.groupby("table_name", sort=True):
        if tbl_name not in ALLOWED_GOLD_TABLES:
            continue
        doc = dbt_docs.get(tbl_name, {})
        col_docs = doc.get("columns", {})
        tables.append(
            {
                "table_fqn": f"iceberg.gold.{tbl_name}",
                "table_name": tbl_name,
                "layer": "gold",
                "description": doc.get("description", ""),
                "columns": [
                    {
                        "name": row["column_name"],
                        "type": row["data_type"],
                        "description": col_docs.get(row["column_name"], ""),
                    }
                    for _, row in grp.iterrows()
                ],
            }
        )

    pg_df = query_trino_df(
        "SELECT table_name, column_name, data_type "
        "FROM postgres.information_schema.columns "
        "WHERE table_schema = 'public' "
        "ORDER BY table_name, ordinal_position",
        catalog="postgres",
        schema="public",
    )
    for tbl_name, grp in pg_df.groupby("table_name", sort=True):
        if tbl_name not in ALLOWED_POSTGRES_TABLES:
            continue
        tables.append(
            {
                "table_fqn": f"postgres.public.{tbl_name}",
                "table_name": tbl_name,
                "layer": "operational_postgres",
                "description": "Live operational PostgreSQL dimension table.",
                "columns": [
                    {"name": row["column_name"], "type": row["data_type"], "description": ""}
                    for _, row in grp.iterrows()
                ],
            }
        )

    return tables


def format_catalog_prompt(tables: list[dict[str, Any]]) -> str:
    lines = ["Governed Trino Tables (ONLY query these allowlisted tables):"]
    for t in tables:
        lines.append(f"\n- {t['table_fqn']}: {t['description']}")
        cols = ", ".join(f"{c['name']} ({c['type']})" for c in t["columns"])
        lines.append(f"  Columns: {cols}")
    return "\n".join(lines)

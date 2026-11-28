"""Strict sqlglot AST guardrail and JSONL audit logger for Trino Text-to-SQL queries."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import sqlglot
from sqlglot import exp

DEFAULT_AUDIT_LOG = Path("logs/llm_analyst_audit.jsonl")

ALLOWED_GOLD_TABLES = {
    "customer_360",
    "gold_orders_enriched",
    "cross_service_funnel",
    "causal_panel_did",
    "causal_weekly_trends",
    "ml_features_pit",
}

ALLOWED_POSTGRES_TABLES = {
    "merchants",
    "products",
    "active_campaigns",
}

BLOCKED_SCHEMAS = {
    "bronze",
    "silver",
    "quarantine",
    "information_schema",
    "system",
    "pg_catalog",
    "tpch",
    "tpcds",
}

FORBIDDEN_PII_COLUMNS = {
    "customer_email",
    "user_email",
    "customer_phone",
    "raw_card_number",
    "customer_ip",
    "email",
    "phone",
    "card_number",
    "raw_payload",
}

DISALLOWED_AST_TYPES = tuple(
    t
    for t in (
        getattr(exp, "Insert", None),
        getattr(exp, "Update", None),
        getattr(exp, "Delete", None),
        getattr(exp, "Drop", None),
        getattr(exp, "Create", None),
        getattr(exp, "Alter", None),
        getattr(exp, "Merge", None),
        getattr(exp, "Grant", None),
        getattr(exp, "Command", None),
    )
    if t is not None
)


@dataclass
class GuardrailVerdict:
    allowed: bool
    reason: str
    safe_sql: str | None
    referenced_tables: list[str]
    policy_checks: list[str]


def _extract_cte_names(tree: exp.Expression) -> set[str]:
    ctes = set()
    for cte in tree.find_all(exp.CTE):
        alias = cte.alias_or_name
        if alias:
            ctes.add(alias.lower())
    return ctes


def validate_sql(sql: str, default_limit: int = 100) -> GuardrailVerdict:
    """Parse SQL using Trino dialect and enforce read-only Gold + no-PII policy."""
    checks: list[str] = []
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        return GuardrailVerdict(False, "Empty SQL query.", None, [], ["non_empty_check"])

    try:
        statements = sqlglot.parse(cleaned, read="trino")
    except Exception as exc:
        clean_err = re.sub(r"\x1b\[[0-9;]*m", "", str(exc))
        return GuardrailVerdict(False, f"SQL syntax error: {clean_err}", None, [], ["syntax_parse"])

    if len(statements) != 1 or statements[0] is None:
        return GuardrailVerdict(
            False, "Policy violation: multi-statement queries are prohibited.", None, [], ["single_statement"]
        )
    checks.append("single_statement_ok")

    tree = statements[0]
    if not isinstance(tree, (exp.Select, exp.Union)):
        return GuardrailVerdict(
            False,
            f"Policy violation: only read-only SELECT queries are allowed (got {type(tree).__name__}).",
            None,
            [],
            ["read_only_root"],
        )

    if DISALLOWED_AST_TYPES and any(tree.find(t) is not None for t in DISALLOWED_AST_TYPES):
        return GuardrailVerdict(
            False, "Policy violation: write/DDL operations are forbidden.", None, [], ["no_write_ops"]
        )
    checks.append("read_only_ok")

    for col in tree.find_all(exp.Column):
        cname = col.name.lower()
        if cname in FORBIDDEN_PII_COLUMNS:
            return GuardrailVerdict(
                False,
                f"Policy violation: access to unmasked PII column '{col.name}' is blocked.",
                None,
                [],
                ["pii_column_block"],
            )
    checks.append("no_raw_pii_ok")

    cte_names = _extract_cte_names(tree)
    referenced: list[str] = []

    for tbl in tree.find_all(exp.Table):
        tname = tbl.name.lower()
        schema = (tbl.db or "").lower()
        catalog = (tbl.catalog or "").lower()

        if not catalog and not schema and tname in cte_names:
            continue

        fqn = ".".join(part for part in (catalog, schema, tname) if part)
        referenced.append(fqn)

        if schema in BLOCKED_SCHEMAS or catalog in ("tpch", "tpcds", "system"):
            return GuardrailVerdict(
                False,
                f"Policy violation: restricted schema/table '{fqn}' is blocked. Only governed Gold and non-PII operational tables are permitted.",
                None,
                referenced,
                ["schema_allowlist"],
            )

        if catalog == "postgres" or schema == "public":
            if tname not in ALLOWED_POSTGRES_TABLES or (catalog and catalog != "postgres"):
                return GuardrailVerdict(
                    False,
                    f"Policy violation: operational table '{fqn}' is not in the governed allowlist.",
                    None,
                    referenced,
                    ["table_allowlist"],
                )
        elif (catalog in ("", "iceberg")) and (schema in ("", "gold")):
            if tname not in ALLOWED_GOLD_TABLES:
                return GuardrailVerdict(
                    False,
                    f"Policy violation: table '{fqn}' is not in the governed Gold catalog.",
                    None,
                    referenced,
                    ["table_allowlist"],
                )
        else:
            return GuardrailVerdict(
                False,
                f"Policy violation: unrecognized catalog/schema in '{fqn}'.",
                None,
                referenced,
                ["catalog_allowlist"],
            )

    if not referenced:
        return GuardrailVerdict(
            False,
            "Policy violation: query must reference at least one governed table.",
            None,
            [],
            ["table_presence"],
        )
    checks.append("allowlist_tables_ok")

    if tree.args.get("limit") is None:
        if isinstance(tree, exp.Select):
            tree = tree.limit(default_limit)
        else:
            tree = exp.select("*").from_(tree.subquery("_sub")).limit(default_limit)
        checks.append(f"enforced_limit_{default_limit}")
    else:
        checks.append("explicit_limit_ok")

    safe_sql = tree.sql(dialect="trino")
    return GuardrailVerdict(True, "Query passed all governance policies.", safe_sql, referenced, checks)


def log_audit_event(
    question: str,
    raw_sql: str,
    verdict: GuardrailVerdict,
    model_used: str,
    row_count: int | None = None,
    error: str | None = None,
    audit_path: Path = DEFAULT_AUDIT_LOG,
) -> None:
    audit_path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "question": question,
        "raw_sql": raw_sql,
        "model_used": model_used,
        "verdict": asdict(verdict),
        "row_count": row_count,
        "error": error,
    }
    with audit_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def read_audit_log(limit: int = 50, audit_path: Path = DEFAULT_AUDIT_LOG) -> list[dict]:
    if not audit_path.exists():
        return []
    lines = [ln.strip() for ln in audit_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    return [json.loads(ln) for ln in reversed(lines[-limit:])]

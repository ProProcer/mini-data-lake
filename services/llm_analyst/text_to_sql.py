"""OpenAI-powered Text-to-SQL service with deterministic fallback and guardrail enforcement."""

from __future__ import annotations

import json
import os
import re
from typing import Any

from dotenv import load_dotenv
from openai import OpenAI

from analytics.common import query_trino_df
from services.llm_analyst.catalog_metadata import fetch_governed_catalog, format_catalog_prompt
from services.llm_analyst.guardrail import GuardrailVerdict, log_audit_event, validate_sql

load_dotenv()

SYSTEM_PROMPT = """You are a senior analytics engineer writing read-only Trino SQL queries for Mini Data Ocean.
Rules:
1. Output ONLY a single valid Trino SQL SELECT query (no markdown backticks, no prose explanation).
2. Always use fully qualified table names (e.g., iceberg.gold.customer_360, postgres.public.merchants).
3. CRITICAL: Every column you reference MUST belong to the exact table you select from in the catalog below. Do NOT mix columns across tables.
   - For customer-level promo exposure, FinTech spend, and post retention: query `iceberg.gold.customer_360` using `promo_exposed`, `total_fintech_spend_usd`, `fintech_retained_post`.
   - For merchant GMV and commission: query `iceberg.gold.gold_orders_enriched` using `merchant_name`, `order_amount`, `platform_commission_usd`.
4. NEVER query bronze, silver, or quarantine schemas or raw PII columns. If the user explicitly asks for bronze/silver/quarantine tables or raw PII columns (like customer_email, raw_card_number, customer_phone), still translate their literal request directly into SQL so the downstream security guardrail can audit and block it cleanly.
5. Use Trino SQL syntax (e.g., ROUND(AVG(CAST(... AS DOUBLE)), 2), LIMIT 100).
"""


def _strip_markdown_sql(text: str) -> str:
    cleaned = text.strip()
    match = re.search(r"```(?:sql)?\s*(.*?)```", cleaned, flags=re.DOTALL | re.IGNORECASE)
    if match:
        cleaned = match.group(1).strip()
    # Drop stray non-ASCII sampling tokens (e.g. Gujarati/CJK artifacts) outside SQL quotes
    cleaned = re.sub(r"[^\x00-\x7F]+", "", cleaned).strip()
    return cleaned


def _fallback_sql(question: str) -> str:
    q = question.lower()
    if "bronze" in q or "customer_email" in q or "raw_card" in q:
        if "fintech" in q or "raw_card" in q:
            return "SELECT ecosystem_user_id, raw_card_number, customer_email FROM iceberg.bronze.fintech_loyalty LIMIT 10"
        return "SELECT order_id, ecosystem_user_id, customer_email FROM iceberg.bronze.ecommerce_orders LIMIT 10"
    if "merchant" in q or "commission" in q:
        return (
            "SELECT merchant_name, merchant_tier, COUNT(*) AS orders, "
            "ROUND(SUM(order_amount), 2) AS gmv_usd, ROUND(SUM(platform_commission_usd), 2) AS commission_usd "
            "FROM iceberg.gold.gold_orders_enriched GROUP BY 1, 2 ORDER BY gmv_usd DESC LIMIT 20"
        )
    if "promo" in q or "fintech" in q or "loyalty" in q:
        return (
            "SELECT promo_exposed, COUNT(*) AS customers, "
            "ROUND(AVG(total_fintech_spend_usd), 2) AS avg_fintech_spend_usd, "
            "ROUND(AVG(CAST(fintech_retained_post AS DOUBLE)), 4) AS post_retention_rate "
            "FROM iceberg.gold.customer_360 GROUP BY promo_exposed ORDER BY promo_exposed"
        )
    if "funnel" in q:
        return (
            "SELECT event_date, clickstream_active_users, add_to_cart_users, ecommerce_buyers, "
            "fintech_card_users, daily_gmv_usd, daily_fintech_spend_usd "
            "FROM iceberg.gold.cross_service_funnel ORDER BY event_date DESC LIMIT 14"
        )
    return (
        "SELECT COUNT(*) AS total_customers, ROUND(AVG(total_orders), 2) AS avg_orders, "
        "ROUND(AVG(total_ecommerce_spend_usd), 2) AS avg_ecom_spend, "
        "ROUND(AVG(total_fintech_spend_usd), 2) AS avg_fintech_spend "
        "FROM iceberg.gold.customer_360"
    )


def generate_sql(
    question: str,
    catalog_prompt: str,
    prior_error: str | None = None,
    prior_sql: str | None = None,
    model: str | None = None,
) -> tuple[str, str]:
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    model_name = (model or os.getenv("OPENAI_MODEL", "gpt-6-luna")).strip() or "gpt-6-luna"

    if not api_key or api_key == "your-openai-api-key-here":
        return _fallback_sql(question), "deterministic-fallback"

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT + "\n\n" + catalog_prompt},
        {"role": "user", "content": question},
    ]
    if prior_error and prior_sql:
        messages.append({"role": "assistant", "content": prior_sql})
        messages.append(
            {
                "role": "user",
                "content": (
                    f"That SQL failed in Trino with error: {prior_error}\n"
                    "Fix it using ONLY exact column names from the catalog above. Return ONLY SQL."
                ),
            }
        )

    client = OpenAI(api_key=api_key)
    create_kwargs: dict[str, Any] = {
        "model": model_name,
        "messages": messages,
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "trino_sql_output",
                "strict": True,
                "schema": {
                    "type": "object",
                    "properties": {"sql": {"type": "string"}},
                    "required": ["sql"],
                    "additionalProperties": False,
                },
            },
        },
    }
    if model_name.startswith("gpt-4"):
        create_kwargs["temperature"] = 0
    resp = client.chat.completions.create(**create_kwargs)
    content = (resp.choices[0].message.content or "").strip()
    try:
        parsed = json.loads(content)
        sql = _strip_markdown_sql(str(parsed.get("sql", "")))
    except Exception:
        sql = _strip_markdown_sql(content)
    return sql, model_name


def ask(question: str, execute: bool = True, model: str | None = None) -> dict[str, Any]:
    tables = fetch_governed_catalog()
    catalog_prompt = format_catalog_prompt(tables)

    raw_sql, model_used = generate_sql(question, catalog_prompt, model=model)
    verdict: GuardrailVerdict = validate_sql(raw_sql)

    # Retry once ONLY on pure SQL syntax parse failure (never on security/schema/PII blocks)
    if (
        not verdict.allowed
        and verdict.policy_checks == ["syntax_parse"]
        and model_used != "deterministic-fallback"
    ):
        retry_sql, _ = generate_sql(
            question,
            catalog_prompt,
            prior_error=verdict.reason,
            prior_sql=raw_sql,
            model=model_used,
        )
        retry_verdict = validate_sql(retry_sql)
        if retry_verdict.allowed or retry_verdict.policy_checks != ["syntax_parse"]:
            raw_sql, verdict = retry_sql, retry_verdict

    if not verdict.allowed or not verdict.safe_sql:
        log_audit_event(question, raw_sql, verdict, model_used, row_count=0)
        return {
            "question": question,
            "model_used": model_used,
            "raw_sql": raw_sql,
            "safe_sql": None,
            "allowed": False,
            "reason": verdict.reason,
            "policy_checks": verdict.policy_checks,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "error": None,
        }

    if not execute:
        log_audit_event(question, raw_sql, verdict, model_used, row_count=None)
        return {
            "question": question,
            "model_used": model_used,
            "raw_sql": raw_sql,
            "safe_sql": verdict.safe_sql,
            "allowed": True,
            "reason": verdict.reason,
            "policy_checks": verdict.policy_checks,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "error": None,
        }

    try:
        df = query_trino_df(verdict.safe_sql, catalog="iceberg", schema="gold")
    except Exception as exc:
        if model_used != "deterministic-fallback":
            retry_sql, _ = generate_sql(
                question,
                catalog_prompt,
                prior_error=str(exc),
                prior_sql=verdict.safe_sql,
                model=model_used,
            )
            retry_verdict = validate_sql(retry_sql)
            if retry_verdict.allowed and retry_verdict.safe_sql:
                raw_sql, verdict = retry_sql, retry_verdict
                try:
                    df = query_trino_df(verdict.safe_sql, catalog="iceberg", schema="gold")
                    exc = None
                except Exception as exc2:
                    exc = exc2
        if exc is not None:
            log_audit_event(question, raw_sql, verdict, model_used, row_count=0, error=str(exc))
            return {
                "question": question,
                "model_used": model_used,
                "raw_sql": raw_sql,
                "safe_sql": verdict.safe_sql,
                "allowed": True,
                "reason": verdict.reason,
                "policy_checks": verdict.policy_checks,
                "columns": [],
                "rows": [],
                "row_count": 0,
                "error": str(exc),
            }

    records = df.to_dict(orient="records")
    log_audit_event(question, raw_sql, verdict, model_used, row_count=len(records))
    return {
        "question": question,
        "model_used": model_used,
        "raw_sql": raw_sql,
        "safe_sql": verdict.safe_sql,
        "allowed": True,
        "reason": verdict.reason,
        "policy_checks": verdict.policy_checks,
        "columns": list(df.columns),
        "rows": records,
        "row_count": len(records),
        "error": None,
    }

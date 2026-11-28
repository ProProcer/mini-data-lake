"""Unit tests for the sqlglot AST governance guardrail."""

from __future__ import annotations

from pathlib import Path

from services.llm_analyst.guardrail import log_audit_event, read_audit_log, validate_sql


def test_allows_valid_gold_and_federated_queries():
    v1 = validate_sql(
        "SELECT promo_exposed, AVG(total_fintech_spend_usd) FROM iceberg.gold.customer_360 GROUP BY 1"
    )
    assert v1.allowed
    assert v1.safe_sql is not None
    assert "LIMIT 100" in v1.safe_sql.upper()

    v2 = validate_sql(
        "SELECT g.order_id, m.merchant_name FROM iceberg.gold.gold_orders_enriched g "
        "JOIN postgres.public.merchants m ON g.merchant_id = m.merchant_id LIMIT 10"
    )
    assert v2.allowed


def test_blocks_bronze_silver_quarantine_and_raw_pii():
    for bad_sql in [
        "SELECT customer_email, order_amount FROM iceberg.bronze.ecommerce_orders",
        "SELECT * FROM iceberg.silver.clickstream_events LIMIT 5",
        "SELECT raw_payload FROM iceberg.quarantine.dlq_events LIMIT 5",
        "SELECT ecosystem_user_id, raw_card_number FROM iceberg.gold.customer_360",
    ]:
        v = validate_sql(bad_sql)
        assert not v.allowed, f"Should have blocked: {bad_sql}"


def test_blocks_writes_and_multi_statements(tmp_path: Path):
    for bad_sql in [
        "DROP TABLE iceberg.gold.customer_360",
        "DELETE FROM iceberg.gold.customer_360 WHERE promo_exposed = 0",
        "SELECT 1 FROM iceberg.gold.customer_360; DROP TABLE iceberg.gold.customer_360",
    ]:
        v = validate_sql(bad_sql)
        assert not v.allowed

    audit_file = tmp_path / "audit.jsonl"
    v_ok = validate_sql("SELECT COUNT(*) FROM iceberg.gold.customer_360")
    log_audit_event("count customers", "SELECT COUNT(*) FROM iceberg.gold.customer_360", v_ok, "test", 1, audit_path=audit_file)
    entries = read_audit_log(audit_path=audit_file)
    assert len(entries) == 1
    assert entries[0]["verdict"]["allowed"] is True


def test_strips_ansi_codes_from_syntax_errors():
    v = validate_sql("SELECT * FROM iceberg.gold.customer_360 GROUP BY 1 ORDER BY 1 invalid_token_here")
    assert not v.allowed
    assert v.policy_checks == ["syntax_parse"]
    assert "\x1b[" not in v.reason

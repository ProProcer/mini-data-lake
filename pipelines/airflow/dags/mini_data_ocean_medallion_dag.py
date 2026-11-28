"""Master Medallion Orchestration & Quality Gate DAG for Mini Data Ocean."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import requests
import yaml
from airflow import DAG
from airflow.operators.python import PythonOperator

TRINO_URL = "http://trino:8080/v1/statement"
CHECKS_FILE = Path("/opt/airflow/pipelines/quality/checks/silver_and_gold.yml")


def _trino_query_scalar(sql: str):
    resp = requests.post(
        TRINO_URL,
        data=sql.encode("utf-8"),
        headers={"X-Trino-User": "analyst"},
        timeout=30,
    )
    resp.raise_for_status()
    payload = resp.json()
    rows = payload.get("data", [])
    while payload.get("nextUri"):
        nxt = requests.get(payload["nextUri"], headers={"X-Trino-User": "analyst"}, timeout=30)
        nxt.raise_for_status()
        payload = nxt.json()
        if "error" in payload:
            raise RuntimeError(f"Trino query failed: {payload['error']}")
        rows.extend(payload.get("data", []))
    if not rows:
        raise RuntimeError(f"Empty result for scalar query: {sql}")
    return rows[0][0]


def verify_bronze_layer() -> None:
    for tbl in ("ecommerce_orders", "clickstream_events", "fintech_loyalty"):
        cnt = _trino_query_scalar(f"SELECT COUNT(*) FROM iceberg.bronze.{tbl}")
        assert cnt > 0, f"Bronze table {tbl} is empty!"
        print(f"Bronze check OK: iceberg.bronze.{tbl} = {cnt} rows")


def verify_trino_federation() -> None:
    cnt = _trino_query_scalar(
        "SELECT COUNT(*) FROM iceberg.silver.ecommerce_orders o "
        "JOIN postgres.public.merchants m ON o.merchant_id = m.merchant_id"
    )
    assert cnt > 0, "Federated Iceberg <-> Postgres join returned 0 rows"
    print(f"Federated join OK: {cnt} matched order-merchant rows")


def verify_gold_layer() -> None:
    for tbl in ("customer_360", "gold_orders_enriched", "causal_panel_did", "ml_features_pit"):
        cnt = _trino_query_scalar(f"SELECT COUNT(*) FROM iceberg.gold.{tbl}")
        assert cnt > 0, f"Gold table {tbl} is empty!"
        print(f"Gold check OK: iceberg.gold.{tbl} = {cnt} rows")


def run_declarative_quality_gates() -> None:
    cfg = yaml.safe_load(CHECKS_FILE.read_text(encoding="utf-8"))
    failures = []
    for chk in cfg["checks"]:
        actual = _trino_query_scalar(chk["sql"])
        exp = chk["expected"]
        op = chk["operator"]
        ok = (
            (actual == exp)
            if op == "=="
            else (actual >= exp if op == ">=" else (actual <= exp if op == "<=" else actual > exp))
        )
        print(f"[{'PASS' if ok else 'FAIL'}] {chk['name']}: actual={actual} ({op} {exp})")
        if not ok:
            failures.append(chk["name"])
    if failures:
        raise RuntimeError(f"Quality gates failed: {failures}")


with DAG(
    dag_id="mini_data_ocean_medallion_dag",
    description="End-to-end Bronze -> Federation -> Gold -> Quality Gates verification DAG",
    start_date=datetime(2026, 8, 1),
    schedule="0 */6 * * *",
    catchup=False,
    tags=["medallion", "trino", "quality-gates"],
) as dag:
    t_bronze = PythonOperator(task_id="verify_bronze_layer", python_callable=verify_bronze_layer)
    t_fed = PythonOperator(task_id="verify_trino_federation", python_callable=verify_trino_federation)
    t_gold = PythonOperator(task_id="verify_gold_layer", python_callable=verify_gold_layer)
    t_qual = PythonOperator(task_id="run_quality_gates", python_callable=run_declarative_quality_gates)

    t_bronze >> t_fed >> t_gold >> t_qual

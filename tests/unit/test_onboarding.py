"""Unit tests for declarative YAML onboarding contracts and FastAPI endpoints."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from services.onboarding_api.main import app
from services.onboarding_api.schemas import DatasetContract, load_all_contracts


def test_all_repo_dataset_contracts_valid():
    contracts = load_all_contracts(Path("config/datasets"))
    names = {c.name for c in contracts}
    assert names == {"ecommerce_orders", "clickstream_events", "fintech_loyalty"}


def test_rejects_unknown_pii_column():
    with pytest.raises(ValueError, match="pii_columns missing from schema"):
        DatasetContract.model_validate(
            {
                "name": "bad_ds",
                "domain": "test",
                "owner": "team@ocean.local",
                "ingestion_mode": "batch",
                "source": {"format": "json", "location": "s3a://landing/bad/*.jsonl"},
                "target": {
                    "bronze_table": "ocean.bronze.bad_ds",
                    "silver_table": "ocean.silver.bad_ds",
                    "dlq_table": "ocean.quarantine.dlq_events",
                },
                "primary_key": "id",
                "event_time_column": "ts",
                "dedup_order_column": "ts",
                "pii_columns": ["nonexistent_secret"],
                "schema": [
                    {"name": "id", "type": "string", "nullable": False},
                    {"name": "ts", "type": "timestamp", "nullable": False},
                ],
            }
        )


def test_rejects_missing_primary_key():
    with pytest.raises(ValueError, match="primary_key 'missing_pk' does not exist in schema"):
        DatasetContract.model_validate(
            {
                "name": "bad_pk",
                "domain": "test",
                "owner": "team@ocean.local",
                "ingestion_mode": "batch",
                "source": {"format": "json", "location": "s3a://landing/bad/*.jsonl"},
                "target": {
                    "bronze_table": "ocean.bronze.bad_pk",
                    "silver_table": "ocean.silver.bad_pk",
                    "dlq_table": "ocean.quarantine.dlq_events",
                },
                "primary_key": "missing_pk",
                "event_time_column": "ts",
                "dedup_order_column": "ts",
                "schema": [{"name": "ts", "type": "timestamp", "nullable": False}],
            }
        )


def test_onboarding_fastapi_endpoints():
    client = TestClient(app)
    assert client.get("/health").status_code == 200

    res = client.get("/datasets")
    assert res.status_code == 200
    assert res.json()["count"] == 3

    detail = client.get("/datasets/ecommerce_orders")
    assert detail.status_code == 200
    assert detail.json()["airflow_dag_spec"]["dag_id"] == "onboard_ingest_ecommerce_orders"
    assert "customer_email_hash" in detail.json()["airflow_dag_spec"]["pii_masked_columns"]

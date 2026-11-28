"""FastAPI control plane for declarative dataset onboarding and catalog inspection."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException

from services.onboarding_api.catalog_client import IcebergRestClient
from services.onboarding_api.schemas import (
    DatasetContract,
    load_all_contracts,
    load_contract_from_yaml,
)

DATASETS_DIR = Path(os.getenv("DATASETS_DIR", "config/datasets"))

app = FastAPI(
    title="Mini Data Ocean Onboarding Control Plane",
    version="0.1.0",
    description="Software-defined YAML dataset onboarding, schema validation, and Iceberg catalog API.",
)


def _dag_spec_for_contract(contract: DatasetContract) -> dict[str, Any]:
    return {
        "dag_id": f"onboard_ingest_{contract.name}",
        "schedule": contract.schedule,
        "ingestion_mode": contract.ingestion_mode.value,
        "bronze_table": contract.target.bronze_table,
        "silver_table": contract.target.silver_table,
        "dlq_table": contract.target.dlq_table,
        "pii_masked_columns": [f"{c}_hash" for c in contract.pii_columns],
    }


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "datasets_dir": str(DATASETS_DIR)}


@app.get("/datasets")
def list_datasets() -> dict[str, Any]:
    contracts = load_all_contracts(DATASETS_DIR)
    return {
        "count": len(contracts),
        "datasets": [
            {
                "name": c.name,
                "domain": c.domain,
                "ingestion_mode": c.ingestion_mode.value,
                "schedule": c.schedule,
                "pii_columns": c.pii_columns,
                "silver_table": c.target.silver_table,
            }
            for c in contracts
        ],
    }


@app.get("/datasets/{name}")
def get_dataset(name: str) -> dict[str, Any]:
    path = DATASETS_DIR / f"{name}.yaml"
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"Dataset '{name}' not found")
    contract = load_contract_from_yaml(path)
    return {
        "contract": contract.model_dump(by_alias=True),
        "airflow_dag_spec": _dag_spec_for_contract(contract),
    }


@app.post("/datasets/validate")
def validate_dataset(contract: DatasetContract) -> dict[str, Any]:
    return {
        "valid": True,
        "name": contract.name,
        "airflow_dag_spec": _dag_spec_for_contract(contract),
    }


@app.post("/datasets/register")
def register_dataset(contract: DatasetContract, persist_yaml: bool = True) -> dict[str, Any]:
    if persist_yaml:
        DATASETS_DIR.mkdir(parents=True, exist_ok=True)
        out_path = DATASETS_DIR / f"{contract.name}.yaml"
        payload = contract.model_dump(by_alias=True, mode="json")
        out_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    catalog_status: list[dict[str, Any]] | str
    try:
        catalog_status = IcebergRestClient().ensure_default_namespaces()
    except Exception as exc:
        catalog_status = f"catalog_unreachable: {exc}"

    return {
        "status": "registered",
        "dataset": contract.name,
        "catalog_namespaces": catalog_status,
        "airflow_dag_spec": _dag_spec_for_contract(contract),
    }


@app.get("/catalog/namespaces")
def catalog_namespaces() -> dict[str, Any]:
    try:
        return {"namespaces": IcebergRestClient().list_namespaces()}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Iceberg catalog unavailable: {exc}") from exc


@app.get("/catalog/tables")
def catalog_tables() -> dict[str, Any]:
    try:
        return {"tables": IcebergRestClient().list_all_tables()}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Iceberg catalog unavailable: {exc}") from exc

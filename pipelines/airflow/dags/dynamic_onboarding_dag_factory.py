"""Dynamic Airflow DAG factory generated directly from declarative YAML dataset contracts."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import requests
import yaml
from airflow import DAG
from airflow.operators.python import PythonOperator

DATASETS_DIR = Path("/opt/airflow/config/datasets")
ICEBERG_REST_URI = "http://iceberg-rest:8181"


def _validate_contract(contract_path: str) -> dict:
    contract = yaml.safe_load(Path(contract_path).read_text(encoding="utf-8"))
    assert contract.get("primary_key"), "Missing primary_key in contract"
    assert contract.get("schema"), "Missing schema in contract"
    print(
        f"Validated contract {contract['name']} | mode={contract['ingestion_mode']} | "
        f"pii={contract.get('pii_columns', [])}"
    )
    return contract


def _verify_iceberg_namespace(table_fqn: str) -> None:
    parts = table_fqn.split(".")
    namespace = parts[1] if len(parts) == 3 else "bronze"
    resp = requests.get(f"{ICEBERG_REST_URI}/v1/namespaces/{namespace}/tables", timeout=10)
    print(f"Iceberg REST catalog check ({namespace}): status={resp.status_code}")


def _log_ingestion_plan(dataset_name: str, mode: str, silver_table: str) -> None:
    print(f"Ready to execute {mode} ingestion -> {silver_table} for dataset={dataset_name}")


def build_dag_for_contract(contract_path: Path) -> DAG:
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    name = contract["name"]
    schedule = None if contract.get("schedule") == "@continuous" else contract.get("schedule", "@daily")

    dag = DAG(
        dag_id=f"onboard_ingest_{name}",
        description=f"Auto-generated declarative ingestion DAG for {name} ({contract['ingestion_mode']})",
        start_date=datetime(2026, 8, 1),
        schedule=schedule,
        catchup=False,
        tags=["software-defined", contract["domain"], contract["ingestion_mode"]],
    )

    with dag:
        t_validate = PythonOperator(
            task_id="validate_yaml_contract",
            python_callable=_validate_contract,
            op_kwargs={"contract_path": str(contract_path)},
        )
        t_catalog = PythonOperator(
            task_id="verify_iceberg_catalog",
            python_callable=_verify_iceberg_namespace,
            op_kwargs={"table_fqn": contract["target"]["silver_table"]},
        )
        t_plan = PythonOperator(
            task_id="dispatch_ingestion_task",
            python_callable=_log_ingestion_plan,
            op_kwargs={
                "dataset_name": name,
                "mode": contract["ingestion_mode"],
                "silver_table": contract["target"]["silver_table"],
            },
        )
        t_validate >> t_catalog >> t_plan

    return dag


if DATASETS_DIR.exists():
    for yaml_file in sorted(DATASETS_DIR.glob("*.yaml")):
        dag_obj = build_dag_for_contract(yaml_file)
        globals()[dag_obj.dag_id] = dag_obj

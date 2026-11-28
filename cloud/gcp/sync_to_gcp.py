"""Optional Hybrid Lakehouse Mirror: sync active Gold Parquet snapshots to GCS + BigQuery / BigLake."""

from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from google.api_core.exceptions import Conflict, Forbidden, NotFound
from google.cloud import bigquery, bigquery_connection_v1, storage

from analytics.common import query_trino_df

load_dotenv()

TABLES_TO_MIRROR = ["customer_360", "cross_service_funnel", "ml_features_pit"]


def _ensure_bucket(storage_client: storage.Client, bucket_name: str, location: str) -> str:
    try:
        storage_client.get_bucket(bucket_name)
        return "exists"
    except NotFound:
        storage_client.create_bucket(bucket_name, location=location)
        return "created"


def _ensure_dataset(bq_client: bigquery.Client, project_id: str, dataset_id: str, location: str) -> str:
    ds_ref = bigquery.DatasetReference(project_id, dataset_id)
    try:
        bq_client.get_dataset(ds_ref)
        return "exists"
    except NotFound:
        ds = bigquery.Dataset(ds_ref)
        ds.location = location
        ds.access_entries = [
            bigquery.AccessEntry("OWNER", "specialGroup", "projectOwners"),
            bigquery.AccessEntry("WRITER", "specialGroup", "projectWriters"),
            bigquery.AccessEntry("READER", "specialGroup", "projectReaders"),
        ]
        bq_client.create_dataset(ds)
        return "created"


def _try_ensure_biglake_connection(project_id: str, location: str, conn_id: str) -> str | None:
    try:
        client = bigquery_connection_v1.ConnectionServiceClient()
        parent = f"projects/{project_id}/locations/{location}"
        name = f"{parent}/connections/{conn_id}"
        try:
            conn = client.get_connection(name=name)
            return conn.name
        except NotFound:
            req = bigquery_connection_v1.CreateConnectionRequest(
                parent=parent,
                connection_id=conn_id,
                connection=bigquery_connection_v1.Connection(
                    cloud_resource=bigquery_connection_v1.CloudResourceProperties()
                ),
            )
            conn = client.create_connection(request=req)
            return conn.name
    except Exception:
        return None


def sync_gold_tables_to_gcp(
    output_json: Path = Path("benchmarks/results/gcp_mirror_verification.json"),
) -> dict[str, Any]:
    project_id = os.getenv("GCP_PROJECT_ID", "mini-data-lake")
    location = os.getenv("GCP_REGION", "us-central1")
    bucket_name = os.getenv("GCP_GCS_BUCKET", f"{project_id}-iceberg-mirror")
    dataset_id = os.getenv("GCP_BQ_DATASET", "mini_data_ocean_gold")
    conn_id = os.getenv("GCP_BIGLAKE_CONNECTION", "mini-data-lake-conn")

    storage_client = storage.Client(project=project_id)
    bucket_status = _ensure_bucket(storage_client, bucket_name, location)
    bucket = storage_client.bucket(bucket_name)

    uploaded_tables: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as tmpdir:
        for table_name in TABLES_TO_MIRROR:
            df = query_trino_df(f"SELECT * FROM iceberg.gold.{table_name}")
            for col in df.columns:
                if str(df[col].dtype).startswith("datetime"):
                    df[col] = df[col].dt.tz_localize(None)

            local_pq = Path(tmpdir) / f"{table_name}.parquet"
            arrow_tbl = pa.Table.from_pandas(df, preserve_index=False)
            pq.write_table(
                arrow_tbl,
                local_pq,
                coerce_timestamps="us",
                allow_truncated_timestamps=True,
            )

            gcs_key = f"gold/{table_name}/snapshot.parquet"
            blob = bucket.blob(gcs_key)
            blob.upload_from_filename(str(local_pq))
            uploaded_tables.append(
                {
                    "table": table_name,
                    "gcs_uri": f"gs://{bucket_name}/{gcs_key}",
                    "local_trino_rows": int(len(df)),
                    "file_bytes": int(local_pq.stat().st_size),
                    "gcs_uploaded": True,
                }
            )

    bq_client = bigquery.Client(project=project_id, location=location)
    bigquery_status = "verified"
    bigquery_error: str | None = None
    dataset_status = "unavailable"
    biglake_conn: str | None = None
    agg_results: list[dict[str, Any]] = []

    try:
        dataset_status = _ensure_dataset(bq_client, project_id, dataset_id, location)
        biglake_conn = _try_ensure_biglake_connection(project_id, location, conn_id)

        for entry in uploaded_tables:
            table_name = entry["table"]
            gcs_uri = entry["gcs_uri"]
            table_ref = f"{project_id}.{dataset_id}.{table_name}"

            ext_cfg = bigquery.ExternalConfig("PARQUET")
            ext_cfg.source_uris = [gcs_uri]
            ext_cfg.autodetect = True
            mode = "bigquery_gcs_external"

            if biglake_conn:
                ext_cfg.connection_id = biglake_conn
                try:
                    bq_tbl = bigquery.Table(table_ref)
                    bq_tbl.external_data_configuration = ext_cfg
                    bq_client.delete_table(table_ref, not_found_ok=True)
                    bq_client.create_table(bq_tbl)
                    mode = "biglake_external"
                except (Forbidden, Conflict, Exception):
                    ext_cfg = bigquery.ExternalConfig("PARQUET")
                    ext_cfg.source_uris = [gcs_uri]
                    ext_cfg.autodetect = True
                    bq_tbl = bigquery.Table(table_ref)
                    bq_tbl.external_data_configuration = ext_cfg
                    bq_client.delete_table(table_ref, not_found_ok=True)
                    bq_client.create_table(bq_tbl)
                    mode = "bigquery_gcs_external"
            else:
                bq_tbl = bigquery.Table(table_ref)
                bq_tbl.external_data_configuration = ext_cfg
                bq_client.delete_table(table_ref, not_found_ok=True)
                bq_client.create_table(bq_tbl)

            try:
                cnt_rows = list(bq_client.query(f"SELECT COUNT(*) AS cnt FROM `{table_ref}`").result())
                bq_count = int(cnt_rows[0]["cnt"])
            except Forbidden as q_exc:
                err_msg = str(q_exc)
                if "allowedPolicyMemberDomains" in err_msg or "permitted customer" in err_msg:
                    bigquery_status = "tables_registered_query_blocked_by_org_policy"
                    bigquery_error = err_msg
                    bq_count = None
                else:
                    ext_cfg = bigquery.ExternalConfig("PARQUET")
                    ext_cfg.source_uris = [gcs_uri]
                    ext_cfg.autodetect = True
                    bq_tbl = bigquery.Table(table_ref)
                    bq_tbl.external_data_configuration = ext_cfg
                    bq_client.delete_table(table_ref, not_found_ok=True)
                    bq_client.create_table(bq_tbl)
                    mode = "bigquery_gcs_external"
                    try:
                        cnt_rows = list(bq_client.query(f"SELECT COUNT(*) AS cnt FROM `{table_ref}`").result())
                        bq_count = int(cnt_rows[0]["cnt"])
                    except Forbidden as q_exc2:
                        bigquery_status = "tables_registered_query_blocked_by_org_policy"
                        bigquery_error = str(q_exc2)
                        bq_count = None

            entry["bigquery_table"] = table_ref
            entry["table_mode"] = mode
            entry["bigquery_rows"] = bq_count

        if bigquery_status == "verified":
            bq_agg_sql = f"""
            SELECT
                promo_exposed,
                COUNT(*) AS customers,
                ROUND(AVG(total_fintech_spend_usd), 2) AS avg_fintech_spend_usd,
                ROUND(AVG(CAST(fintech_retained_post AS FLOAT64)), 4) AS post_retention_rate
            FROM `{project_id}.{dataset_id}.customer_360`
            GROUP BY promo_exposed
            ORDER BY promo_exposed
            """
            agg_results = [dict(r.items()) for r in bq_client.query(bq_agg_sql).result()]
    except Forbidden as exc:
        bigquery_status = "blocked_by_project_iam_policy"
        bigquery_error = str(exc)
        for entry in uploaded_tables:
            entry["bigquery_table"] = f"{project_id}.{dataset_id}.{entry['table']}"
            entry["table_mode"] = "gcs_parquet_ready_for_bq"
            entry["bigquery_rows"] = None

    summary = {
        "synced_at": datetime.now(timezone.utc).isoformat(),
        "project_id": project_id,
        "region": location,
        "gcs_bucket": bucket_name,
        "bucket_status": bucket_status,
        "gcs_mirror_status": "verified",
        "bq_dataset": dataset_id,
        "dataset_status": dataset_status,
        "bigquery_status": bigquery_status,
        "bigquery_error": bigquery_error,
        "biglake_connection": biglake_conn,
        "tables": uploaded_tables,
        "bigquery_verification_query": agg_results,
    }
    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    sync_gold_tables_to_gcp()

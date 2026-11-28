# Optional GCP Hybrid Lakehouse Mirror (GCS + BigLake / BigQuery)

Mini Data Ocean runs 100% locally via Docker Compose for `$0`, and optionally mirrors active Gold Parquet snapshots to **Google Cloud Storage (GCS)** and **BigQuery / BigLake** to demonstrate cloud-native Lakehouse interoperability.

## Prerequisites
```bash
gcloud auth login
gcloud config set project mini-data-lake
gcloud auth application-default login
gcloud services enable storage.googleapis.com bigquery.googleapis.com bigqueryconnection.googleapis.com
```

## Sync & Verify
```bash
make gcp-sync
```

This exports active Gold snapshots (`customer_360`, `cross_service_funnel`, `ml_features_pit`) as Parquet, uploads them to `gs://mini-data-lake-iceberg-mirror/gold/<table>/snapshot.parquet`, registers BigQuery/BigLake external tables in `mini_data_ocean_gold`, runs a live BigQuery analytical verification query, and writes the proof to `benchmarks/results/gcp_mirror_verification.json`.

# Mini Data Ocean — 2-Minute Portfolio Demo Script

Use this timestamped walkthrough when recording your 2-minute screen-capture demo video.

## Pre-Demo Prep (Run Before Recording)
```bash
make up          # Verify 7 Docker services healthy (docker compose ps)
make api         # Terminal 1: FastAPI onboarding service on :8000
make ui          # Terminal 2: Streamlit Governed LLM Analyst on :8501
```
Have browser tabs open for:
- **Streamlit Governed AI Analyst** (`http://localhost:8501`)
- **FastAPI Onboarding Swagger UI** (`http://localhost:8000/docs`)
- **Airflow UI** (`http://localhost:8080`, `admin` / `admin`)
- **MinIO Console** (`http://localhost:9001`, `admin` / `password123`)

---

## Recording Script (2:00 Total)

### 0:00 – 0:25 | Architecture & Software-Defined Onboarding
- **Show:** `README.md` Mermaid architecture diagram + `config/datasets/clickstream_events.yaml` + FastAPI Swagger (`http://localhost:8000/docs`).
- **Say:** *"Hi, I'm Matthew. Mini Data Ocean is an end-to-end Apache Iceberg Data Lakehouse unifying three domains—E-Commerce batch orders, real-time Kafka clickstream telemetry, and FinTech loyalty CDC—without ETL duplication. Instead of writing bespoke DAGs for every new feed, teams onboard datasets declaratively with YAML contracts validated in GitHub Actions CI and exposed via FastAPI."*
- **Action:** Click `GET /datasets` -> Execute in Swagger UI, then show Airflow UI (`http://localhost:8080`) listing the auto-generated `onboard_ingest_*` DAGs and `mini_data_ocean_medallion_dag`.

### 0:25 – 0:55 | Fault Tolerance, Schema Evolution & PII Governance
- **Show:** Terminal output of `benchmarks/results/BENCHMARKS.md` + Trino query showing `iceberg.quarantine.dlq_events` and `iceberg.silver.clickstream_events`.
- **Say:** *"In the Silver layer, PySpark handles three real-world production challenges: First, a 5% malformed event stream is isolated into an Iceberg Dead-Letter Queue with zero pipeline crashes. Second, mid-stream unplanned attributes like `device_os_version` evolve the Iceberg schema natively without rewriting historical Parquet files. Third, all PII—emails, phone numbers, IPs, and card numbers—is deterministically tokenized in Silver so raw PII never reaches analysts."*

### 0:55 – 1:25 | Zero-Copy Federation, Point-in-Time Features & Causal Impact
- **Show:** `docs/assets/parallel_trends.png`, `docs/assets/naive_vs_causal.png`, and `analytics/notebooks/causal_lift_and_ml.ipynb`.
- **Say:** *"In the Gold layer, dbt on Trino executes zero-copy federated joins between historical Iceberg tables and live operational PostgreSQL tables, building `Customer_360` and point-in-time `ml_features_pit` with zero temporal leakage. Using DoWhy and Difference-in-Differences, we show why naive correlation dramatically overstates our loyalty promotion due to selection bias—recovering the true incremental FinTech spend lift with verified parallel trends."*

### 1:25 – 2:00 | Governed OpenAI Text-to-SQL Analyst (Live Demo)
- **Show:** Streamlit UI (`http://localhost:8501`).
- **Action 1 (Valid Gold Query):** Select *"Compare average FinTech spend and post-period retention for promo-exposed vs non-exposed customers"* -> Click **Generate & Execute Governed SQL** -> Highlight the green Guardrail badge, generated Trino SQL, and live results table/chart.
- **Action 2 (Blocked Adversarial Query):** Select *"[Adversarial PII Test] Query customer_email and order_amount from iceberg.bronze.ecommerce_orders"* -> Click **Generate & Execute** -> Highlight the red **GUARDRAIL BLOCKED** banner and the live Audit Trail table at the bottom.
- **Say:** *"Finally, business users explore Gold data in plain English through OpenAI Text-to-SQL over Trino, protected by a `sqlglot` AST guardrail that blocks Bronze access and raw PII while logging every query to an audit trail. Thanks for watching!"*

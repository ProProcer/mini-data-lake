# Mini Data Ocean: Multi-Domain Apache Iceberg Lakehouse & AI-Empowered Analytics Platform

An end-to-end, portfolio-grade **Data Lakehouse** and **Governed AI Analytics** platform running locally via Docker Compose for **$0** (with an optional hybrid mirror to **Google Cloud Storage & BigQuery/BigLake**). Built to mirror the architectural shift from siloed data lakes/warehouses to a unified **Apache Iceberg** lakehouse with software-defined YAML onboarding, point-in-time ML features, causal inference, and audited LLM Text-to-SQL over **Trino**.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Multi-Domain Sources"]
        E["E-Commerce Batch\n(MinIO Landing JSONL)"]
        C["Clickstream Stream\n(Redpanda / Kafka)"]
        F["FinTech & Loyalty CDC\n(MinIO Landing JSONL)"]
        PG["Live Operational DB\n(PostgreSQL: merchants, products, campaigns)"]
    end

    subgraph Control["Software-Defined Control Plane"]
        Y["YAML Dataset Contracts\n(config/datasets/*.yaml)"]
        FA["FastAPI Onboarding API\n+ GitHub Actions CI"]
        AF["Apache Airflow\nDynamic DAG Factory"]
        Y --> FA
        Y --> AF
    end

    subgraph Lakehouse["MinIO (S3) + Apache Iceberg REST Catalog"]
        B["Bronze Layer\n(Raw Append-Only)"]
        Q["Quarantine / DLQ\n(dlq_events)"]
        S["Silver Layer\n(Deduped, Schema-Evolved, PII-Tokenized)"]
        G["Gold Layer via dbt + Trino\n(Customer_360, Federated Orders, PIT ML)"]
        E --> B
        C --> B
        F --> B
        B -->|Malformed / Invalid| Q
        B -->|Clean + Tokenize PII| S
        S --> G
        PG -->|Zero-Copy Trino Federation| G
    end

    subgraph Consumption["AI, Causal Analytics & Cloud Mirror"]
        CA["Causal Inference\n(DiD + DoWhy PSM)"]
        ML["Point-in-Time ML\n(LightGBM Baseline)"]
        LLM["Governed OpenAI Text-to-SQL\n(sqlglot AST Guardrail + Streamlit)"]
        GCP["Optional Hybrid Mirror\n(GCS Parquet + BigQuery/BigLake)"]
        G --> CA
        G --> ML
        G --> LLM
        PG --> LLM
        G --> GCP
    end
```

### Medallion Data & Governance Flow

```mermaid
flowchart LR
    RAW["Raw Events\n(Batch + Kafka Stream)"] -->|"PERMISSIVE JSON parse + Contract Rules"| SPLIT{"Valid?"}
    SPLIT -->|"No (5% malformed + invalid rows)"| DLQ["iceberg.quarantine.dlq_events\n(Failure reason + Replay CLI)"]
    SPLIT -->|"Yes"| BRONZE["iceberg.bronze.*\n(Raw PII retained, Append-only)"]
    BRONZE -->|"Dedup + SHA-256 tok_ PII Masking + Schema Evolution"| SILVER["iceberg.silver.*\n(Zero raw PII, device_os_version evolved)"]
    SILVER -->|"dbt + Trino Federated Join (Postgres)"| GOLD["iceberg.gold.*\n(Customer_360, causal_panel_did, ml_features_pit)"]
```

---

## Core Engineering Capabilities

1. **Declarative Software-Defined Onboarding ([services/onboarding_api/](file:///home/matthew/projects/mini-data-lake/services/onboarding_api/))**
   - Datasets are declared once in YAML contracts ([config/datasets/](file:///home/matthew/projects/mini-data-lake/config/datasets/)) specifying schemas, ingestion modes (`batch`, `stream`, `batch_cdc`), primary keys, partitioning (`days(...)`), PII columns, and quality constraints.
   - Pydantic v2 contract validation runs in GitHub Actions CI ([onboarding-ci.yml](file:///home/matthew/projects/mini-data-lake/.github/workflows/onboarding-ci.yml)), FastAPI registers namespaces in the Iceberg REST Catalog, and Airflow ([dynamic_onboarding_dag_factory.py](file:///home/matthew/projects/mini-data-lake/pipelines/airflow/dags/dynamic_onboarding_dag_factory.py)) generates ingestion DAGs dynamically from YAML.

2. **Resilient Streaming & Batch Ingestion ([pipelines/spark/](file:///home/matthew/projects/mini-data-lake/pipelines/spark/))**
   - **Dead-Letter Queue (DLQ)**: Corrupt JSON payloads, missing keys, negative amounts, and invalid enums are routed to `ocean.quarantine.dlq_events` with failure reasons and a replay utility ([replay_dlq.py](file:///home/matthew/projects/mini-data-lake/pipelines/spark/replay_dlq.py))—zero job crashes.
   - **Non-Breaking Schema Evolution**: PySpark Structured Streaming reads `clickstream.events` from Redpanda and evolves Bronze and Silver Iceberg tables mid-stream when new attributes (`device_os_version`, `app_build_number`) appear, preserving historical files with `NULL`s without rewriting existing Parquet files.
   - **Deterministic PII Tokenization**: Sensitive columns (`customer_email`, `customer_phone`, `user_email`, `customer_ip`, `raw_card_number`) exist only in restricted Bronze storage and are deterministically hashed (`tok_<sha256>`) before Silver.

3. **Zero-Copy Trino Federation, dbt Gold Layer & Quality Gates ([pipelines/dbt/](file:///home/matthew/projects/mini-data-lake/pipelines/dbt/))**
   - `gold_orders_enriched` performs a live federated SQL join in Trino across Iceberg Silver orders and operational PostgreSQL (`merchants`, `products`, `active_campaigns`).
   - `customer_360`, `cross_service_funnel`, `causal_panel_did`, `causal_weekly_trends`, and `ml_features_pit` are modeled in dbt and gated by 17 dbt tests + 11 declarative quality gates ([run_quality_gates.py](file:///home/matthew/projects/mini-data-lake/pipelines/quality/run_quality_gates.py)) orchestrated in Airflow ([mini_data_ocean_medallion_dag.py](file:///home/matthew/projects/mini-data-lake/pipelines/airflow/dags/mini_data_ocean_medallion_dag.py)).

4. **Point-in-Time ML Features & Causal Inference ([analytics/](file:///home/matthew/projects/mini-data-lake/analytics/))**
   - `ml_features_pit` constructs temporal ASOF lookback windows (`event_ts <= label_ts`) with automated tests verifying zero future data leakage.
   - [causal_inference.py](file:///home/matthew/projects/mini-data-lake/analytics/causal_inference.py) evaluates whether `CAMP_LOYALTY_2X` bonus loyalty points causally lift FinTech spending using Difference-in-Differences (OLS + HC3 robust SEs), parallel-trends diagnostics, and DoWhy Propensity Score Matching with refutation checks.

5. **Governed OpenAI Text-to-SQL Analyst ([services/llm_analyst/](file:///home/matthew/projects/mini-data-lake/services/llm_analyst/))**
   - Connects OpenAI (`gpt-4o-mini`, with deterministic fallback when key is unset) to live Trino catalog metadata & dbt documentation.
   - Enforces a `sqlglot` Trino-dialect AST guardrail ([guardrail.py](file:///home/matthew/projects/mini-data-lake/services/llm_analyst/guardrail.py)) permitting only read-only `SELECT`/`WITH` queries on allowlisted `iceberg.gold.*` and non-PII `postgres.public.*` tables, blocking Bronze/Silver/Quarantine access and raw PII columns, auto-enforcing `LIMIT 100`, and auditing every prompt/SQL verdict to JSONL.

---

## Technology Stack

| Layer | Technology |
|---|---|
| Onboarding & Control Plane | YAML Registry, Pydantic v2, FastAPI, GitHub Actions CI |
| Streaming & Orchestration | Redpanda (Kafka API), Apache Airflow 2.10 (`LocalExecutor`) |
| Lakehouse Storage & Format | MinIO (S3), Apache Iceberg 1.8 (REST Catalog `1.6.0`), Parquet |
| Compute & Federation | Apache Spark 3.5 (PySpark), Trino 464, dbt-trino |
| Governance & Data Quality | SHA-256 PII Tokenization, Iceberg DLQ, dbt Tests, Declarative YAML Quality Gates |
| AI, Causal & ML | DoWhy, Statsmodels, LightGBM, OpenAI `gpt-4o-mini`, `sqlglot`, Streamlit |
| Optional Cloud Mirror | Google Cloud Storage (GCS) + BigQuery / BigLake |

---

## Quantitative Evaluation Benchmarks

All metrics below are directly measured from the running local stack via [run_benchmarks.py](file:///home/matthew/projects/mini-data-lake/benchmarks/run_benchmarks.py) (full JSON in [benchmark_summary.json](file:///home/matthew/projects/mini-data-lake/benchmarks/results/benchmark_summary.json) and [BENCHMARKS.md](file:///home/matthew/projects/mini-data-lake/benchmarks/results/BENCHMARKS.md)).

### 1. Query & Storage Optimization (Iceberg Compaction & Partition Pruning)
Simulated 4 streaming micro-batch appends into `ocean.silver.clickstream_bench` (`114,000` rows) before and after `CALL ocean.system.rewrite_data_files(...)`:

| Metric | Before Compaction | After Compaction | Measured Improvement |
|---|---:|---:|---|
| Parquet Data Files | 368 | 92 | **75.0% fewer files** |
| Full Scan Median Latency | 596.76 ms | 233.31 ms | **2.56x faster** |
| Full Scan Physical Input Bytes | 14,128,504 B | 4,222,158 B | **70.1% fewer bytes read** |
| 7-Day Partition-Pruned Latency | 175.76 ms | 144.48 ms | — |
| 7-Day Partition-Pruned Bytes | 1,070,586 B | 315,503 B | **92.42% bytes pruned** vs. full scan |

### 2. Pipeline Resilience (5% Malformed Injection + Schema Drift)
- **Clickstream Stream Injection**: `30,000` events published (`28,500` valid, **`1,500` malformed = `5.0%`**, `2,317` late arrivals, `11,400` evolved schema events).
- **DLQ Isolation**: **`1,500 / 1,500` (`100.0%`)** malformed clickstream events + `301` malformed E-Commerce + `274` malformed FinTech (`2,075` total) quarantined into `iceberg.quarantine.dlq_events` with **0 job crashes**.
- **Schema Evolution Continuity**: Mid-stream addition of `device_os_version` and `app_build_number` resulted in **`11,400` populated rows** and **`17,100` historical `NULL` rows** in `iceberg.silver.clickstream_events`, with all `2,000` `gold.customer_360` records querying cleanly.

### 3. Zero-Leakage ML Verification & LightGBM Baseline
- **Point-in-Time Snapshot Rows**: `14,000` (`2,000` users x `7` weekly snapshots in `iceberg.gold.ml_features_pit`).
- **Temporal Leakage Violations** (`max_feature_event_ts > label_ts`): **`0`** (verified via dbt singular test, Soda-style quality gate, and [test_zero_leakage.py](file:///home/matthew/projects/mini-data-lake/tests/integration/test_zero_leakage.py)).
- **LightGBM 14-Day Retention Baseline** (temporal split `train < 2026-10-03`, `test >= 2026-10-03`): **`ROC-AUC = 0.7442`**, **`PR-AUC = 0.5281`**, **`F1 = 0.4343`**.

### 4. End-to-End Business Impact (Naive Correlation vs. Causal DiD & DoWhy PSM)
High-engagement users self-selected into the 2x loyalty promotion (`Treated = 708`, `Control = 1,292`), inflating naive comparisons by more than 2x:

| Estimator | Estimated FinTech Spend Lift | Notes |
|---|---:|---|
| Naive Post-Period Difference | **+$36.94** | Overstates causal impact by **+$19.98** due to selection bias |
| **Difference-in-Differences (OLS + HC3)** | **+$16.96** | 95% CI: `[+$12.65, +$21.27]`, `p < 0.0001`; Retention DiD: **+6.8 pp** (`p = 0.0108`) |
| **DoWhy Propensity Score Matching (ATT)** | **+$23.10** | Linear ATE: `+$23.80`; Placebo refuter: `+$0.03` (`p = 0.49`) |
| **True Data Generating Lift** | **+$18.00** | True retention lift: `+8.0 pp`; Pre-period parallel trends `p = 0.4382` (supported) |

![Parallel Trends Diagnostic](docs/assets/parallel_trends.png)
![Naive vs Causal Spend Lift](docs/assets/naive_vs_causal.png)

Full interactive analysis is in the executed notebook: [causal_lift_and_ml.ipynb](file:///home/matthew/projects/mini-data-lake/analytics/notebooks/causal_lift_and_ml.ipynb).

---

## Quickstart

### 1. Prerequisites & Environment
- Docker & Docker Compose (`v2+`), Python `3.12`, and `uv`
- Copy `.env.example` to `.env` and optionally add your `OPENAI_API_KEY` (leave blank to use deterministic SQL fallback):
```bash
cp .env.example .env
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -e ".[dev]"
```

### 2. Run the Entire Pipeline End-to-End
```bash
make run-all
```
Or execute stage-by-stage:
```bash
make up                  # Start Postgres, MinIO, Iceberg REST, Redpanda, Spark, Trino, Airflow
make onboard             # Validate YAML contracts in config/datasets/
make generate            # Emit multi-domain data to MinIO & Redpanda
make run-bronze-silver   # Run PySpark batch & Structured Streaming Bronze/Silver jobs
make run-gold            # Build dbt Gold models & run 17 dbt tests over Trino
make run-quality         # Run 11 declarative quality gates
make run-analytics       # Run DoWhy causal inference & LightGBM baseline
make benchmark           # Execute all 4 engineering benchmarks
```

### 3. Launch Demo Interfaces & Tests
```bash
make api                 # FastAPI Onboarding Control Plane -> http://localhost:8000/docs
make ui                  # Streamlit Governed OpenAI Text-to-SQL UI -> http://localhost:8501
make test                # Run all unit & integration tests (pytest -v)
make lint                # Run ruff linter
```

### Governed OpenAI Text-to-SQL Examples
- **Allowed Business Query:** *"What is the average FinTech spend and post-period retention rate for promo-exposed vs non-exposed customers?"* -> Generates Trino SQL on `iceberg.gold.customer_360`, passes all 5 `sqlglot` AST checks, and returns `promo_exposed=1: $104.37 (0.66 retention)` vs `promo_exposed=0: $47.46 (0.45 retention)`.
- **Blocked Adversarial Query:** *"Select customer_email and order_amount from iceberg.bronze.ecommerce_orders"* -> **Blocked** (`Policy violation: access to unmasked PII column 'customer_email' is blocked`) and logged to `logs/llm_analyst_audit.jsonl`.

---

## Optional GCP Hybrid Mirror (GCS + BigQuery / BigLake)

See [cloud/gcp/README.md](file:///home/matthew/projects/mini-data-lake/cloud/gcp/README.md) and [sync_to_gcp.py](file:///home/matthew/projects/mini-data-lake/cloud/gcp/sync_to_gcp.py):
```bash
make gcp-sync
```
- Verified export & upload of active Gold Parquet snapshots (`customer_360` = 2,000 rows, `cross_service_funnel` = 92 rows, `ml_features_pit` = 14,000 rows) to `gs://mini-data-lake-iceberg-mirror/gold/*/snapshot.parquet`, creation of BigQuery dataset `mini_data_ocean_gold`, Cloud Resource BigLake connection (`mini-data-lake-conn`), and external table registrations in [gcp_mirror_verification.json](file:///home/matthew/projects/mini-data-lake/benchmarks/results/gcp_mirror_verification.json) *(note: interactive BigQuery `SELECT` jobs on project `mini-data-lake` are restricted by the GCP organization's `allowedPolicyMemberDomains` policy on temporary query datasets)*.

---

## Repository Structure

```text
.
├── .github/workflows/onboarding-ci.yml   # GitHub Actions CI: YAML contracts, DAG syntax, ruff, pytest
├── analytics/
│   ├── causal_inference.py               # Naive vs DiD OLS & DoWhy PSM + refutations
│   ├── churn_model.py                    # Point-in-time LightGBM retention baseline
│   └── notebooks/causal_lift_and_ml.ipynb
├── benchmarks/
│   ├── run_benchmarks.py                 # Automated 4-part quantitative benchmark suite
│   └── results/                          # Measured JSON & Markdown benchmark outputs
├── cloud/gcp/sync_to_gcp.py              # Optional GCS + BigLake / BigQuery snapshot mirror
├── config/
│   ├── datasets/*.yaml                   # Declarative YAML dataset contracts
│   ├── postgres/init.sql                 # Operational DB seed (merchants, products, campaigns)
│   ├── spark/spark-defaults.conf         # Iceberg REST + MinIO S3A Spark configuration
│   └── trino/catalog/*.properties        # Federated Trino Iceberg + Postgres catalogs
├── docs/
│   ├── assets/                           # Generated causal & parallel-trends charts
│   └── DEMO_SCRIPT.md                    # 2-minute timestamped screen-recording walkthrough
├── pipelines/
│   ├── airflow/dags/                     # Dynamic YAML DAG factory + master medallion DAG
│   ├── dbt/                              # Gold models, Trino profiles, singular leakage/PII tests
│   ├── quality/                          # Declarative YAML quality gates runner
│   └── spark/                            # Batch, Kafka streaming, DLQ replay & Iceberg compaction
├── services/
│   ├── data_generator/generate.py        # Multi-domain generator with causal DGP & chaos flags
│   ├── llm_analyst/                      # OpenAI Text-to-SQL, sqlglot guardrail, FastAPI & Streamlit UI
│   └── onboarding_api/                   # FastAPI onboarding control plane & Iceberg REST client
├── tests/                                # Unit & integration test suites
├── docker-compose.yml                    # 7-service local Lakehouse stack
├── Makefile                              # End-to-end developer workflow commands
└── pyproject.toml                        # Dependencies & ruff/pytest configuration
```

---

## Demo Recording Guide

Ready to record the 2-minute portfolio walkthrough? Follow the timestamped script in [docs/DEMO_SCRIPT.md](file:///home/matthew/projects/mini-data-lake/docs/DEMO_SCRIPT.md).

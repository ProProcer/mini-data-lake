.PHONY: up down ps logs generate onboard run-bronze-silver run-gold run-quality run-analytics benchmark gcp-sync api ui test lint run-all

PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest
DBT := .venv/bin/dbt
STREAMLIT := .venv/bin/streamlit
UVICORN := .venv/bin/uvicorn
RUFF := .venv/bin/ruff

up:
	mkdir -p pipelines/spark pipelines/airflow/dags config/datasets pipelines/quality data logs
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

generate:
	$(PYTHON) -m services.data_generator.generate --seed 42

onboard:
	$(PYTHON) -m services.onboarding_api.validate_cli config/datasets/

run-bronze-silver:
	docker exec spark spark-submit /opt/spark/work-dir/pipelines/spark/ingest_batch.py --dataset ecommerce_orders
	docker exec spark spark-submit /opt/spark/work-dir/pipelines/spark/ingest_batch.py --dataset fintech_loyalty
	docker exec spark spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark/work-dir/pipelines/spark/ingest_clickstream_stream.py

run-gold:
	$(DBT) run --profiles-dir pipelines/dbt --project-dir pipelines/dbt
	$(DBT) test --profiles-dir pipelines/dbt --project-dir pipelines/dbt

run-quality:
	$(PYTHON) pipelines/quality/run_quality_gates.py

run-analytics:
	$(PYTHON) -m analytics.causal_inference
	$(PYTHON) -m analytics.churn_model

benchmark:
	$(PYTHON) -m benchmarks.run_benchmarks

gcp-sync:
	$(PYTHON) -m cloud.gcp.sync_to_gcp

api:
	$(UVICORN) services.onboarding_api.main:app --host 0.0.0.0 --port 8000 --reload

ui:
	$(STREAMLIT) run services/llm_analyst/app.py --server.port 8501

test:
	$(PYTEST) -v

lint:
	$(RUFF) check .

run-all: up onboard generate run-bronze-silver run-gold run-quality run-analytics benchmark

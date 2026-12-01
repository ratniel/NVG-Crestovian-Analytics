.DEFAULT_GOAL := help
COMPOSE := docker compose --env-file .env -f airflow/docker-compose.yml

.PHONY: help setup setup-env run api stop logs compose-check airflow-up airflow-down airflow-bootstrap demo-prepare demo demo-live demo-verify-six test eval provider-smoke curl-triage curl-resolve

help:
	@echo "  setup             Prepare local settings and install dependencies"
	@echo "  setup-env         Fill empty local settings without replacing values"
	@echo "  run               Build and start the complete local stack"
	@echo "  api               Start the FastAPI server with live reload"
	@echo "  stop              Stop the stack and keep its data"
	@echo "  logs              Show recent service logs"
	@echo "  compose-check     Check Compose syntax without printing secrets"
	@echo "  airflow-up        Start the complete local stack"
	@echo "  airflow-down      Stop the stack and keep its data"
	@echo "  airflow-bootstrap Seed sample state and trigger runs. Requires permission."
	@echo "  demo-prepare      Check running demo services without changing them"
	@echo "  demo              Run one fresh callback-driven Airflow demo"
	@echo "                    RETRIES=0 caps retries for a fast demo run"
	@echo "  demo-live         Alias for demo"
	@echo "  demo-verify-six   Check six cases with controlled evidence and the live model"
	@echo "  test              Run the sample-data test suite"
	@echo "  eval              Run offline policy and operational stage checks"
	@echo "  provider-smoke    Run the offline provider compatibility check"
	@echo "  curl-triage       Send a sample event to POST /triage"
	@echo "  curl-resolve      Prepare a plan through POST /resolve"

setup: setup-env
	uv sync --frozen

setup-env:
	python3 scripts/setup_local_env.py

run: setup-env
	$(COMPOSE) stop airflow-scheduler
	$(COMPOSE) up --build -d --wait --wait-timeout 300

api:
	uv run uvicorn app.main:app --reload

stop:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs --tail=100 triage resolver worker airflow-scheduler

compose-check:
	$(COMPOSE) config --quiet
	$(COMPOSE) ps

airflow-up: run

airflow-down: stop

# This command changes sample data and starts new pipeline runs.
airflow-bootstrap:
	uv run --env-file .env bash -c 'cd airflow && bash ./bootstrap.sh'

demo-prepare:
	uv run --env-file .env python -m scripts.demo prepare

demo:
	uv run --env-file .env python -m scripts.demo live --scenario $(or $(SCENARIO),web_analytics) $(if $(RETRIES),--retries $(RETRIES))

demo-live: demo

demo-verify-six:
	uv run --env-file .env python -m scripts.demo live --acceptance

test:
	uv run --env-file .env pytest -v

eval:
	uv run --env-file .env python -m scripts.evaluate --offline

provider-smoke:
	uv run --env-file .env python -m scripts.provider_smoke --offline --case-id deployment-$$(date -u +%Y%m%dT%H%M%SZ)

curl-triage:
	curl --fail-with-body -s -X POST http://127.0.0.1:8000/triage \
	  -H "Content-Type: application/json" \
	  -d '{"event_id":"evt_0001","pipeline_id":"pl_crm_sync","pipeline_type":"batch_etl","timestamp":"2026-07-22T02:16:00Z","status":"failed","error_code":"SALESFORCE_TIMEOUT","retry_count":0}' \
	  | python3 -m json.tool

curl-resolve:
	curl --fail-with-body -s -X POST http://127.0.0.1:8000/resolve \
	  -H "Content-Type: application/json" \
	  -d '{"dag_id":"crm_sync","task_id":"extract_from_salesforce"}' \
	  | python3 -m json.tool

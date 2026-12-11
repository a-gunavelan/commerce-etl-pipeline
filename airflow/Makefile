SHELL := /bin/bash
AIRFLOW_COMPOSE := docker compose --env-file .env -f airflow/docker-compose.yml
COMMERCE_COMPOSE := docker compose --env-file .env -f scripts/docker-compose.yml
PYTHON := $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)

.PHONY: airflow-help airflow-secrets airflow-build airflow-db-up airflow-init \
        airflow-validate airflow-up airflow-down airflow-status airflow-logs \
        airflow-pause airflow-unpause airflow-list airflow-trigger airflow-trigger-replay \
        commerce-test commerce-e2e commerce-run commerce-bootstrap

airflow-help:
	@printf '%s\n' \
	  'airflow-secrets          Generate missing Airflow-only secrets in .env' \
	  'airflow-build            Build the Airflow 3.4.0 image' \
	  'airflow-validate         Initialize metadata DB and validate DAG imports' \
	  'airflow-up               Start source/warehouse DBs and Airflow services' \
	  'airflow-down             Stop Airflow services; preserve metadata volume' \
	  'airflow-status           Show Airflow service status' \
	  'airflow-logs             Follow Airflow service logs' \
	  'airflow-list             List DAGs known to the API server' \
	  'airflow-trigger          Trigger a normal manual DAG run' \
	  'airflow-trigger-replay   Trigger with AIRFLOW_REPLAY_FROM=<timezone-aware ISO timestamp>' \
	  'airflow-pause            Pause the daily DAG schedule' \
	  'airflow-unpause          Enable the daily DAG schedule' \
	  'commerce-bootstrap       Initialize databases and seed/validate source data' \
	  'commerce-test            Run the full test suite' \
	  'commerce-e2e             Run live idempotency and failure-recovery tests' \
	  'commerce-run             Execute the ETL CLI'

airflow-secrets:
	@$(PYTHON) airflow/bootstrap_secrets.py

airflow-build: airflow-secrets
	@mkdir -p logs/airflow airflow/plugins
	$(AIRFLOW_COMPOSE) build

airflow-db-up: airflow-secrets
	$(AIRFLOW_COMPOSE) up -d airflow-db

airflow-init: airflow-db-up
	$(AIRFLOW_COMPOSE) run --rm airflow-init

airflow-validate: airflow-build airflow-init
	$(AIRFLOW_COMPOSE) run --rm --no-deps airflow-api-server python -c "from airflow.models import DagBag; bag=DagBag(dag_folder='/opt/airflow/dags'); print('DAG IDs:', sorted(bag.dags)); print('Import errors:', bag.import_errors); assert not bag.import_errors, bag.import_errors; assert 'commerce_incremental_etl' in bag.dags"

airflow-up: airflow-build
	$(COMMERCE_COMPOSE) up -d source-db warehouse-db
	$(AIRFLOW_COMPOSE) up -d airflow-db
	$(AIRFLOW_COMPOSE) run --rm airflow-init
	$(AIRFLOW_COMPOSE) up -d airflow-api-server airflow-scheduler airflow-dag-processor airflow-triggerer
	@echo 'Airflow is running. The DAG remains PAUSED until explicitly unpaused.'
	@echo 'Open port 8080 in the Codespaces Ports panel to access the UI.'

airflow-down: airflow-secrets
	$(AIRFLOW_COMPOSE) down

# This target deliberately does not remove volumes or database contents.
airflow-status: airflow-secrets
	$(AIRFLOW_COMPOSE) ps

airflow-logs: airflow-secrets
	$(AIRFLOW_COMPOSE) logs --tail=100 -f airflow-api-server airflow-scheduler airflow-dag-processor airflow-triggerer

airflow-list: airflow-secrets
	$(AIRFLOW_COMPOSE) exec -T airflow-api-server airflow dags list

airflow-pause: airflow-secrets
	$(AIRFLOW_COMPOSE) exec -T airflow-api-server airflow dags pause commerce_incremental_etl

airflow-unpause: airflow-secrets
	$(AIRFLOW_COMPOSE) exec -T airflow-api-server airflow dags unpause commerce_incremental_etl

airflow-trigger: airflow-secrets
	$(AIRFLOW_COMPOSE) exec -T airflow-api-server airflow dags trigger commerce_incremental_etl

airflow-trigger-replay: airflow-secrets
	@test -n "$(AIRFLOW_REPLAY_FROM)" || (echo 'Set AIRFLOW_REPLAY_FROM to a timezone-aware ISO-8601 timestamp.' >&2; exit 2)
	$(AIRFLOW_COMPOSE) exec -T airflow-api-server airflow dags trigger --conf '{"replay_from":"$(AIRFLOW_REPLAY_FROM)"}' commerce_incremental_etl

commerce-bootstrap:
	bash scripts/02_data_platform.sh bootstrap

commerce-test:
	bash scripts/04_project_operations.sh test

commerce-e2e:
	bash scripts/04_project_operations.sh e2e

commerce-run:
	bash scripts/04_project_operations.sh run

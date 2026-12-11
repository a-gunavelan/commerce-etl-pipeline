#!/usr/bin/env bash
# One-time installer for the remaining production-orchestration work.
# Save at the repository root and run: bash complete_commerce_etl_project.sh
# It keeps the permanent scripts/ directory at four lifecycle shell scripts.
# It does not drop databases, remove Docker volumes, reset source data, or
# automatically unpause the scheduled Airflow DAG.

set -Eeuo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"

log()  { printf '\n[%s] %s\n' "$(date '+%H:%M:%S')" "$*"; }
fail() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

[[ -f .env ]] || {
  if [[ -f .env.example ]]; then
    cp .env.example .env
    chmod 600 .env
    echo "Created .env from .env.example. Review its database passwords."
  else
    fail "Neither .env nor .env.example exists. Run scripts/01_repository_setup.sh first."
  fi
}

for required in \
  scripts/02_data_platform.sh \
  scripts/04_project_operations.sh \
  scripts/docker-compose.yml \
  src/etl/database/connection.py \
  src/etl/pipeline/incremental_pipeline.py \
  src/etl/metadata/watermark_manager.py \
  scripts/generate_source_data.py \
  scripts/validate_source_data.py \
  requirements.txt; do
  [[ -f "$required" ]] || fail "Required project file is missing: $required. Run the four-script project setup/build first."
done

mkdir -p airflow/plugins dags .github/workflows logs/airflow scripts/sql/source scripts/sql/validation config

log "Installing safe, idempotent source temporal-integrity migration"
if [[ ! -f scripts/sql/source/002_repair_temporal_integrity.sql ]]; then
cat > scripts/sql/source/002_repair_temporal_integrity.sql <<'SQL'
-- Idempotently repair generated customer/product created_at timestamps.
-- Synthetic rows must not appear to transact before they were created.
-- All source business records are preserved; only temporal metadata changes.
BEGIN;

DO $$
DECLARE
    v_customer_updates BIGINT := 0;
    v_product_updates BIGINT := 0;
BEGIN
    UPDATE source.customers AS c
       SET created_at = first_tx.first_transaction - INTERVAL '1 microsecond',
           updated_at = GREATEST(
               clock_timestamp(),
               COALESCE(c.updated_at, '-infinity'::timestamptz) + INTERVAL '1 microsecond'
           )
      FROM (
          SELECT customer_id, MIN(order_date) AS first_transaction
            FROM source.orders
           GROUP BY customer_id
      ) AS first_tx
     WHERE c.customer_id = first_tx.customer_id
       AND c.created_at > first_tx.first_transaction;
    GET DIAGNOSTICS v_customer_updates = ROW_COUNT;

    UPDATE source.products AS p
       SET created_at = first_tx.first_transaction - INTERVAL '1 microsecond',
           updated_at = GREATEST(
               clock_timestamp(),
               COALESCE(p.updated_at, '-infinity'::timestamptz) + INTERVAL '1 microsecond'
           )
      FROM (
          SELECT oi.product_id, MIN(o.order_date) AS first_transaction
            FROM source.order_items AS oi
            JOIN source.orders AS o ON o.order_id = oi.order_id
           GROUP BY oi.product_id
      ) AS first_tx
     WHERE p.product_id = first_tx.product_id
       AND p.created_at > first_tx.first_transaction;
    GET DIAGNOSTICS v_product_updates = ROW_COUNT;

    RAISE NOTICE 'Temporal repair updated customers: %, products: %',
        v_customer_updates, v_product_updates;
END
$$;
COMMIT;
SQL
else
  echo "Preserving existing scripts/sql/source/002_repair_temporal_integrity.sql"
fi

cat > scripts/sql/validation/002_source_temporal_integrity.sql <<'SQL'
-- Fail source-quality validation if an entity appears to transact before creation.
DO $$
DECLARE
    v_customer_violations BIGINT;
    v_product_violations BIGINT;
BEGIN
    SELECT COUNT(*) INTO v_customer_violations
      FROM source.customers AS c
      JOIN (
          SELECT customer_id, MIN(order_date) AS first_transaction
            FROM source.orders GROUP BY customer_id
      ) AS f USING (customer_id)
     WHERE c.created_at > f.first_transaction;

    SELECT COUNT(*) INTO v_product_violations
      FROM source.products AS p
      JOIN (
          SELECT oi.product_id, MIN(o.order_date) AS first_transaction
            FROM source.order_items AS oi
            JOIN source.orders AS o ON o.order_id = oi.order_id
           GROUP BY oi.product_id
      ) AS f USING (product_id)
     WHERE p.created_at > f.first_transaction;

    RAISE NOTICE 'Temporal integrity: customer violations=%, product violations=%',
        v_customer_violations, v_product_violations;

    IF v_customer_violations > 0 OR v_product_violations > 0 THEN
        RAISE EXCEPTION
            'Source temporal integrity failed: customers=%, products=%',
            v_customer_violations, v_product_violations;
    END IF;
END
$$;
SQL

log "Patching data-platform bootstrap so generated data is repaired and checked after seeding"
python3 - <<'PY'
from pathlib import Path

path = Path("scripts/02_data_platform.sh")
text = path.read_text(encoding="utf-8")

helper_marker = "run_source_temporal_integrity_repair() {"
if helper_marker not in text:
    marker = 'case "$ACTION" in'
    if marker not in text:
        raise SystemExit("Could not locate action dispatch in scripts/02_data_platform.sh; no changes were made to that file.")
    helper = r'''run_source_temporal_integrity_repair() {
  local repair_sql="$SCRIPT_DIR/sql/source/002_repair_temporal_integrity.sql"
  local validation_sql="$SCRIPT_DIR/sql/validation/002_source_temporal_integrity.sql"
  [[ -f "$repair_sql" ]] || fail "Temporal repair migration is missing: $repair_sql"
  [[ -f "$validation_sql" ]] || fail "Temporal validation SQL is missing: $validation_sql"
  echo "Repairing generated customer/product event chronology..."
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$repair_sql"
  echo "Validating customer/product event chronology..."
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$validation_sql"
}

run_source_temporal_integrity_validation() {
  local validation_sql="$SCRIPT_DIR/sql/validation/002_source_temporal_integrity.sql"
  [[ -f "$validation_sql" ]] || fail "Temporal validation SQL is missing: $validation_sql"
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$validation_sql"
}

'''
    text = text.replace(marker, helper + marker, 1)

# Repaired data must be checked after the generator has inserted its rows.
seed_old = '''    "$PYTHON" scripts/generate_source_data.py
    ;;
  quality)'''
seed_new = '''    "$PYTHON" scripts/generate_source_data.py
    run_source_temporal_integrity_repair
    if [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]]; then
      "$PYTHON" scripts/validate_source_data.py
    fi
    ;;
  quality)'''
if seed_old in text:
    text = text.replace(seed_old, seed_new, 1)
elif 'run_source_temporal_integrity_repair' not in text[text.find('  seed)'):text.find('  quality)')]:
    raise SystemExit("Could not safely patch the seed action in scripts/02_data_platform.sh.")

quality_old = '''    "$PYTHON" scripts/validate_source_data.py
    ;;'''
quality_new = '''    "$PYTHON" scripts/validate_source_data.py
    run_source_temporal_integrity_validation
    ;;'''
# Patch only the quality arm, not any other validator invocation.
quality_start = text.find('  quality)')
bootstrap_start = text.find('  bootstrap)', quality_start)
if quality_start < 0 or bootstrap_start < 0:
    raise SystemExit("Could not locate quality/bootstrap actions in scripts/02_data_platform.sh.")
quality_block = text[quality_start:bootstrap_start]
if 'run_source_temporal_integrity_validation' not in quality_block:
    if quality_old not in quality_block:
        raise SystemExit("Could not safely patch the quality action in scripts/02_data_platform.sh.")
    quality_block = quality_block.replace(quality_old, quality_new, 1)
    text = text[:quality_start] + quality_block + text[bootstrap_start:]

bootstrap_start = text.find('  bootstrap)')
bootstrap_end = text.find('  *)', bootstrap_start)
bootstrap_block = text[bootstrap_start:bootstrap_end]
if 'run_source_temporal_integrity_repair' not in bootstrap_block:
    boot_old = '''    "$PYTHON" scripts/generate_source_data.py
    if [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]]; then'''
    boot_new = '''    "$PYTHON" scripts/generate_source_data.py
    run_source_temporal_integrity_repair
    if [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]]; then'''
    if boot_old not in bootstrap_block:
        raise SystemExit("Could not safely patch the bootstrap action in scripts/02_data_platform.sh.")
    bootstrap_block = bootstrap_block.replace(boot_old, boot_new, 1)
    text = text[:bootstrap_start] + bootstrap_block + text[bootstrap_end:]

path.write_text(text, encoding="utf-8")
print("Updated scripts/02_data_platform.sh: seed/bootstrap repair after generation; quality validates without mutating data.")
PY

log "Creating Airflow secret bootstrap utility"
cat > airflow/bootstrap_secrets.py <<'PY'
"""Generate local Airflow credentials in the root .env without overwriting them."""
from __future__ import annotations

import base64
import os
import re
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"


def has_nonempty_value(text: str, key: str) -> bool:
    match = re.search(rf"(?m)^[ \t]*{re.escape(key)}[ \t]*=[ \t]*(.*?)[ \t]*$", text)
    return bool(match and match.group(1).strip().strip('"').strip("'"))


def main() -> None:
    if not ENV_FILE.exists():
        raise SystemExit("Root .env is missing. Create it from .env.example first.")

    text = ENV_FILE.read_text(encoding="utf-8")
    generated = {
        "AIRFLOW_UID": str(os.getuid() if hasattr(os, "getuid") else 50000),
        "AIRFLOW_META_PASSWORD": secrets.token_hex(32),
        "AIRFLOW_ADMIN_USERNAME": "etl_admin",
        "AIRFLOW_ADMIN_EMAIL": "etl-admin@example.local",
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(32),
        "AIRFLOW_ADMIN_FIRSTNAME": "ETL",
        "AIRFLOW_ADMIN_LASTNAME": "Administrator",
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "AIRFLOW_JWT_SECRET": secrets.token_urlsafe(64),
        "AIRFLOW_API_SECRET_KEY": secrets.token_urlsafe(48),
    }

    additions: list[str] = []
    for key, value in generated.items():
        if not has_nonempty_value(text, key):
            # Replace an empty assignment if one exists; otherwise append.
            pattern = rf"(?m)^[ \t]*{re.escape(key)}[ \t]*=[ \t]*.*$"
            if re.search(pattern, text):
                text = re.sub(pattern, f"{key}={value}", text, count=1)
            else:
                if text and not text.endswith("\n"):
                    text += "\n"
                text += f"{key}={value}\n"
            additions.append(key)

    ENV_FILE.write_text(text, encoding="utf-8")
    ENV_FILE.chmod(0o600)
    print("Generated missing Airflow settings: " + (", ".join(additions) if additions else "none; existing values preserved"))
    print("Root .env permissions set to 0600. Do not commit or share this file.")


if __name__ == "__main__":
    main()
PY

log "Creating Airflow 3.4 image and runtime dependencies"
cat > airflow/requirements.txt <<'REQ'
# Airflow provider used for the configured database-backed login manager.
apache-airflow-providers-fab
REQ

cat > airflow/Dockerfile <<'DOCKER'
# Airflow 3.4.0 supports Python 3.14 and PostgreSQL 16 for its metadata DB.
# Keep Airflow and provider dependency resolution under the official constraints.
FROM apache/airflow:3.4.0-python3.14

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.14

COPY requirements.txt /tmp/etl-requirements.txt
COPY airflow/requirements.txt /tmp/airflow-requirements.txt

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/airflow-requirements.txt \
    -r /tmp/etl-requirements.txt

ENV PYTHONPATH="/opt/etl/src"
ENV TZ="Asia/Kolkata"
DOCKER

log "Creating Airflow Docker Compose deployment"
cat > airflow/docker-compose.yml <<'YAML'
name: commerce-airflow

x-airflow-common: &airflow-common
  build:
    context: ..
    dockerfile: airflow/Dockerfile
  image: commerce-airflow:3.4.0-python3.14
  env_file:
    - ../.env
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__CORE__AUTH_MANAGER: airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager
    AIRFLOW__CORE__FERNET_KEY: "${AIRFLOW_FERNET_KEY:?Run make airflow-secrets first}"
    AIRFLOW__CORE__LOAD_EXAMPLES: "False"
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "True"
    AIRFLOW__CORE__DEFAULT_TIMEZONE: Asia/Kolkata
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg://airflow:${AIRFLOW_META_PASSWORD:?Run make airflow-secrets first}@airflow-db:5432/airflow
    AIRFLOW__API__SECRET_KEY: "${AIRFLOW_API_SECRET_KEY:?Run make airflow-secrets first}"
    AIRFLOW__API_AUTH__JWT_SECRET: "${AIRFLOW_JWT_SECRET:?Run make airflow-secrets first}"
    AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: "True"
    AIRFLOW__LOGGING__LOGGING_LEVEL: INFO
    AIRFLOW_ADMIN_USERNAME: "${AIRFLOW_ADMIN_USERNAME:-etl_admin}"
    AIRFLOW_ADMIN_EMAIL: "${AIRFLOW_ADMIN_EMAIL:-etl-admin@example.local}"
    AIRFLOW_ADMIN_PASSWORD: "${AIRFLOW_ADMIN_PASSWORD:?Run make airflow-secrets first}"
    AIRFLOW_ADMIN_FIRSTNAME: "${AIRFLOW_ADMIN_FIRSTNAME:-ETL}"
    AIRFLOW_ADMIN_LASTNAME: "${AIRFLOW_ADMIN_LASTNAME:-Administrator}"
    AIRFLOW_ALERT_WEBHOOK_URL: "${AIRFLOW_ALERT_WEBHOOK_URL:-}"
    ETL_BATCH_SIZE: "${ETL_BATCH_SIZE:-1000}"
    ETL_OVERLAP_SECONDS: "${ETL_OVERLAP_SECONDS:-300}"
    PYTHONPATH: /opt/etl/src
    TZ: Asia/Kolkata
    # The ETL databases publish ports 5433/5434 on the Codespaces host.
    SOURCE_DB_HOST: host.docker.internal
    SOURCE_DB_PORT: "${SOURCE_DB_PORT:-5433}"
    WAREHOUSE_DB_HOST: host.docker.internal
    WAREHOUSE_DB_PORT: "${WAREHOUSE_DB_PORT:-5434}"
  extra_hosts:
    - "host.docker.internal:host-gateway"
  volumes:
    - ../dags:/opt/airflow/dags:ro
    - ../src:/opt/etl/src:ro
    - ../config:/opt/etl/config:ro
    - ../logs/airflow:/opt/airflow/logs
    - ./plugins:/opt/airflow/plugins:ro
  user: "${AIRFLOW_UID:-50000}:0"
  restart: unless-stopped
  depends_on:
    airflow-db:
      condition: service_healthy

services:
  airflow-db:
    image: postgres:16
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: "${AIRFLOW_META_PASSWORD:?Run make airflow-secrets first}"
      POSTGRES_DB: airflow
    volumes:
      - airflow_db_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U airflow -d airflow"]
      interval: 10s
      timeout: 5s
      retries: 20
    restart: unless-stopped

  airflow-init:
    <<: *airflow-common
    restart: "no"
    entrypoint: /bin/bash
    command:
      - -c
      - |
        set -euo pipefail
        airflow db migrate
        if airflow users list | grep -Fq "$${AIRFLOW_ADMIN_USERNAME}"; then
          echo "Airflow administrator already exists; keeping the existing account."
        else
          airflow users create \
            --username "$${AIRFLOW_ADMIN_USERNAME}" \
            --firstname "$${AIRFLOW_ADMIN_FIRSTNAME}" \
            --lastname "$${AIRFLOW_ADMIN_LASTNAME}" \
            --role Admin \
            --email "$${AIRFLOW_ADMIN_EMAIL}" \
            --password "$${AIRFLOW_ADMIN_PASSWORD}"
        fi

  airflow-api-server:
    <<: *airflow-common
    command: api-server
    ports:
      - "${AIRFLOW_HOST_PORT:-8080}:8080"
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8080/api/v2/monitor/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    depends_on:
      airflow-db:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    depends_on:
      airflow-db:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

  airflow-dag-processor:
    <<: *airflow-common
    command: dag-processor
    depends_on:
      airflow-db:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

  airflow-triggerer:
    <<: *airflow-common
    command: triggerer
    depends_on:
      airflow-db:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully

volumes:
  airflow_db_data:
YAML

log "Creating Airflow 3 TaskFlow DAG"
cat > dags/commerce_etl_dag.py <<'PY'
"""Daily Airflow orchestration for the Commerce incremental ETL pipeline."""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from airflow.exceptions import AirflowException
from airflow.sdk import dag, get_current_context, task

LOGGER = logging.getLogger(__name__)
LOCAL_TZ = ZoneInfo("Asia/Kolkata")
ALLOWED_ENTITIES = {"all", "customers", "products", "orders", "order_items"}


def _notify_failure(context: dict[str, Any]) -> None:
    """Log task failure and optionally send a JSON notification to a webhook."""
    dag_run = context.get("dag_run")
    task_instance = context.get("task_instance")
    exception = context.get("exception")
    payload = {
        "event": "airflow_task_failure",
        "dag_id": getattr(getattr(dag_run, "dag", None), "dag_id", "commerce_incremental_etl"),
        "run_id": getattr(dag_run, "run_id", None),
        "task_id": getattr(task_instance, "task_id", None),
        "try_number": getattr(task_instance, "try_number", None),
        "log_url": getattr(task_instance, "log_url", None),
        "exception": str(exception) if exception else None,
    }
    LOGGER.error("Commerce ETL task failure: %s", payload)

    webhook_url = os.getenv("AIRFLOW_ALERT_WEBHOOK_URL")
    if not webhook_url:
        return

    request = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            LOGGER.info("Failure webhook returned HTTP %s", response.status)
    except (urllib.error.URLError, TimeoutError):
        # Alert delivery must not hide the original ETL task failure.
        LOGGER.exception("Could not deliver the optional Airflow failure notification")


def _parse_replay_from(value: Any) -> datetime | None:
    """Parse a timezone-aware ISO-8601 replay cursor from DAG run config."""
    if value in (None, ""):
        return None
    if not isinstance(value, str):
        raise AirflowException("replay_from must be a timezone-aware ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AirflowException("replay_from must be ISO-8601, e.g. 2026-01-01T00:00:00+00:00") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise AirflowException("replay_from must include a timezone offset")
    return parsed


@dag(
    dag_id="commerce_incremental_etl",
    description="Incrementally extract, stage, transform, reconcile and checkpoint e-commerce data.",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=3),
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
        "on_failure_callback": _notify_failure,
    },
    tags=["commerce", "postgresql", "incremental-etl", "warehouse"],
    doc_md="""
    ## Commerce incremental ETL

    Scheduled daily at **02:00 Asia/Kolkata**. The ETL application's own
    warehouse watermarks determine extraction windows; Airflow's logical date
    does not independently advance a watermark. One active DAG run is allowed.

    A manual run may pass an optional configuration such as:

    ```json
    {"entity": "all", "replay_from": "2026-01-01T00:00:00+00:00"}
    ```

    `replay_from` must include a timezone offset. Review replay scope and target
    idempotency before requesting a large historical reprocessing run.
    """,
)
def commerce_incremental_etl():
    @task(execution_timeout=timedelta(minutes=5))
    def preflight_database_connections() -> dict[str, str]:
        """Fail early if source or warehouse PostgreSQL is unreachable."""
        from etl.database.connection import get_db_connection

        result: dict[str, str] = {}
        for database in ("source", "warehouse"):
            with get_db_connection(database) as connection:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT current_database()")
                    result[database] = cursor.fetchone()[0]
        LOGGER.info("Database preflight passed: %s", result)
        return result

    @task(execution_timeout=timedelta(hours=2))
    def execute_incremental_pipeline(database_check: dict[str, str]) -> dict[str, Any]:
        """Call the exact same tested Python entry point used by the CLI."""
        if set(database_check) != {"source", "warehouse"}:
            raise AirflowException("Database preflight did not validate both commerce databases")

        from etl.pipeline.incremental_pipeline import run_pipeline

        context = get_current_context()
        dag_run = context.get("dag_run")
        run_config = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
        entity = run_config.get("entity", "all")
        if entity not in ALLOWED_ENTITIES:
            raise AirflowException(f"Unsupported entity {entity!r}; allowed values: {sorted(ALLOWED_ENTITIES)}")

        replay_from = _parse_replay_from(run_config.get("replay_from"))
        try:
            batch_size = int(os.getenv("ETL_BATCH_SIZE", "1000"))
            overlap_seconds = int(os.getenv("ETL_OVERLAP_SECONDS", "300"))
        except ValueError as exc:
            raise AirflowException("ETL_BATCH_SIZE and ETL_OVERLAP_SECONDS must be integers") from exc
        if batch_size <= 0 or overlap_seconds < 0:
            raise AirflowException("ETL_BATCH_SIZE must be positive and ETL_OVERLAP_SECONDS non-negative")

        result = run_pipeline(
            entity=entity,
            batch_size=batch_size,
            overlap_seconds=overlap_seconds,
            replay_from=replay_from,
        )
        if not isinstance(result, dict):
            raise AirflowException(f"ETL pipeline returned unexpected result type: {type(result).__name__}")
        if str(result.get("status", "")).upper() != "SUCCESS":
            raise AirflowException(f"ETL pipeline did not report SUCCESS: {result}")

        checks = result.get("quality_checks", {})
        failures = {name: value for name, value in checks.items() if isinstance(value, (int, float)) and value != 0}
        if failures:
            raise AirflowException(f"ETL quality checks reported failures: {failures}")

        # Keep XCom small and JSON-compatible: only run summary data is returned.
        payload = json.loads(json.dumps(result, default=str))
        LOGGER.info("ETL result: %s", payload)
        return payload

    @task(execution_timeout=timedelta(minutes=5))
    def verify_durable_success(pipeline_result: dict[str, Any]) -> dict[str, Any]:
        """Confirm the same run ID is committed as SUCCESS in warehouse audit."""
        from etl.database.connection import get_db_connection

        run_id = pipeline_result.get("run_id")
        if not run_id:
            raise AirflowException("ETL result did not include run_id")

        with get_db_connection("warehouse") as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT status, rows_extracted, rows_loaded, error_message
                    FROM audit.etl_run_history
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                row = cursor.fetchone()

        if row is None:
            raise AirflowException(f"ETL run {run_id} was not found in audit.etl_run_history")
        status, rows_extracted, rows_loaded, error_message = row
        if status != "SUCCESS":
            raise AirflowException(f"Warehouse audit status is {status}; error={error_message!r}")

        verified = {
            "run_id": str(run_id),
            "status": status,
            "rows_extracted": rows_extracted,
            "rows_loaded": rows_loaded,
        }
        LOGGER.info("Durable ETL audit verification passed: %s", verified)
        return verified

    preflight = preflight_database_connections()
    pipeline_result = execute_incremental_pipeline(preflight)
    verify_durable_success(pipeline_result)


commerce_incremental_etl()
PY

log "Updating the canonical ETL builder so later rebuilds preserve production Airflow assets"
python3 - <<'PYBUILDER'
from pathlib import Path

builder = Path("scripts/03_build_etl_application.sh")
text = builder.read_text(encoding="utf-8")


def guard_generated_file(text: str, target: str, opener: str, terminator: str) -> str:
    original = f"cat > {target} <<'{opener}'"
    guarded = f"if [[ ! -f {target} ]]; then\n{original}"
    if guarded in text:
        return text
    if original not in text:
        raise SystemExit(f"Expected generated-file block was not found in {builder}: {target}")
    start = text.index(original)
    end_token = f"\n{terminator}\n"
    end = text.find(end_token, start)
    if end < 0:
        raise SystemExit(f"Could not find heredoc terminator {terminator} for {target}")
    block_end = end + len(end_token)
    replacement = f"if [[ ! -f {target} ]]; then\n" + text[start:block_end] + "fi\n"
    return text[:start] + replacement + text[block_end:]

# The builder may create baseline assets on a new checkout, but it must not
# overwrite the fully configured production versions after this installer runs.
text = guard_generated_file(text, ".github/workflows/ci.yml", "YAML", "YAML")
text = guard_generated_file(text, "dags/commerce_etl_dag.py", "PYTHON", "PYTHON")
builder.write_text(text, encoding="utf-8")
print("scripts/03_build_etl_application.sh now preserves the production CI workflow and Airflow DAG on future rebuilds.")
PYBUILDER

log "Creating Airflow Makefile targets without replacing existing project targets"
cat > airflow/Makefile <<'MAKE'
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
	$(AIRFLOW_COMPOSE) run --rm --no-deps airflow-api-server python -c "from airflow.models import DagBag; bag=DagBag(dag_folder='/opt/airflow/dags', include_examples=False); print('DAG IDs:', sorted(bag.dags)); print('Import errors:', bag.import_errors); assert not bag.import_errors, bag.import_errors; assert 'commerce_incremental_etl' in bag.dags"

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
MAKE

if [[ ! -f Makefile ]]; then
  printf '%s\n' 'include airflow/Makefile' > Makefile
elif ! grep -Fq 'include airflow/Makefile' Makefile; then
  printf '\n%s\n' 'include airflow/Makefile' >> Makefile
fi

log "Creating Docker build exclusions and preserving generated files"
cat > .dockerignore <<'IGNORE'
.git
.github
.venv
**/__pycache__
**/*.py[cod]
.pytest_cache
.mypy_cache
.ruff_cache
.env
.env.*
!.env.example
logs
 data
IGNORE
# Remove the accidental leading space in the data ignore pattern if this file
# is later edited by a text editor; Docker accepts it as a path but we keep it tidy.
sed -i 's/^ data$/data/' .dockerignore

for pattern in \
  '.env' \
  '.venv/' \
  '__pycache__/' \
  '*.py[cod]' \
  '.pytest_cache/' \
  'logs/airflow/' \
  'airflow/config/' \
  'airflow/.cache/'; do
  grep -Fqx "$pattern" .gitignore 2>/dev/null || printf '%s\n' "$pattern" >> .gitignore
done
: > airflow/plugins/.gitkeep
: > logs/airflow/.gitkeep

log "Ensuring the existing operations script exposes the live E2E command"
python3 - <<'PYOPS'
from pathlib import Path
p = Path("scripts/04_project_operations.sh")
t = p.read_text(encoding="utf-8")
if "  e2e)" not in t:
    marker = "  run)\n"
    if marker not in t:
        raise SystemExit("Could not locate the run action in scripts/04_project_operations.sh; cannot add the E2E command safely.")
    block = """  e2e)
    require_python
    export PYTHONPATH=\"$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}\"
    RUN_ETL_E2E=1 \"$PYTHON\" -m pytest tests/integration/test_incremental_pipeline.py -v
    ;;
"""
    t = t.replace(marker, block + marker, 1)
    t = t.replace("#           unit | integration | test | all | run\n", "#           unit | integration | test | all | run | e2e\n", 1)
    p.write_text(t, encoding="utf-8")
    print("Added scripts/04_project_operations.sh e2e command.")
else:
    print("scripts/04_project_operations.sh already has the e2e command.")
PYOPS

log "Creating GitHub Actions CI for ETL, PostgreSQL integration, E2E and DAG parsing"
cat > .github/workflows/ci.yml <<'YAML'
name: commerce-etl-ci

on:
  push:
    branches: [main, master]
  pull_request:
  workflow_dispatch:

permissions:
  contents: read

concurrency:
  group: commerce-etl-ci-${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

jobs:
  etl-tests:
    name: ETL unit, PostgreSQL and recovery tests
    runs-on: ubuntu-latest
    timeout-minutes: 45
    steps:
      - name: Check out repository
        uses: actions/checkout@v7

      - name: Set up Python
        uses: actions/setup-python@v7
        with:
          python-version: "3.14"
          cache: pip
          cache-dependency-path: |
            requirements.txt
            requirements-dev.txt

      - name: Install ETL dependencies
        run: |
          python -m venv .venv
          .venv/bin/python -m pip install --upgrade pip
          .venv/bin/python -m pip install -r requirements-dev.txt

      - name: Create isolated CI environment
        run: cp .env.example .env

      - name: Bootstrap PostgreSQL and synthetic source data
        run: bash scripts/02_data_platform.sh bootstrap

      - name: Compile Python modules
        run: PYTHONPATH=src .venv/bin/python -m compileall -q src tests dags airflow

      - name: Run full test suite
        run: bash scripts/04_project_operations.sh test

      - name: Run live end-to-end idempotency and recovery tests
        run: bash scripts/04_project_operations.sh e2e

      - name: Stop CI databases and remove CI-only volumes
        if: always()
        run: |
          if [[ -f .env ]]; then
            docker compose --env-file .env -f scripts/docker-compose.yml down -v
          fi

  airflow-dag-validation:
    name: Airflow image build and DAG import validation
    runs-on: ubuntu-latest
    timeout-minutes: 45
    steps:
      - name: Check out repository
        uses: actions/checkout@v7

      - name: Set up Python
        uses: actions/setup-python@v7
        with:
          python-version: "3.14"

      - name: Create isolated Airflow environment
        run: |
          cp .env.example .env
          python airflow/bootstrap_secrets.py

      - name: Build Airflow image and validate DAG imports
        run: make airflow-validate

      - name: Stop Airflow validation services and remove CI-only volume
        if: always()
        run: |
          docker compose --env-file .env -f airflow/docker-compose.yml down -v
YAML

log "Updating README with the final operational instructions"
python3 - <<'PY'
from pathlib import Path

readme = Path("README.md")
if not readme.exists():
    raise SystemExit("README.md is missing; refusing to create a separate documentation file.")
start = "<!-- BEGIN PRODUCTION ORCHESTRATION -->"
end = "<!-- END PRODUCTION ORCHESTRATION -->"
block = r'''<!-- BEGIN PRODUCTION ORCHESTRATION -->

## Production orchestration and repository completion

### Airflow deployment

The project uses Apache Airflow 3.4.0 with Python 3.14, a PostgreSQL 16 metadata database, the LocalExecutor, and the FAB authentication manager. The daily DAG is `commerce_incremental_etl`, scheduled for 02:00 Asia/Kolkata with catchup disabled, one active DAG run, a three-hour timeout, and two retries with exponential backoff. It calls the same `etl.pipeline.incremental_pipeline.run_pipeline` function used by the command-line runner; the DAG does not duplicate ETL business logic.

The workflow performs source/warehouse connection preflight, runs the ETL, checks returned quality results, and confirms the matching run ID is durably recorded as `SUCCESS` in `audit.etl_run_history`. Optional failure notifications can be enabled with `AIRFLOW_ALERT_WEBHOOK_URL`. The DAG is created paused and must be reviewed before unpausing.

Airflow runs in a separate Docker Compose project and has its own metadata database volume. It connects to the existing source and warehouse PostgreSQL containers via `host.docker.internal` and their published host ports. Stopping Airflow does not stop or reset the commerce databases. Codespaces is a development environment and may stop when idle; a truly always-on daily schedule requires moving this Compose deployment to an always-on Linux/cloud host.

### Airflow commands

```bash
make airflow-help
make airflow-validate
make airflow-up
make airflow-status
make airflow-list
```

Open forwarded port 8080 in Codespaces to access the Airflow UI. Use the generated local administrator credentials stored in `.env`; never commit or share `.env`. After reviewing the DAG and confirming database access, enable its schedule with `make airflow-unpause`. Stop scheduled runs with `make airflow-pause`. Stop only Airflow services, retaining its metadata volume, with `make airflow-down`.

A normal manual run can be triggered with `make airflow-trigger`. A controlled replay can be requested with `make airflow-trigger-replay AIRFLOW_REPLAY_FROM=2026-01-01T00:00:00+00:00`. The replay timestamp must include a timezone offset.

### Temporal source-data integrity

The data-platform bootstrap now runs an idempotent source repair after synthetic data generation. For this synthetic dataset, customer and product `created_at` values are moved to one microsecond before the earliest related order when a generated transaction would otherwise predate entity creation. `updated_at` is advanced so the correction is visible to incremental extraction. A separate SQL quality gate fails if this chronology is violated. This is a synthetic-data consistency rule, not a general production rule for real businesses; for production source systems, the source's authoritative customer/product lifecycle timestamps must be preserved and data-quality exceptions investigated rather than silently rewritten.

### GitHub Actions CI

`.github/workflows/ci.yml` runs unit tests, bootstraps isolated PostgreSQL source and warehouse services, runs integration and end-to-end recovery tests, builds the Airflow image, and validates DAG imports. CI uses ephemeral test databases and removes their volumes after the job. It does not access the developer's Codespaces database or `.env`.

### Four-script lifecycle policy

The repository continues to use exactly four permanent project shell scripts:

1. `scripts/01_repository_setup.sh` — repository and Python environment setup.
2. `scripts/02_data_platform.sh` — database lifecycle, SQL migrations, source seeding, temporal repair and source-quality validation.
3. `scripts/03_build_etl_application.sh` — ETL application, warehouse model, loaders, quality checks and tests.
4. `scripts/04_project_operations.sh` — test, database, quality and ETL run commands.

Airflow configuration is kept in `airflow/`, its workflow in `dags/`, the root `Makefile` includes `airflow/Makefile`, and CI lives in `.github/workflows/`. The one-time installer used to create these files can be removed after successful execution; it is not a fifth lifecycle script.

### Readiness and deployment limitations

A successful build or DAG import check does not, by itself, prove a production deployment. Before describing the system as production-ready, verify: (1) `make airflow-validate` passes; (2) Airflow services reach healthy/running state; (3) a manually triggered DAG run completes with a matching `SUCCESS` warehouse audit row; (4) a second scheduled/manual execution remains idempotent; (5) a deliberate failure is retried without advancing watermarks incorrectly; and (6) GitHub Actions passes on the repository's default branch. Codespaces stopping when idle prevents it from serving as an always-on scheduler host.

Official references: [Apache Airflow 3.4.0 release notes](https://airflow.apache.org/docs/apache-airflow/3.4.0/release_notes.html), [Airflow supported Python and metadata database versions](https://airflow.apache.org/docs/apache-airflow/3.4.0/installation/prerequisites.html), [Airflow Docker Compose deployment](https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/docker-compose/index.html), and [Airflow FAB authentication manager](https://airflow.apache.org/docs/apache-airflow-providers-fab/stable/auth-manager/webserver-authentication.html).
<!-- END PRODUCTION ORCHESTRATION -->'''
text = readme.read_text(encoding="utf-8")
if start in text and end in text:
    before, rest = text.split(start, 1)
    _, after = rest.split(end, 1)
    text = before.rstrip() + "\n\n" + block + after
else:
    text = text.rstrip() + "\n\n" + block + "\n"
readme.write_text(text, encoding="utf-8")
print("README production orchestration section installed/updated.")
PY

log "Validating the generated files"
bash -n scripts/02_data_platform.sh
bash -n scripts/04_project_operations.sh
python3 -m py_compile airflow/bootstrap_secrets.py dags/commerce_etl_dag.py
python3 - <<'PY'
from pathlib import Path
import yaml
for name in ("airflow/docker-compose.yml", ".github/workflows/ci.yml"):
    with Path(name).open(encoding="utf-8") as f:
        yaml.safe_load(f)
    print(f"YAML syntax OK: {name}")
PY

if command -v make >/dev/null 2>&1; then
  make -n airflow-help >/dev/null
  echo "Makefile targets parse successfully."
fi

if command -v docker >/dev/null 2>&1; then
  docker compose --env-file .env -f airflow/docker-compose.yml config --quiet
  echo "Airflow Docker Compose configuration validates."
else
  echo "Docker is unavailable here; skipped Docker Compose config validation."
fi

if [[ -x .venv/bin/python ]] && .venv/bin/python -m pytest --version >/dev/null 2>&1; then
  log "Running the complete existing ETL test suite"
  bash scripts/04_project_operations.sh test
  if grep -q '  e2e)' scripts/04_project_operations.sh; then
    log "Running live database idempotency and failure-recovery tests"
    bash scripts/04_project_operations.sh e2e
  fi
  log "Running source temporal-integrity quality validation"
  bash scripts/02_data_platform.sh quality
else
  echo "Skipped ETL tests: .venv/bin/python with pytest is not available."
fi

AUTO_DEPLOY_AIRFLOW="${AUTO_DEPLOY_AIRFLOW:-1}"
if [[ "$AUTO_DEPLOY_AIRFLOW" == "1" ]] && command -v docker >/dev/null 2>&1 && command -v make >/dev/null 2>&1; then
  log "Generating missing local Airflow credentials"
  python3 airflow/bootstrap_secrets.py
  log "Building Airflow and validating the DAG with the real Airflow runtime"
  make airflow-validate
  log "Starting Airflow services; DAG schedule remains PAUSED"
  make airflow-up
  make airflow-status
elif [[ "$AUTO_DEPLOY_AIRFLOW" == "0" ]]; then
  echo "Airflow deployment skipped by AUTO_DEPLOY_AIRFLOW=0. Run make airflow-validate, then make airflow-up."
else
  echo "Docker or make is unavailable; Airflow files were installed but runtime deployment was skipped."
fi

cat <<'DONE'

============================================================
 COMMERCE ETL ORCHESTRATION INSTALLATION COMPLETED
============================================================
Created/updated:
  airflow/Dockerfile
  airflow/docker-compose.yml
  airflow/requirements.txt
  airflow/bootstrap_secrets.py
  airflow/Makefile
  airflow/plugins/.gitkeep
  dags/commerce_etl_dag.py
  .github/workflows/ci.yml
  .dockerignore
  scripts/sql/source/002_repair_temporal_integrity.sql
  scripts/sql/validation/002_source_temporal_integrity.sql
  scripts/02_data_platform.sh (post-seed repair + temporal quality gate)
  Makefile (includes airflow/Makefile)
  README.md (production orchestration and operating guide)

No fifth permanent shell script was added under scripts/.
No database was dropped and no Docker volume was removed.
The Airflow DAG is created PAUSED; it is not automatically unpaused.

NEXT COMMANDS (Airflow is already built, validated and started if Docker was available):
  1. Check service state:
       make airflow-status
  2. Open Codespaces forwarded port 8080 and log into Airflow.
  3. Review the DAG and credentials. The schedule is still PAUSED.
  4. After review, enable the daily schedule:
       make airflow-unpause
  5. Trigger one manual run and inspect its warehouse audit:
       make airflow-trigger

To install files and run tests without building/starting Airflow:
  AUTO_DEPLOY_AIRFLOW=0 bash complete_commerce_etl_project.sh

CI runs on pushes and pull requests after this installer is committed.
The Codespace is not an always-on scheduler host; deploy Airflow on an
always-on server/cloud environment for guaranteed unattended daily runs.
============================================================
DONE
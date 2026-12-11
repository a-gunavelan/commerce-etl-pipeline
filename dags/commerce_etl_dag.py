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

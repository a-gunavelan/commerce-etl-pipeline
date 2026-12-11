"""Airflow 3 TaskFlow DAG; safely importable in non-Airflow dev/test envs."""
from __future__ import annotations

import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC = str(PROJECT_ROOT / "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

try:
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2 compatibility; no-Airflow environments stay import-safe.
    try:
        from airflow.decorators import dag, task
    except ImportError:  # pragma: no cover - exercised only outside Airflow
        dag = None
        task = None


def _notify_failure(context):
    """Optionally post a failure notification to a configured webhook."""
    webhook = os.getenv("ETL_ALERT_WEBHOOK_URL")
    dag_run = context.get("dag_run")
    message = {
        "text": "Commerce incremental ETL failed",
        "dag_id": getattr(getattr(dag_run, "dag", None), "dag_id", "commerce_incremental_etl"),
        "run_id": getattr(dag_run, "run_id", None),
        "task_id": getattr(context.get("task_instance"), "task_id", None),
    }
    if not webhook:
        logging.getLogger(__name__).error("ETL failure callback invoked; ETL_ALERT_WEBHOOK_URL is not configured: %s", message)
        return
    request = urllib.request.Request(
        webhook,
        data=json.dumps(message).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        response.read()


if dag is not None:
    @dag(
        dag_id="commerce_incremental_etl",
        schedule="0 * * * *",
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
        on_failure_callback=_notify_failure,
        tags=["commerce", "etl", "postgresql"],
    )
    def commerce_incremental_etl():
        @task
        def run_incremental_pipeline():
            from etl.pipeline.incremental_pipeline import run_pipeline
            try:
                from airflow.sdk import get_current_context
            except ImportError:
                from airflow.operators.python import get_current_context
            context = get_current_context()
            dag_run = context.get("dag_run")
            conf = getattr(dag_run, "conf", None) or {}
            replay_value = conf.get("replay_from")
            replay_from = datetime.fromisoformat(replay_value.replace("Z", "+00:00")) if replay_value else None
            if replay_from is not None and (replay_from.tzinfo is None or replay_from.utcoffset() is None):
                raise ValueError("DAG run conf replay_from must include a timezone offset")
            return run_pipeline(entity="all", replay_from=replay_from)

        run_incremental_pipeline()

    commerce_incremental_etl_dag = commerce_incremental_etl()

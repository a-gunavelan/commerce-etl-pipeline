"""Opt-in live database test. Run after data-platform bootstrap and migrations."""
import os
import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_ETL_E2E") != "1", reason="set RUN_ETL_E2E=1 to run live ETL checks")


def _snapshot():
    from etl.database.connection import get_db_connection
    with get_db_connection("warehouse") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT (SELECT COUNT(*) FROM warehouse.dim_customers), (SELECT COUNT(*) FROM warehouse.dim_products), (SELECT COUNT(*) FROM warehouse.fact_order_items)")
            return cursor.fetchone()


def test_full_pipeline_is_idempotent_on_repeat_run():
    from etl.pipeline.incremental_pipeline import run_pipeline
    first = run_pipeline()
    before = _snapshot()
    second = run_pipeline()
    after = _snapshot()
    assert first["status"] == second["status"] == "SUCCESS"
    assert before == after


def test_failed_quality_gate_rolls_back_watermarks_and_retry_succeeds(monkeypatch):
    from uuid import uuid4
    from etl.database.connection import get_db_connection
    from etl.pipeline.incremental_pipeline import IncrementalPipeline

    with get_db_connection("warehouse") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT source_table, last_successful_updated_at, last_successful_pk FROM audit.etl_watermarks ORDER BY source_table")
            before = cursor.fetchall()

    failed_run_id = uuid4()
    pipeline = IncrementalPipeline()
    def force_quality_failure(connection):
        raise RuntimeError("intentional integration-test quality failure")
    monkeypatch.setattr(pipeline.quality, "run", force_quality_failure)

    with pytest.raises(RuntimeError, match="intentional integration-test quality failure"):
        pipeline.run(run_id=failed_run_id)

    with get_db_connection("warehouse") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT source_table, last_successful_updated_at, last_successful_pk FROM audit.etl_watermarks ORDER BY source_table")
            after = cursor.fetchall()
            cursor.execute("SELECT status FROM audit.etl_run_history WHERE run_id=%s", (failed_run_id,))
            failed_status = cursor.fetchone()[0]

    assert before == after
    assert failed_status == "FAILED"
    retry_result = IncrementalPipeline().run()
    assert retry_result["status"] == "SUCCESS"

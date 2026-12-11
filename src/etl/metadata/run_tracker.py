"""ETL run lifecycle persistence in audit.etl_run_history."""
from typing import Any
from uuid import UUID


class RunTracker:
    def start(self, connection: Any, run_id: UUID, pipeline_name: str = "commerce_incremental_etl") -> None:
        with connection.cursor() as cursor:
            cursor.execute("""
                INSERT INTO audit.etl_run_history
                  (run_id, pipeline_name, started_at, status, rows_extracted, rows_loaded)
                VALUES (%s, %s, NOW(), 'RUNNING', 0, 0)
            """, (run_id, pipeline_name))

    def succeed(self, connection: Any, run_id: UUID, rows_extracted: int, rows_loaded: int) -> None:
        with connection.cursor() as cursor:
            cursor.execute("""
                UPDATE audit.etl_run_history
                   SET completed_at=NOW(), status='SUCCESS',
                       rows_extracted=%s, rows_loaded=%s, error_message=NULL
                 WHERE run_id=%s AND status='RUNNING'
            """, (rows_extracted, rows_loaded, run_id))
            if cursor.rowcount != 1:
                raise RuntimeError(f"Could not mark ETL run {run_id} as successful")

    def fail(self, connection: Any, run_id: UUID, rows_extracted: int, error_message: str) -> None:
        with connection.cursor() as cursor:
            cursor.execute("""
                UPDATE audit.etl_run_history
                   SET completed_at=NOW(), status='FAILED',
                       rows_extracted=%s, error_message=%s
                 WHERE run_id=%s AND status='RUNNING'
            """, (rows_extracted, error_message[:4000], run_id))

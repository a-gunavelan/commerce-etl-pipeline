"""Transactional management of per-entity incremental ETL watermarks.

Extraction uses a configurable timestamp overlap to replay recent changes.
The downstream staging/warehouse load must therefore be idempotent. Watermark
advancement is deliberately performed on the caller's warehouse connection
and never commits; callers must advance it in the same transaction as the
corresponding successful warehouse load.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID


@dataclass(frozen=True)
class Watermark:
    """Persisted extraction checkpoint for one source entity."""

    source_table: str
    primary_key_column: str
    last_successful_updated_at: datetime
    last_successful_pk: int
    last_successful_run_id: UUID | None


class WatermarkManager:
    """Read and safely advance watermarks stored in the warehouse database."""

    def __init__(self, overlap_seconds: int = 300) -> None:
        if isinstance(overlap_seconds, bool) or not isinstance(overlap_seconds, int):
            raise TypeError("overlap_seconds must be an integer")
        if overlap_seconds < 0:
            raise ValueError("overlap_seconds cannot be negative")
        self.overlap = timedelta(seconds=overlap_seconds)

    @staticmethod
    def _require_timezone_aware(value: datetime, field_name: str) -> None:
        if not isinstance(value, datetime):
            raise TypeError(f"{field_name} must be a datetime")
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must be timezone-aware")

    def get_watermark(self, connection: Any, source_table: str) -> Watermark:
        """Fetch an entity watermark using the supplied warehouse connection."""
        if not source_table or not isinstance(source_table, str):
            raise ValueError("source_table must be a non-empty string")

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    source_table,
                    primary_key_column,
                    last_successful_updated_at,
                    last_successful_pk,
                    last_successful_run_id
                FROM audit.etl_watermarks
                WHERE source_table = %s
                """,
                (source_table,),
            )
            row = cursor.fetchone()

        if row is None:
            raise LookupError(f"No ETL watermark is configured for '{source_table}'.")

        watermark = Watermark(
            source_table=row[0],
            primary_key_column=row[1],
            last_successful_updated_at=row[2],
            last_successful_pk=row[3],
            last_successful_run_id=row[4],
        )
        self._require_timezone_aware(
            watermark.last_successful_updated_at,
            "last_successful_updated_at",
        )
        return watermark

    def get_extraction_start(self, watermark: Watermark) -> datetime:
        """Return the inclusive lower bound, replaying the configured overlap.

        The extractor should query ``updated_at >= returned_value`` and the
        loader should make replayed rows idempotent. Do not add a strict
        ``primary_key > last_successful_pk`` predicate: that can miss updates
        to older business keys that arrive within the timestamp overlap.
        """
        self._require_timezone_aware(
            watermark.last_successful_updated_at,
            "last_successful_updated_at",
        )
        return watermark.last_successful_updated_at - self.overlap

    def advance_watermark(
        self,
        connection: Any,
        *,
        source_table: str,
        last_successful_updated_at: datetime,
        last_successful_pk: int,
        run_id: UUID,
    ) -> None:
        """Advance a checkpoint without committing the caller's transaction.

        The row is locked with ``FOR UPDATE`` to prevent concurrent ETL runs
        from racing. The new cursor cannot move backwards. Call this only after
        the related target load and validations have succeeded, inside the
        same warehouse transaction.
        """
        if not source_table or not isinstance(source_table, str):
            raise ValueError("source_table must be a non-empty string")
        self._require_timezone_aware(
            last_successful_updated_at,
            "last_successful_updated_at",
        )
        if isinstance(last_successful_pk, bool) or not isinstance(last_successful_pk, int):
            raise TypeError("last_successful_pk must be an integer")
        if last_successful_pk < 0:
            raise ValueError("last_successful_pk cannot be negative")
        if not isinstance(run_id, UUID):
            raise TypeError("run_id must be a UUID")

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT last_successful_updated_at, last_successful_pk
                FROM audit.etl_watermarks
                WHERE source_table = %s
                FOR UPDATE
                """,
                (source_table,),
            )
            current = cursor.fetchone()
            if current is None:
                raise LookupError(f"No ETL watermark is configured for '{source_table}'.")

            current_updated_at, current_pk = current
            self._require_timezone_aware(current_updated_at, "current watermark timestamp")
            current_cursor = (current_updated_at, current_pk)
            new_cursor = (last_successful_updated_at, last_successful_pk)
            if new_cursor < current_cursor:
                raise ValueError(
                    f"Watermark regression rejected for '{source_table}': "
                    f"new cursor {new_cursor!r} precedes current cursor {current_cursor!r}."
                )

            cursor.execute(
                """
                UPDATE audit.etl_watermarks
                SET
                    last_successful_updated_at = %s,
                    last_successful_pk = %s,
                    last_successful_run_id = %s,
                    updated_at = NOW()
                WHERE source_table = %s
                """,
                (
                    last_successful_updated_at,
                    last_successful_pk,
                    run_id,
                    source_table,
                ),
            )
            if cursor.rowcount != 1:
                raise RuntimeError(
                    f"Expected to update one watermark row for '{source_table}', "
                    f"updated {cursor.rowcount}."
                )


#!/usr/bin/env bash
# Implement the replay-safe watermark manager and its unit tests.
# Run from anywhere with: bash scripts/implement_watermark_manager.sh

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PYTHON="$PROJECT_ROOT/.venv/bin/python"

if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found. Run scripts/install_python_dependencies.sh first." >&2
    exit 1
fi

mkdir -p "$PROJECT_ROOT/src/etl/metadata" "$PROJECT_ROOT/tests/unit"

cat > "$PROJECT_ROOT/src/etl/metadata/watermark_manager.py" <<'PYTHON'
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
PYTHON

cat > "$PROJECT_ROOT/tests/unit/test_watermark_manager.py" <<'PYTHON'
"""Unit tests for replay-safe watermark management."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from etl.metadata.watermark_manager import Watermark, WatermarkManager


def make_connection(fetchone_result):
    connection = MagicMock()
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchone.return_value = fetchone_result
    cursor.rowcount = 1
    connection.cursor.return_value = cursor
    return connection, cursor


def test_get_watermark_reads_configured_entity():
    timestamp = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)
    run_id = uuid4()
    connection, cursor = make_connection(("customers", "customer_id", timestamp, 42, run_id))

    result = WatermarkManager().get_watermark(connection, "customers")

    assert result == Watermark("customers", "customer_id", timestamp, 42, run_id)
    cursor.execute.assert_called_once()
    assert cursor.execute.call_args.args[1] == ("customers",)


def test_get_watermark_raises_for_unconfigured_entity():
    connection, _ = make_connection(None)

    with pytest.raises(LookupError, match="No ETL watermark"):
        WatermarkManager().get_watermark(connection, "unknown_entity")


def test_extraction_start_applies_inclusive_overlap():
    timestamp = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)
    watermark = Watermark("orders", "order_id", timestamp, 50, None)

    lower_bound = WatermarkManager(overlap_seconds=300).get_extraction_start(watermark)

    assert lower_bound == timestamp - timedelta(minutes=5)


def test_advance_watermark_updates_without_committing():
    current_timestamp = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)
    new_timestamp = datetime(2026, 1, 10, 12, 5, tzinfo=timezone.utc)
    run_id = uuid4()
    connection, cursor = make_connection((current_timestamp, 42))

    WatermarkManager().advance_watermark(
        connection,
        source_table="customers",
        last_successful_updated_at=new_timestamp,
        last_successful_pk=55,
        run_id=run_id,
    )

    assert cursor.execute.call_count == 2
    update_sql, update_params = cursor.execute.call_args.args
    assert "UPDATE audit.etl_watermarks" in update_sql
    assert update_params == (new_timestamp, 55, run_id, "customers")
    connection.commit.assert_not_called()


def test_advance_watermark_rejects_regression():
    current_timestamp = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)
    earlier_timestamp = datetime(2026, 1, 9, 12, 0, tzinfo=timezone.utc)
    connection, cursor = make_connection((current_timestamp, 42))

    with pytest.raises(ValueError, match="Watermark regression rejected"):
        WatermarkManager().advance_watermark(
            connection,
            source_table="customers",
            last_successful_updated_at=earlier_timestamp,
            last_successful_pk=99,
            run_id=uuid4(),
        )

    assert cursor.execute.call_count == 1
    connection.commit.assert_not_called()


def test_watermark_requires_timezone_aware_timestamps():
    naive_timestamp = datetime(2026, 1, 10, 12, 0)
    connection, _ = make_connection(("customers", "customer_id", naive_timestamp, 42, None))

    with pytest.raises(ValueError, match="timezone-aware"):
        WatermarkManager().get_watermark(connection, "customers")


def test_negative_overlap_is_rejected():
    with pytest.raises(ValueError, match="cannot be negative"):
        WatermarkManager(overlap_seconds=-1)
PYTHON

# Run the complete unit test suite before changing the README status.
export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
echo "=============================================="
echo " WATERMARK MANAGER UNIT TESTS"
echo "=============================================="
"$PYTHON" -m pytest "$PROJECT_ROOT/tests/unit" -v

# Replace the generated status block if present, otherwise append it once.
"$PYTHON" - "$PROJECT_ROOT/README.md" <<'PYTHON'
from pathlib import Path
import sys

readme = Path(sys.argv[1])
if not readme.exists():
    raise SystemExit(f"README not found: {readme}")

start = "<!-- BEGIN GENERATED ETL MILESTONE STATUS -->"
end = "<!-- END GENERATED ETL MILESTONE STATUS -->"
block = """<!-- BEGIN GENERATED ETL MILESTONE STATUS -->
## Current Implementation Status

| Component | Status |
|---|---|
| Repository structure and project scaffold | Created |
| PostgreSQL source and warehouse databases | Configured |
| Synthetic source data generation and source quality checks | Implemented and verified |
| ETL metadata and staging table setup | Initialized |
| Centralized database configuration and connection manager | Implemented; 4 configuration tests and 2 database integration tests passed |
| Watermark management with timestamp overlap and guarded advancement | Implemented; unit-tested |

The watermark manager re-reads a configurable overlap window (default: five minutes) to reduce the risk of missing late-arriving or same-timestamp updates. Replayed records must be handled idempotently by downstream staging and warehouse loads. Watermark advancement does not commit independently; it must share the warehouse transaction with the corresponding successful load.

Next implementation milestone: incremental source extraction using the watermark manager.
<!-- END GENERATED ETL MILESTONE STATUS -->"""

text = readme.read_text()
if start in text and end in text:
    before = text.split(start, 1)[0]
    after = text.split(end, 1)[1]
    text = before.rstrip() + "\n\n" + block + after
else:
    text = text.rstrip() + "\n\n" + block + "\n"
readme.write_text(text)
print("README milestone status updated.")
PYTHON

echo "=============================================="
echo " WATERMARK MANAGER IMPLEMENTATION COMPLETED"
echo "=============================================="
echo "Created/updated:"
echo "  src/etl/metadata/watermark_manager.py"
echo "  tests/unit/test_watermark_manager.py"
echo "  README.md"
echo ""
echo "Next milestone: incremental source extraction."
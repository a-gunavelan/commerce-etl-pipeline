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

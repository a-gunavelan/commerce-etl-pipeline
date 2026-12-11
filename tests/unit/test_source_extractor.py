"""Unit tests for bounded incremental source extraction."""

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from etl.extract.source_extractor import SourceExtractor
from etl.metadata.watermark_manager import Watermark


LOWER = datetime(2026, 1, 10, 11, 55, tzinfo=timezone.utc)
UPPER = datetime(2026, 1, 10, 12, 5, tzinfo=timezone.utc)


def make_cursor(*, one=None, many=None):
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchone.return_value = one
    cursor.fetchall.return_value = many or []
    return cursor


def make_watermark(table="customers", primary_key="customer_id"):
    return Watermark(table, primary_key, LOWER, 0, None)


def test_constructor_validates_batch_size():
    assert SourceExtractor(batch_size=25).batch_size == 25
    with pytest.raises(ValueError, match="greater than zero"):
        SourceExtractor(batch_size=0)
    with pytest.raises(TypeError, match="must be an integer"):
        SourceExtractor(batch_size=True)


def test_get_upper_bound_returns_source_max_updated_at():
    cursor = make_cursor(one=(UPPER,))
    connection = MagicMock()
    connection.cursor.return_value = cursor

    result = SourceExtractor().get_upper_bound(connection, "customers")

    assert result == UPPER
    cursor.execute.assert_called_once()


def test_get_upper_bound_returns_none_for_empty_source():
    cursor = make_cursor(one=(None,))
    connection = MagicMock()
    connection.cursor.return_value = cursor

    assert SourceExtractor().get_upper_bound(connection, "orders") is None


def test_iter_batches_uses_keyset_pagination_and_preserves_same_timestamp_rows():
    first_row = {"customer_id": 10, "updated_at": UPPER, "name": "A"}
    second_row = {"customer_id": 11, "updated_at": UPPER, "name": "B"}
    third_row = {"customer_id": 12, "updated_at": UPPER, "name": "C"}

    upper_cursor = make_cursor(one=(UPPER,))
    first_page_cursor = make_cursor(many=[first_row, second_row])
    second_page_cursor = make_cursor(many=[third_row])

    transaction_cursor = make_cursor()
    connection = MagicMock()
    connection.cursor.side_effect = [
        transaction_cursor, upper_cursor, first_page_cursor, second_page_cursor
    ]

    batches = list(
        SourceExtractor(batch_size=2).iter_batches(
            connection,
            make_watermark(),
            LOWER,
        )
    )

    assert batches == [[first_row, second_row], [third_row]]
    first_parameters = first_page_cursor.execute.call_args.args[1]
    second_parameters = second_page_cursor.execute.call_args.args[1]
    assert first_parameters == (LOWER, UPPER, 2)
    assert second_parameters == (LOWER, UPPER, UPPER, 11, 2)
    assert first_page_cursor.execute.call_count == 1
    assert second_page_cursor.execute.call_count == 1
    transaction_cursor.execute.assert_called_once_with(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
    )


def test_iter_batches_stops_when_source_has_no_updated_rows():
    transaction_cursor = make_cursor()
    upper_cursor = make_cursor(one=(None,))
    connection = MagicMock()
    connection.cursor.side_effect = [transaction_cursor, upper_cursor]

    batches = list(
        SourceExtractor().iter_batches(connection, make_watermark(), LOWER)
    )

    assert batches == []
    assert connection.cursor.call_count == 2


def test_iter_batches_stops_when_upper_bound_precedes_lower_bound():
    earlier_upper = datetime(2026, 1, 10, 11, 0, tzinfo=timezone.utc)
    transaction_cursor = make_cursor()
    upper_cursor = make_cursor(one=(earlier_upper,))
    connection = MagicMock()
    connection.cursor.side_effect = [transaction_cursor, upper_cursor]

    batches = list(
        SourceExtractor().iter_batches(connection, make_watermark(), LOWER)
    )

    assert batches == []
    assert connection.cursor.call_count == 2


def test_iter_batches_rejects_naive_start_timestamp():
    connection = MagicMock()
    naive = datetime(2026, 1, 10, 11, 55)

    with pytest.raises(ValueError, match="timezone-aware"):
        list(SourceExtractor().iter_batches(connection, make_watermark(), naive))

    connection.cursor.assert_not_called()


def test_iter_batches_rejects_unregistered_source_table():
    connection = MagicMock()
    watermark = make_watermark(table="users", primary_key="user_id")

    with pytest.raises(ValueError, match="Unsupported source table"):
        list(SourceExtractor().iter_batches(connection, watermark, LOWER))

    connection.cursor.assert_not_called()


def test_iter_batches_rejects_missing_cursor_column_in_source_row():
    transaction_cursor = make_cursor()
    upper_cursor = make_cursor(one=(UPPER,))
    page_cursor = make_cursor(many=[{"updated_at": UPPER, "name": "No ID"}])
    connection = MagicMock()
    connection.cursor.side_effect = [transaction_cursor, upper_cursor, page_cursor]

    with pytest.raises(RuntimeError, match="missing the configured cursor column"):
        list(SourceExtractor(batch_size=5).iter_batches(connection, make_watermark(), LOWER))


def test_extraction_does_not_commit_or_advance_watermark():
    row = {"customer_id": 10, "updated_at": UPPER}
    transaction_cursor = make_cursor()
    upper_cursor = make_cursor(one=(UPPER,))
    page_cursor = make_cursor(many=[row])
    connection = MagicMock()
    connection.cursor.side_effect = [transaction_cursor, upper_cursor, page_cursor]

    list(SourceExtractor(batch_size=5).iter_batches(connection, make_watermark(), LOWER))

    connection.commit.assert_not_called()
    connection.rollback.assert_not_called()
    connection.transaction.assert_called_once()

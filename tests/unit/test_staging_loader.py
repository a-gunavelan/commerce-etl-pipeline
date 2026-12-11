"""Unit tests for idempotent source-to-staging batch loading."""

from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from etl.load.staging_loader import STAGING_TABLES, StagingLoader


EXTRACTED_AT = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
BATCH_ID = uuid4()
CUSTOMER_COLUMNS = [
    "batch_id",
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "updated_at",
    "extracted_at",
]


def make_connection(columns=CUSTOMER_COLUMNS):
    connection = MagicMock()
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall.return_value = [(column,) for column in columns]
    connection.cursor.return_value = cursor
    return connection, cursor


def customer_row(customer_id=101):
    return {
        "customer_id": customer_id,
        "first_name": "Ada",
        "last_name": "Lovelace",
        "email": f"ada{customer_id}@example.com",
        "updated_at": EXTRACTED_AT,
    }


def test_supported_source_tables_map_to_expected_staging_tables():
    assert STAGING_TABLES == {
        "customers": ("stg_customers", "customer_id"),
        "products": ("stg_products", "product_id"),
        "orders": ("stg_orders", "order_id"),
        "order_items": ("stg_order_items", "order_item_id"),
    }


def test_empty_batch_returns_zero_without_database_calls():
    connection = MagicMock()

    result = StagingLoader().load_batch(
        connection,
        source_table="customers",
        batch_id=BATCH_ID,
        rows=[],
    )

    assert result == 0
    connection.cursor.assert_not_called()


def test_single_row_is_upserted_with_batch_metadata():
    connection, cursor = make_connection()

    result = StagingLoader().load_batch(
        connection,
        source_table="customers",
        batch_id=BATCH_ID,
        rows=[customer_row()],
        extracted_at=EXTRACTED_AT,
    )

    assert result == 1
    cursor.execute.assert_called_once()
    cursor.executemany.assert_called_once()
    query, parameters = cursor.executemany.call_args.args
    from psycopg import sql
    assert isinstance(query, sql.Composed)
    assert parameters == [
        (BATCH_ID, 101, "Ada", "Lovelace", "ada101@example.com", EXTRACTED_AT, EXTRACTED_AT)
    ]
    connection.commit.assert_not_called()


def test_multiple_rows_are_submitted_in_one_executemany_call():
    connection, cursor = make_connection()

    result = StagingLoader().load_batch(
        connection,
        source_table="customers",
        batch_id=str(BATCH_ID),
        rows=[customer_row(101), customer_row(102)],
        extracted_at=EXTRACTED_AT,
    )

    assert result == 2
    assert cursor.executemany.call_count == 1
    assert len(cursor.executemany.call_args.args[1]) == 2


def test_unknown_source_table_is_rejected():
    with pytest.raises(ValueError, match="Unsupported source table"):
        StagingLoader().load_batch(
            MagicMock(), source_table="payments", batch_id=BATCH_ID, rows=[]
        )


def test_invalid_batch_uuid_is_rejected():
    with pytest.raises(ValueError, match="valid UUID"):
        StagingLoader().load_batch(
            MagicMock(), source_table="customers", batch_id="not-a-uuid", rows=[]
        )


def test_missing_primary_key_is_rejected():
    row = customer_row()
    del row["customer_id"]

    with pytest.raises(ValueError, match="primary-key column"):
        StagingLoader().load_batch(
            MagicMock(), source_table="customers", batch_id=BATCH_ID, rows=[row]
        )


def test_missing_updated_at_is_rejected():
    row = customer_row()
    del row["updated_at"]

    with pytest.raises(ValueError, match="updated_at"):
        StagingLoader().load_batch(
            MagicMock(), source_table="customers", batch_id=BATCH_ID, rows=[row]
        )


def test_inconsistent_row_columns_are_rejected():
    second = customer_row(102)
    del second["email"]

    with pytest.raises(ValueError, match="identical columns"):
        StagingLoader().load_batch(
            MagicMock(),
            source_table="customers",
            batch_id=BATCH_ID,
            rows=[customer_row(), second],
        )


def test_duplicate_primary_keys_in_one_batch_are_rejected():
    with pytest.raises(ValueError, match="duplicate values"):
        StagingLoader().load_batch(
            MagicMock(),
            source_table="customers",
            batch_id=BATCH_ID,
            rows=[customer_row(101), customer_row(101)],
        )


def test_source_columns_must_exist_in_staging_table():
    connection, _ = make_connection(columns=["batch_id", "customer_id", "updated_at", "extracted_at"])

    with pytest.raises(RuntimeError, match="does not contain source columns"):
        StagingLoader().load_batch(
            connection,
            source_table="customers",
            batch_id=BATCH_ID,
            rows=[customer_row()],
        )


def test_missing_staging_table_is_reported():
    connection, _ = make_connection(columns=[])

    with pytest.raises(RuntimeError, match="does not exist"):
        StagingLoader().load_batch(
            connection,
            source_table="customers",
            batch_id=BATCH_ID,
            rows=[customer_row()],
        )


def test_naive_extracted_at_is_rejected():
    naive_timestamp = datetime(2026, 12, 11, 12, 0)

    with pytest.raises(ValueError, match="timezone-aware"):
        StagingLoader().load_batch(
            MagicMock(),
            source_table="customers",
            batch_id=BATCH_ID,
            rows=[customer_row()],
            extracted_at=naive_timestamp,
        )

"""Bounded, keyset-paginated extraction from the PostgreSQL source database.

The caller obtains a Watermark from the warehouse metadata database and asks
WatermarkManager for an inclusive lower bound (including the overlap window).
This extractor captures MAX(updated_at) from the source as an upper boundary,
then reads rows in deterministic (updated_at, primary key) order.

It does not write staging data, mutate source rows, or advance a watermark.
The caller owns those responsibilities. Replayed rows are expected because of
the overlap and must be loaded idempotently downstream.
"""

from collections.abc import Iterator
from datetime import datetime
import re
from typing import Any

from psycopg import sql
from psycopg.rows import dict_row

from etl.metadata.watermark_manager import Watermark


SOURCE_TABLES = frozenset({"customers", "products", "orders", "order_items"})
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SourceExtractor:
    """Extract source rows in bounded batches using a composite keyset cursor."""

    def __init__(self, batch_size: int = 1000, schema: str = "source") -> None:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer")
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        self._validate_identifier(schema, "schema")
        self.batch_size = batch_size
        self.schema = schema

    @staticmethod
    def _validate_identifier(value: str, label: str) -> None:
        if not isinstance(value, str) or not _IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError(f"Invalid SQL {label}: {value!r}")

    @staticmethod
    def _validate_timestamp(value: datetime, label: str) -> None:
        if not isinstance(value, datetime):
            raise TypeError(f"{label} must be a datetime")
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{label} must be timezone-aware")

    def _validate_watermark(self, watermark: Watermark) -> None:
        if watermark.source_table not in SOURCE_TABLES:
            raise ValueError(
                f"Unsupported source table {watermark.source_table!r}; "
                f"supported tables are {sorted(SOURCE_TABLES)}"
            )
        self._validate_identifier(watermark.primary_key_column, "primary-key column")

    def get_upper_bound(self, connection: Any, source_table: str) -> datetime | None:
        """Capture the maximum source updated_at timestamp for this extraction."""
        if source_table not in SOURCE_TABLES:
            raise ValueError(f"Unsupported source table: {source_table!r}")

        query = sql.SQL("SELECT MAX({}) FROM {}.{}").format(
            sql.Identifier("updated_at"),
            sql.Identifier(self.schema),
            sql.Identifier(source_table),
        )
        with connection.cursor() as cursor:
            cursor.execute(query)
            row = cursor.fetchone()

        if row is None or row[0] is None:
            return None

        upper_bound = row[0]
        self._validate_timestamp(upper_bound, "source upper bound")
        return upper_bound

    def iter_batches(
        self,
        connection: Any,
        watermark: Watermark,
        start_updated_at: datetime,
        batch_size: int | None = None,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield source rows from the inclusive lower bound through a fixed upper bound.

        Pagination uses ``(updated_at, primary_key) > (last_updated_at,
        last_primary_key)`` after the first page. This avoids OFFSET scans and
        ensures rows sharing an updated_at timestamp are not skipped between
        pages. The fixed upper bound defers changes occurring after extraction
        starts to a subsequent run. A read-only REPEATABLE READ transaction
        holds one consistent source snapshot across all pages; pass a fresh
        connection with no active transaction.
        """
        self._validate_watermark(watermark)
        self._validate_timestamp(start_updated_at, "start_updated_at")

        page_size = self.batch_size if batch_size is None else batch_size
        if isinstance(page_size, bool) or not isinstance(page_size, int):
            raise TypeError("batch_size must be an integer")
        if page_size <= 0:
            raise ValueError("batch_size must be greater than zero")

        # The connection should be fresh (no active transaction). A repeatable-
        # read, read-only transaction gives all pages the same source snapshot.
        # This avoids page-to-page visibility gaps while source rows are changing.
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")

            upper_bound = self.get_upper_bound(connection, watermark.source_table)
            if upper_bound is None or upper_bound < start_updated_at:
                return

            table_identifier = sql.Identifier(self.schema, watermark.source_table)
            updated_at_identifier = sql.Identifier("updated_at")
            primary_key_identifier = sql.Identifier(watermark.primary_key_column)

            last_updated_at: datetime | None = None
            last_primary_key: Any = None

            while True:
                base_query = sql.SQL(
                    "SELECT * FROM {} WHERE {} >= %s AND {} <= %s"
                ).format(table_identifier, updated_at_identifier, updated_at_identifier)
                parameters: tuple[Any, ...]

                if last_updated_at is None:
                    query = base_query + sql.SQL(" ORDER BY {}, {} LIMIT %s").format(
                        updated_at_identifier, primary_key_identifier
                    )
                    parameters = (start_updated_at, upper_bound, page_size)
                else:
                    query = (
                        base_query
                        + sql.SQL(" AND ({}, {}) > (%s, %s)").format(
                            updated_at_identifier, primary_key_identifier
                        )
                        + sql.SQL(" ORDER BY {}, {} LIMIT %s").format(
                            updated_at_identifier, primary_key_identifier
                        )
                    )
                    parameters = (
                        start_updated_at,
                        upper_bound,
                        last_updated_at,
                        last_primary_key,
                        page_size,
                    )

                with connection.cursor(row_factory=dict_row) as cursor:
                    cursor.execute(query, parameters)
                    rows = cursor.fetchall()

                if not rows:
                    return

                batch = [dict(row) for row in rows]
                final_row = batch[-1]
                try:
                    next_updated_at = final_row["updated_at"]
                    next_primary_key = final_row[watermark.primary_key_column]
                except KeyError as exc:
                    raise RuntimeError(
                        "Extracted source row is missing the configured cursor column "
                        f"{exc.args[0]!r}."
                    ) from exc

                self._validate_timestamp(next_updated_at, "extracted updated_at")
                if last_updated_at is not None and (next_updated_at, next_primary_key) <= (
                    last_updated_at,
                    last_primary_key,
                ):
                    raise RuntimeError("Source pagination cursor did not advance.")

                yield batch

                last_updated_at = next_updated_at
                last_primary_key = next_primary_key

                if len(batch) < page_size:
                    return

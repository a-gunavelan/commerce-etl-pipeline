"""Idempotent batch loading from extracted rows into PostgreSQL staging tables.

The loader is deliberately transaction-neutral: it never commits or rolls back.
Call it inside a warehouse connection transaction so the staging writes can
later be committed atomically with warehouse changes and watermark advancement.
Replaying the same batch_id is safe because records are upserted on
(batch_id, source primary key).
"""

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from psycopg import sql


STAGING_TABLES: dict[str, tuple[str, str]] = {
    "customers": ("stg_customers", "customer_id"),
    "products": ("stg_products", "product_id"),
    "orders": ("stg_orders", "order_id"),
    "order_items": ("stg_order_items", "order_item_id"),
}

_METADATA_COLUMNS = frozenset({"batch_id", "extracted_at"})
_REQUIRED_SOURCE_COLUMNS = frozenset({"updated_at"})


class StagingLoader:
    """Load extracted records into allow-listed ``staging.stg_*`` tables."""

    def __init__(self, schema: str = "staging") -> None:
        if not isinstance(schema, str) or not schema or not schema.replace("_", "").isalnum():
            raise ValueError("schema must be a non-empty SQL identifier")
        if not (schema[0].isalpha() or schema[0] == "_"):
            raise ValueError("schema must start with a letter or underscore")
        self.schema = schema

    @staticmethod
    def _normalize_batch_id(batch_id: UUID | str) -> UUID:
        if isinstance(batch_id, UUID):
            return batch_id
        if isinstance(batch_id, str):
            try:
                return UUID(batch_id)
            except ValueError as exc:
                raise ValueError("batch_id must be a valid UUID") from exc
        raise TypeError("batch_id must be a UUID or UUID string")

    @staticmethod
    def _normalize_extracted_at(extracted_at: datetime | None) -> datetime:
        if extracted_at is None:
            return datetime.now(timezone.utc)
        if not isinstance(extracted_at, datetime):
            raise TypeError("extracted_at must be a datetime")
        if extracted_at.tzinfo is None or extracted_at.utcoffset() is None:
            raise ValueError("extracted_at must be timezone-aware")
        return extracted_at

    def _get_target_columns(self, connection: Any, table_name: str) -> list[str]:
        """Read target columns from PostgreSQL rather than assuming row order."""
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (self.schema, table_name),
            )
            rows = cursor.fetchall()
        return [row[0] for row in rows]

    def load_batch(
        self,
        connection: Any,
        *,
        source_table: str,
        batch_id: UUID | str,
        rows: Sequence[Mapping[str, Any]],
        extracted_at: datetime | None = None,
    ) -> int:
        """Upsert one extracted batch into its matching staging table.

        Args:
            connection: Open warehouse psycopg connection. The caller controls
                the transaction boundary and must commit only after the full
                warehouse load and associated watermark update succeed.
            source_table: One of customers, products, orders, order_items.
            batch_id: Stable UUID reused when retrying the same logical batch.
            rows: Sequence of row mappings returned by SourceExtractor.
            extracted_at: Optional timezone-aware timestamp shared by the batch.

        Returns:
            Number of input rows submitted to staging. Empty batches return 0.

        Raises:
            ValueError/TypeError for invalid inputs or a staging schema mismatch.
            RuntimeError when the configured staging table is missing/incomplete.
        """
        if source_table not in STAGING_TABLES:
            raise ValueError(
                f"Unsupported source table {source_table!r}; "
                f"supported tables are {sorted(STAGING_TABLES)}"
            )

        normalized_batch_id = self._normalize_batch_id(batch_id)
        batch_extracted_at = self._normalize_extracted_at(extracted_at)

        if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes, bytearray)):
            raise TypeError("rows must be a sequence of row mappings")
        if len(rows) == 0:
            return 0

        if any(not isinstance(row, Mapping) for row in rows):
            raise TypeError("every extracted row must be a mapping")

        table_name, primary_key = STAGING_TABLES[source_table]
        first_keys = set(rows[0].keys())
        if not all(isinstance(key, str) for key in first_keys):
            raise TypeError("source row column names must be strings")
        if first_keys & _METADATA_COLUMNS:
            raise ValueError(
                "source rows must not contain loader-managed columns: "
                f"{sorted(first_keys & _METADATA_COLUMNS)}"
            )

        for row_number, row in enumerate(rows, start=1):
            row_keys = set(row.keys())
            if row_keys != first_keys:
                raise ValueError(
                    f"All rows in a batch must have identical columns; row {row_number} differs."
                )
            if len(row_keys) != len(first_keys):
                raise ValueError(f"Row {row_number} contains duplicate column names.")

        if primary_key not in first_keys:
            raise ValueError(f"Source rows must include primary-key column {primary_key!r}.")
        missing_required = _REQUIRED_SOURCE_COLUMNS - first_keys
        if missing_required:
            raise ValueError(
                f"Source rows are missing required columns: {sorted(missing_required)}"
            )

        primary_key_values = [row[primary_key] for row in rows]
        if any(value is None for value in primary_key_values):
            raise ValueError(f"Source primary key {primary_key!r} cannot be NULL.")
        if len(set(primary_key_values)) != len(primary_key_values):
            raise ValueError(
                f"Batch contains duplicate values for primary key {primary_key!r}."
            )

        target_columns = self._get_target_columns(connection, table_name)
        if not target_columns:
            raise RuntimeError(
                f"Staging table {self.schema}.{table_name} does not exist or has no columns. "
                "Run the staging table setup script first."
            )

        required_target_columns = {"batch_id", "extracted_at", primary_key, "updated_at"}
        missing_target = required_target_columns - set(target_columns)
        if missing_target:
            raise RuntimeError(
                f"Staging table {self.schema}.{table_name} is missing required columns: "
                f"{sorted(missing_target)}"
            )

        unknown_source_columns = first_keys - set(target_columns)
        if unknown_source_columns:
            raise RuntimeError(
                f"Staging table {self.schema}.{table_name} does not contain source columns: "
                f"{sorted(unknown_source_columns)}. Align the staging DDL with the source schema."
            )

        # Preserve target-table ordinal order for stable SQL and parameter layouts.
        source_columns = [
            column
            for column in target_columns
            if column in first_keys and column not in _METADATA_COLUMNS
        ]
        insert_columns = [
            column
            for column in target_columns
            if column in first_keys or column in _METADATA_COLUMNS
        ]

        update_columns = [
            column
            for column in insert_columns
            if column not in {"batch_id", primary_key}
        ]
        if not update_columns:
            raise RuntimeError("No staging columns are available for an idempotent upsert.")

        insert_query = sql.SQL(
            "INSERT INTO {}.{} ({}) VALUES ({}) "
            "ON CONFLICT ({}, {}) DO UPDATE SET {}"
        ).format(
            sql.Identifier(self.schema),
            sql.Identifier(table_name),
            sql.SQL(", ").join(sql.Identifier(column) for column in insert_columns),
            sql.SQL(", ").join(sql.Placeholder() for _ in insert_columns),
            sql.Identifier("batch_id"),
            sql.Identifier(primary_key),
            sql.SQL(", ").join(
                sql.SQL("{} = EXCLUDED.{}").format(
                    sql.Identifier(column), sql.Identifier(column)
                )
                for column in update_columns
            ),
        )

        parameters = []
        for row in rows:
            values = []
            for column in insert_columns:
                if column == "batch_id":
                    values.append(normalized_batch_id)
                elif column == "extracted_at":
                    values.append(batch_extracted_at)
                else:
                    values.append(row[column])
            parameters.append(tuple(values))

        with connection.cursor() as cursor:
            cursor.executemany(insert_query, parameters)

        return len(rows)

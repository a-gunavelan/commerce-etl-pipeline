"""Idempotent SCD Type 2 dimension history built from staged source snapshots."""
from __future__ import annotations

from collections import defaultdict
from typing import Any
from datetime import datetime
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row

from etl.transform.record_utils import attribute_hash


_ENTITIES = {
    "customers": ("stg_customers", "customer_id", "dim_customers", "customer_id", "customer_sk"),
    "products": ("stg_products", "product_id", "dim_products", "product_id", "product_sk"),
}


class DimensionLoader:
    """Reconcile customer/product SCD2 versions from the durable staging history.

    Staging retains each extracted source version by batch UUID. Repeated overlap
    extracts are deduplicated by business key + source updated_at. Existing
    dimension surrogate keys are retained for an unchanged effective timestamp.
    """

    def sync_all(self, connection: Any) -> dict[str, int]:
        return {name: self.sync_entity(connection, name) for name in ("customers", "products")}

    def sync_entity(self, connection: Any, entity: str) -> int:
        if entity not in _ENTITIES:
            raise ValueError(f"Unsupported dimension entity: {entity}")
        stage_table, business_key, dim_table, target_key, _ = _ENTITIES[entity]
        query = f"""
            SELECT DISTINCT ON (s.{business_key}, s.updated_at)
                   s.{business_key} AS business_key,
                   s.updated_at AS source_updated_at,
                   s.extracted_at,
                   to_jsonb(s) - 'batch_id' - 'extracted_at' AS attributes
            FROM staging.{stage_table} s
            ORDER BY s.{business_key}, s.updated_at, s.extracted_at DESC
        """
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query)
            events = cursor.fetchall()

        grouped = defaultdict(list)
        for event in events:
            grouped[event["business_key"]].append(event)

        inserted_or_updated = 0
        for business_id, versions in grouped.items():
            prior_hash = None
            for event in versions:
                attributes = dict(event["attributes"] or {})
                current_hash = attribute_hash(attributes, excluded=(business_key, "created_at"))
                if current_hash == prior_hash:
                    continue
                effective_from = attributes.get("created_at") if prior_hash is None else event["source_updated_at"]
                if effective_from is None:
                    effective_from = event["source_updated_at"]
                if isinstance(effective_from, str):
                    effective_from = datetime.fromisoformat(effective_from.replace("Z", "+00:00"))
                sql = f"""
                    INSERT INTO warehouse.{dim_table}
                        ({target_key}, attributes, attribute_hash, effective_from,
                         effective_to, is_current, source_updated_at)
                    VALUES (%s, %s, %s, %s, NULL, FALSE, %s)
                    ON CONFLICT ({target_key}, effective_from) DO UPDATE SET
                        attributes = EXCLUDED.attributes,
                        attribute_hash = EXCLUDED.attribute_hash,
                        source_updated_at = EXCLUDED.source_updated_at
                """
                with connection.cursor() as cursor:
                    cursor.execute(sql, (business_id, Jsonb(attributes), current_hash, effective_from, event["source_updated_at"]))
                inserted_or_updated += 1
                prior_hash = current_hash

        # Recalculate effective_to/current across the complete timeline. First
        # clear the partial unique-current flags so a newly inserted version
        # cannot conflict with the previous current row.
        with connection.cursor() as cursor:
            cursor.execute(f"UPDATE warehouse.{dim_table} SET is_current = FALSE")
            cursor.execute(f"""
                WITH timeline AS (
                    SELECT {target_key}, effective_from,
                           LEAD(effective_from) OVER (PARTITION BY {target_key} ORDER BY effective_from) AS next_from
                    FROM warehouse.{dim_table}
                )
                UPDATE warehouse.{dim_table} d
                   SET effective_to = t.next_from,
                       is_current = (t.next_from IS NULL)
                  FROM timeline t
                 WHERE d.{target_key} = t.{target_key}
                   AND d.effective_from = t.effective_from
            """)
        return inserted_or_updated

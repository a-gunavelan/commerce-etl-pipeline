"""End-to-end incremental ETL orchestration.

Source reads are read-only snapshots. All warehouse staging, dimensions, facts,
quality gates, watermark advancement, and SUCCESS audit status are committed
in one warehouse transaction. A failed warehouse transaction rolls all those
changes back; the FAILED audit status is then written separately.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from etl.database.connection import get_db_connection
from etl.extract.source_extractor import SourceExtractor
from etl.load.dimension_loader import DimensionLoader
from etl.load.fact_loader import FactLoader
from etl.load.staging_loader import StagingLoader
from etl.metadata.run_tracker import RunTracker
from etl.metadata.watermark_manager import WatermarkManager
from etl.quality.warehouse_checks import WarehouseQualityChecks
from etl.transform.customer_transformer import transform_customers
from etl.transform.product_transformer import transform_products
from etl.transform.order_transformer import transform_orders
from etl.transform.order_item_transformer import transform_order_items

logger = logging.getLogger(__name__)
ENTITY_PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}
TRANSFORMERS = {
    "customers": transform_customers,
    "products": transform_products,
    "orders": transform_orders,
    "order_items": transform_order_items,
}


class IncrementalPipeline:
    def __init__(self, *, batch_size: int = 1000, overlap_seconds: int = 300) -> None:
        self.extractor = SourceExtractor(batch_size=batch_size)
        self.watermarks = WatermarkManager(overlap_seconds=overlap_seconds)
        self.staging = StagingLoader()
        self.dimensions = DimensionLoader()
        self.facts = FactLoader()
        self.quality = WarehouseQualityChecks()
        self.tracker = RunTracker()

    def run(self, entity: str = "all", run_id: UUID | None = None, replay_from: datetime | None = None) -> dict[str, Any]:
        entities = list(ENTITY_PRIMARY_KEYS) if entity == "all" else [entity]
        if any(name not in ENTITY_PRIMARY_KEYS for name in entities):
            raise ValueError(f"Unsupported entity {entity!r}")
        current_run_id = run_id or uuid4()
        extracted: dict[str, list[dict[str, Any]]] = {}
        cursors: dict[str, tuple[Any, int]] = {}
        rows_extracted = 0
        rows_loaded = 0

        # Persist RUNNING separately so a later warehouse rollback does not erase it.
        with get_db_connection("warehouse") as connection:
            with connection.transaction():
                self.tracker.start(connection, current_run_id)

        try:
            for name in entities:
                with get_db_connection("warehouse") as connection:
                    watermark = self.watermarks.get_watermark(connection, name)
                lower_bound = self.watermarks.get_extraction_start(watermark)
                if replay_from is not None:
                    if replay_from.tzinfo is None or replay_from.utcoffset() is None:
                        raise ValueError("replay_from must be timezone-aware")
                    lower_bound = min(lower_bound, replay_from)
                batches: list[list[dict[str, Any]]] = []
                with get_db_connection("source") as source_connection:
                    batches = list(self.extractor.iter_batches(source_connection, watermark, lower_bound))
                rows = [row for batch in batches for row in batch]
                rows = TRANSFORMERS[name](rows)
                extracted[name] = rows
                rows_extracted += len(rows)
                if rows:
                    pk = ENTITY_PRIMARY_KEYS[name]
                    latest = max((row["updated_at"], int(row[pk])) for row in rows)
                    cursors[name] = latest
                logger.info("Extracted %s rows from %s", len(rows), name)

            # One warehouse transaction coordinates stage, dimensional model,
            # facts, validation, watermark updates, and successful run status.
            with get_db_connection("warehouse") as connection:
                with connection.transaction():
                    for name in entities:
                        rows = extracted[name]
                        if not rows:
                            continue
                        pk = ENTITY_PRIMARY_KEYS[name]
                        # Recreate the extractor's original page size in bounded writes.
                        for offset in range(0, len(rows), self.extractor.batch_size):
                            page = rows[offset:offset + self.extractor.batch_size]
                            rows_loaded += self.staging.load_batch(
                                connection,
                                source_table=name,
                                batch_id=current_run_id,
                                rows=page,
                            )
                    self.dimensions.sync_all(connection)
                    fact_rows = self.facts.load(connection)
                    checks = self.quality.run(connection)
                    for name, cursor in cursors.items():
                        self.watermarks.advance_watermark(
                            connection,
                            source_table=name,
                            last_successful_updated_at=cursor[0],
                            last_successful_pk=cursor[1],
                            run_id=current_run_id,
                        )
                    self.tracker.succeed(connection, current_run_id, rows_extracted, rows_loaded)
            return {
                "run_id": str(current_run_id),
                "status": "SUCCESS",
                "rows_extracted": rows_extracted,
                "staging_rows_loaded": rows_loaded,
                "fact_rows_upserted": fact_rows,
                "quality_checks": checks,
            }
        except Exception as exc:
            logger.exception("ETL run %s failed", current_run_id)
            try:
                with get_db_connection("warehouse") as connection:
                    with connection.transaction():
                        self.tracker.fail(connection, current_run_id, rows_extracted, str(exc))
            except Exception:
                logger.exception("Unable to persist FAILED status for run %s", current_run_id)
            raise


def run_pipeline(*, entity: str = "all", batch_size: int = 1000, overlap_seconds: int = 300, replay_from: datetime | None = None) -> dict[str, Any]:
    return IncrementalPipeline(batch_size=batch_size, overlap_seconds=overlap_seconds).run(entity=entity, replay_from=replay_from)

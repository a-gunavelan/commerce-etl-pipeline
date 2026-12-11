"""Idempotent order-item fact loader with as-of SCD2 surrogate-key lookup."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal
from typing import Any
from datetime import datetime
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row

from etl.transform.record_utils import calculate_sales, calculate_sales_from_discount_amount


class FactLoader:
    def _latest(self, connection: Any, table: str, key: str) -> list[dict[str, Any]]:
        if table not in {"stg_orders", "stg_order_items"}:
            raise ValueError("Unsupported staging table")
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(f"""
                SELECT DISTINCT ON (s.{key}) to_jsonb(s) - 'batch_id' - 'extracted_at' AS record
                FROM staging.{table} s
                ORDER BY s.{key}, s.updated_at DESC, s.extracted_at DESC
            """)
            rows = cursor.fetchall()
        return [dict(row["record"] or {}) for row in rows]

    @staticmethod
    def _as_date(value: Any) -> date:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
            except ValueError:
                return date.fromisoformat(value[:10])
        raise ValueError(f"Unsupported order_date value: {value!r}")

    @staticmethod
    def _as_datetime(value: Any) -> datetime:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        raise ValueError(f"Expected timestamp, received {value!r}")

    @staticmethod
    def _date_key(value: date) -> int:
        return int(value.strftime("%Y%m%d"))

    def _ensure_dates(self, connection: Any, dates: set[date]) -> None:
        rows = []
        if not dates:
            return
        current = min(dates)
        end_date = max(dates)
        while current <= end_date:
            d = current
            rows.append((self._date_key(d), d, d.year, (d.month - 1) // 3 + 1,
                         d.month, d.strftime("%B"), d.day, d.isoweekday(),
                         d.strftime("%A"), d.isoweekday() >= 6))
            current += timedelta(days=1)
        if rows:
            with connection.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO warehouse.dim_date
                      (date_key, full_date, calendar_year, calendar_quarter, calendar_month,
                       month_name, day_of_month, day_of_week, day_name, is_weekend)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (date_key) DO NOTHING
                """, rows)

    @staticmethod
    def _dimension_versions(connection: Any, table: str, business_key: str, surrogate_key: str):
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(f"""
                SELECT {business_key}, {surrogate_key}, effective_from, effective_to
                FROM warehouse.{table}
                ORDER BY {business_key}, effective_from
            """)
            rows = cursor.fetchall()
        versions = defaultdict(list)
        for row in rows:
            versions[row[business_key]].append(row)
        return versions

    @staticmethod
    def _as_of(versions: dict, business_id: Any, moment: datetime, entity: str) -> int:
        for version in reversed(versions.get(business_id, [])):
            start = version["effective_from"]
            end = version["effective_to"]
            if start <= moment and (end is None or moment < end):
                return version["customer_sk"] if entity == "customer" else version["product_sk"]
        raise ValueError(f"No {entity} dimension version for business key {business_id!r} at {moment!r}")

    def load(self, connection: Any) -> int:
        orders = self._latest(connection, "stg_orders", "order_id")
        items = self._latest(connection, "stg_order_items", "order_item_id")
        order_by_id = {int(row["order_id"]): row for row in orders}
        customer_versions = self._dimension_versions(connection, "dim_customers", "customer_id", "customer_sk")
        product_versions = self._dimension_versions(connection, "dim_products", "product_id", "product_sk")

        fact_rows = []
        needed_dates = set()
        for item in items:
            order_id = int(item["order_id"])
            order = order_by_id.get(order_id)
            if order is None:
                raise ValueError(f"Order item {item.get('order_item_id')} references missing order {order_id}")
            order_date = self._as_date(order["order_date"])
            # Dimension effective timestamps are timezone-aware in PostgreSQL.
            order_value = order["order_date"]
            if isinstance(order_value, datetime):
                order_moment = order_value if order_value.tzinfo else order_value.replace(tzinfo=timezone.utc)
            elif isinstance(order_value, str):
                parsed_order_moment = datetime.fromisoformat(order_value.replace("Z", "+00:00"))
                order_moment = parsed_order_moment if parsed_order_moment.tzinfo else parsed_order_moment.replace(tzinfo=timezone.utc)
            else:
                order_moment = datetime.combine(order_date, datetime.min.time(), tzinfo=timezone.utc)
            customer_sk = self._as_of(customer_versions, int(order["customer_id"]), order_moment, "customer")
            product_sk = self._as_of(product_versions, int(item["product_id"]), order_moment, "product")
            quantity = int(item["quantity"])
            unit_price = Decimal(str(item["unit_price"]))
            if "discount_amount" in item:
                gross, discount_amount, net, discount_pct = calculate_sales_from_discount_amount(
                    quantity, unit_price, item.get("discount_amount", 0)
                )
            else:
                # Compatibility for source systems that expose a percentage.
                discount = item.get("discount_pct", item.get("discount_percent", item.get("discount", 0)))
                gross, net, discount_pct = calculate_sales(quantity, unit_price, discount)
                discount_amount = (gross - net).quantize(Decimal("0.01"))
            status = order.get("order_status", order.get("status"))
            source_updated = max(self._as_datetime(item["updated_at"]), self._as_datetime(order["updated_at"]))
            needed_dates.add(order_date)
            fact_rows.append((
                int(item["order_item_id"]), order_id, customer_sk, product_sk,
                self._date_key(order_date), status, quantity, unit_price,
                discount_pct, discount_amount, gross, net, source_updated,
            ))

        self._ensure_dates(connection, needed_dates)
        if fact_rows:
            with connection.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO warehouse.fact_order_items
                      (order_item_id, order_id, customer_sk, product_sk, order_date_key,
                       order_status, quantity, unit_price, discount_pct, discount_amount,
                       gross_sales_amount, net_sales_amount, source_updated_at, dw_loaded_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                    ON CONFLICT (order_item_id) DO UPDATE SET
                      order_id = EXCLUDED.order_id,
                      customer_sk = EXCLUDED.customer_sk,
                      product_sk = EXCLUDED.product_sk,
                      order_date_key = EXCLUDED.order_date_key,
                      order_status = EXCLUDED.order_status,
                      quantity = EXCLUDED.quantity,
                      unit_price = EXCLUDED.unit_price,
                      discount_pct = EXCLUDED.discount_pct,
                      discount_amount = EXCLUDED.discount_amount,
                      gross_sales_amount = EXCLUDED.gross_sales_amount,
                      net_sales_amount = EXCLUDED.net_sales_amount,
                      source_updated_at = EXCLUDED.source_updated_at,
                      dw_loaded_at = NOW()
                """, fact_rows)
        return len(fact_rows)

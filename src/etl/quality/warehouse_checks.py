"""Warehouse integrity, SCD2, and source-to-target reconciliation checks."""
from __future__ import annotations
from typing import Any


class WarehouseQualityChecks:
    """Execute blocking quality gates before an ETL run advances watermarks."""

    def run(self, connection: Any) -> dict[str, int]:
        checks: dict[str, int] = {}
        queries = {
            "customers_missing_current_dimension": """
                SELECT COUNT(*) FROM (SELECT DISTINCT customer_id FROM staging.stg_customers) s
                LEFT JOIN warehouse.dim_customers d ON d.customer_id=s.customer_id AND d.is_current
                WHERE d.customer_sk IS NULL""",
            "products_missing_current_dimension": """
                SELECT COUNT(*) FROM (SELECT DISTINCT product_id FROM staging.stg_products) s
                LEFT JOIN warehouse.dim_products d ON d.product_id=s.product_id AND d.is_current
                WHERE d.product_sk IS NULL""",
            "overlapping_customer_versions": """
                SELECT COUNT(*) FROM warehouse.dim_customers a JOIN warehouse.dim_customers b
                  ON a.customer_id=b.customer_id AND a.customer_sk<>b.customer_sk
                 AND a.effective_from < b.effective_from
                 AND (a.effective_to IS NULL OR a.effective_to > b.effective_from)""",
            "overlapping_product_versions": """
                SELECT COUNT(*) FROM warehouse.dim_products a JOIN warehouse.dim_products b
                  ON a.product_id=b.product_id AND a.product_sk<>b.product_sk
                 AND a.effective_from < b.effective_from
                 AND (a.effective_to IS NULL OR a.effective_to > b.effective_from)""",
            "invalid_fact_measures": """
                SELECT COUNT(*) FROM warehouse.fact_order_items
                 WHERE quantity<=0 OR unit_price<0 OR discount_pct NOT BETWEEN 0 AND 100
                    OR discount_amount<0 OR discount_amount>gross_sales_amount
                    OR ABS(gross_sales_amount-net_sales_amount-discount_amount)>0.01
                    OR gross_sales_amount<0 OR net_sales_amount<0""",
            "facts_missing_dimension_references": """
                SELECT COUNT(*) FROM warehouse.fact_order_items f
                LEFT JOIN warehouse.dim_customers c ON c.customer_sk=f.customer_sk
                LEFT JOIN warehouse.dim_products p ON p.product_sk=f.product_sk
                LEFT JOIN warehouse.dim_date d ON d.date_key=f.order_date_key
                WHERE c.customer_sk IS NULL OR p.product_sk IS NULL OR d.date_key IS NULL""",
            "duplicate_fact_business_keys": """
                SELECT COUNT(*) FROM (SELECT order_item_id FROM warehouse.fact_order_items
                GROUP BY order_item_id HAVING COUNT(*)>1) x""",
            "latest_stage_items_missing_facts": """
                WITH latest AS (
                  SELECT DISTINCT ON (order_item_id) order_item_id
                  FROM staging.stg_order_items
                  ORDER BY order_item_id, updated_at DESC, extracted_at DESC
                )
                SELECT COUNT(*) FROM latest l LEFT JOIN warehouse.fact_order_items f
                  ON f.order_item_id=l.order_item_id WHERE f.order_item_id IS NULL""",
            "sales_reconciliation_mismatch": """
                WITH latest AS (
                  SELECT DISTINCT ON (order_item_id) to_jsonb(s) AS r
                  FROM staging.stg_order_items s
                  ORDER BY order_item_id, updated_at DESC, extracted_at DESC
                ), expected AS (
                  SELECT
                    COALESCE(SUM(ROUND((r->>'quantity')::numeric * (r->>'unit_price')::numeric, 2)), 0) AS gross,
                    COALESCE(SUM(COALESCE(NULLIF(r->>'discount_amount','')::numeric, 0)), 0) AS discount,
                    COALESCE(SUM(
                      ROUND((r->>'quantity')::numeric * (r->>'unit_price')::numeric, 2)
                      - COALESCE(NULLIF(r->>'discount_amount','')::numeric, 0)
                    ), 0) AS net
                  FROM latest
                ), actual AS (
                  SELECT COALESCE(SUM(gross_sales_amount), 0) AS gross,
                         COALESCE(SUM(discount_amount), 0) AS discount,
                         COALESCE(SUM(net_sales_amount), 0) AS net
                  FROM warehouse.fact_order_items
                )
                SELECT CASE WHEN ABS(expected.gross-actual.gross) > 0.01
                                  OR ABS(expected.discount-actual.discount) > 0.01
                                  OR ABS(expected.net-actual.net) > 0.01
                            THEN 1 ELSE 0 END
                FROM expected CROSS JOIN actual""",
        }
        with connection.cursor() as cursor:
            for name, query in queries.items():
                cursor.execute(query)
                checks[name] = int(cursor.fetchone()[0])
        failures = {name: count for name, count in checks.items() if count != 0}
        if failures:
            raise ValueError(f"Warehouse quality gate failed: {failures}")
        return checks

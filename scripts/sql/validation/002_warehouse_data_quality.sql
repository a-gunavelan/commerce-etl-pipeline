-- Human-readable warehouse validation queries. Runtime enforcement lives in
-- src/etl/quality/warehouse_checks.py and runs before watermark advancement.
SELECT customer_id, COUNT(*) AS current_versions
FROM warehouse.dim_customers WHERE is_current
GROUP BY customer_id HAVING COUNT(*) <> 1;

SELECT product_id, COUNT(*) AS current_versions
FROM warehouse.dim_products WHERE is_current
GROUP BY product_id HAVING COUNT(*) <> 1;

SELECT COUNT(*) AS invalid_facts
FROM warehouse.fact_order_items
WHERE quantity <= 0 OR unit_price < 0 OR discount_pct NOT BETWEEN 0 AND 100
   OR discount_amount < 0 OR discount_amount > gross_sales_amount
   OR ABS(gross_sales_amount - net_sales_amount - discount_amount) > 0.01
   OR gross_sales_amount < 0 OR net_sales_amount < 0;

SELECT
    SUM(gross_sales_amount) AS gross_sales,
    SUM(discount_amount) AS total_discount,
    SUM(net_sales_amount) AS net_sales
FROM warehouse.fact_order_items;

SELECT COUNT(*) AS facts_missing_dimension_keys
FROM warehouse.fact_order_items f
LEFT JOIN warehouse.dim_customers c ON c.customer_sk = f.customer_sk
LEFT JOIN warehouse.dim_products p ON p.product_sk = f.product_sk
LEFT JOIN warehouse.dim_date d ON d.date_key = f.order_date_key
WHERE c.customer_sk IS NULL OR p.product_sk IS NULL OR d.date_key IS NULL;

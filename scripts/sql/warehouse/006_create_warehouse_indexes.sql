CREATE INDEX IF NOT EXISTS ix_fact_order_items_order_id
    ON warehouse.fact_order_items(order_id);
CREATE INDEX IF NOT EXISTS ix_fact_order_items_customer_sk_date
    ON warehouse.fact_order_items(customer_sk, order_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_order_items_product_sk_date
    ON warehouse.fact_order_items(product_sk, order_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_order_items_date
    ON warehouse.fact_order_items(order_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_order_items_source_updated
    ON warehouse.fact_order_items(source_updated_at);

CREATE OR REPLACE VIEW warehouse.v_daily_sales AS
SELECT d.full_date, COUNT(*) AS order_item_count,
       COUNT(DISTINCT f.order_id) AS order_count,
       SUM(f.quantity) AS units_sold,
       SUM(f.gross_sales_amount) AS gross_sales,
       SUM(f.net_sales_amount) AS net_sales
FROM warehouse.fact_order_items f
JOIN warehouse.dim_date d ON d.date_key = f.order_date_key
GROUP BY d.full_date;

CREATE OR REPLACE VIEW warehouse.v_product_sales AS
SELECT f.product_sk, p.product_id,
       p.attributes->>'product_name' AS product_name,
       COUNT(*) AS order_item_count,
       SUM(f.quantity) AS units_sold,
       SUM(f.net_sales_amount) AS net_sales
FROM warehouse.fact_order_items f
JOIN warehouse.dim_products p ON p.product_sk = f.product_sk
GROUP BY f.product_sk, p.product_id, p.attributes->>'product_name';

CREATE OR REPLACE VIEW warehouse.v_customer_sales AS
SELECT f.customer_sk, c.customer_id,
       c.attributes->>'email' AS email,
       COUNT(DISTINCT f.order_id) AS order_count,
       SUM(f.net_sales_amount) AS net_sales
FROM warehouse.fact_order_items f
JOIN warehouse.dim_customers c ON c.customer_sk = f.customer_sk
GROUP BY f.customer_sk, c.customer_id, c.attributes->>'email';

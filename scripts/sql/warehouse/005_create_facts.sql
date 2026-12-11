-- Sales fact grain: exactly one row per source order_item_id.
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.fact_order_items (
    order_item_id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    customer_sk BIGINT NOT NULL REFERENCES warehouse.dim_customers(customer_sk),
    product_sk BIGINT NOT NULL REFERENCES warehouse.dim_products(product_sk),
    order_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    order_status TEXT,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(14,2) NOT NULL CHECK (unit_price >= 0),
    discount_pct NUMERIC(7,4) NOT NULL DEFAULT 0 CHECK (discount_pct BETWEEN 0 AND 100),
    discount_amount NUMERIC(18,2) NOT NULL DEFAULT 0 CHECK (discount_amount >= 0),
    gross_sales_amount NUMERIC(18,2) NOT NULL CHECK (gross_sales_amount >= 0),
    net_sales_amount NUMERIC(18,2) NOT NULL CHECK (net_sales_amount >= 0),
    source_updated_at TIMESTAMPTZ NOT NULL,
    dw_loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_fact_order_items_discount_amount
        CHECK (discount_amount >= 0 AND discount_amount <= gross_sales_amount)
);

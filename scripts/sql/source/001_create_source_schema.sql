-- ========================================
-- SOURCE DATABASE SCHEMA
-- E-COMMERCE APPLICATION
-- ========================================

CREATE SCHEMA IF NOT EXISTS source;

-- CUSTOMERS
CREATE TABLE IF NOT EXISTS source.customers (
    customer_id BIGINT PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    city VARCHAR(100),
    state VARCHAR(100),
    country VARCHAR(100) DEFAULT 'India',
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- PRODUCTS
CREATE TABLE IF NOT EXISTS source.products (
    product_id BIGINT PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    price NUMERIC(12,2) NOT NULL,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_product_price CHECK (price >= 0)
);

-- ORDERS
CREATE TABLE IF NOT EXISTS source.orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    order_date TIMESTAMPTZ NOT NULL,
    order_status VARCHAR(30) NOT NULL,
    currency VARCHAR(3) DEFAULT 'INR',
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_order_customer
        FOREIGN KEY (customer_id)
        REFERENCES source.customers(customer_id)
);

-- ORDER ITEMS
CREATE TABLE IF NOT EXISTS source.order_items (
    order_item_id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    product_id BIGINT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL,
    discount_amount NUMERIC(12,2) DEFAULT 0,

    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_item_order
        FOREIGN KEY (order_id)
        REFERENCES source.orders(order_id),

    CONSTRAINT fk_item_product
        FOREIGN KEY (product_id)
        REFERENCES source.products(product_id),

    CONSTRAINT chk_quantity CHECK (quantity > 0),
    CONSTRAINT chk_unit_price CHECK (unit_price >= 0)
);

-- Indexes to support incremental extraction
CREATE INDEX IF NOT EXISTS idx_customers_updated_at
ON source.customers(updated_at);

CREATE INDEX IF NOT EXISTS idx_products_updated_at
ON source.products(updated_at);

CREATE INDEX IF NOT EXISTS idx_orders_updated_at
ON source.orders(updated_at);

CREATE INDEX IF NOT EXISTS idx_order_items_updated_at
ON source.order_items(updated_at);

CREATE INDEX IF NOT EXISTS idx_orders_customer_id
ON source.orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id
ON source.order_items(order_id);

CREATE INDEX IF NOT EXISTS idx_order_items_product_id
ON source.order_items(product_id);
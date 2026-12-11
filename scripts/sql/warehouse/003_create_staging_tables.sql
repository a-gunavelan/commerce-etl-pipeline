-- =====================================================
-- COMMERCE ETL PIPELINE
-- STAGING TABLE INITIALIZATION
-- =====================================================

CREATE SCHEMA IF NOT EXISTS staging;


-- =====================================================
-- 1. CUSTOMER STAGING
-- =====================================================

CREATE TABLE IF NOT EXISTS staging.stg_customers (

    batch_id UUID NOT NULL,

    customer_id BIGINT NOT NULL,

    first_name VARCHAR(100) NOT NULL,

    last_name VARCHAR(100) NOT NULL,

    email VARCHAR(255) NOT NULL,

    city VARCHAR(100),

    state VARCHAR(100),

    country VARCHAR(100),

    created_at TIMESTAMPTZ,

    updated_at TIMESTAMPTZ NOT NULL,

    extracted_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, customer_id)
);


-- =====================================================
-- 2. PRODUCT STAGING
-- =====================================================

CREATE TABLE IF NOT EXISTS staging.stg_products (

    batch_id UUID NOT NULL,

    product_id BIGINT NOT NULL,

    product_name VARCHAR(255) NOT NULL,

    category VARCHAR(100),

    price NUMERIC(12,2) NOT NULL,

    is_active BOOLEAN,

    created_at TIMESTAMPTZ,

    updated_at TIMESTAMPTZ NOT NULL,

    extracted_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, product_id)
);


-- =====================================================
-- 3. ORDER STAGING
-- =====================================================

CREATE TABLE IF NOT EXISTS staging.stg_orders (

    batch_id UUID NOT NULL,

    order_id BIGINT NOT NULL,

    customer_id BIGINT NOT NULL,

    order_date TIMESTAMPTZ NOT NULL,

    order_status VARCHAR(30) NOT NULL,

    currency VARCHAR(3),

    created_at TIMESTAMPTZ,

    updated_at TIMESTAMPTZ NOT NULL,

    extracted_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, order_id)
);


-- =====================================================
-- 4. ORDER ITEM STAGING
-- =====================================================

CREATE TABLE IF NOT EXISTS staging.stg_order_items (

    batch_id UUID NOT NULL,

    order_item_id BIGINT NOT NULL,

    order_id BIGINT NOT NULL,

    product_id BIGINT NOT NULL,

    quantity INTEGER NOT NULL,

    unit_price NUMERIC(12,2) NOT NULL,

    discount_amount NUMERIC(12,2),

    created_at TIMESTAMPTZ,

    updated_at TIMESTAMPTZ NOT NULL,

    extracted_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, order_item_id)
);


-- =====================================================
-- 5. PERFORMANCE INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_stg_customers_updated
ON staging.stg_customers(updated_at);

CREATE INDEX IF NOT EXISTS idx_stg_products_updated
ON staging.stg_products(updated_at);

CREATE INDEX IF NOT EXISTS idx_stg_orders_updated
ON staging.stg_orders(updated_at);

CREATE INDEX IF NOT EXISTS idx_stg_order_items_updated
ON staging.stg_order_items(updated_at);


-- =====================================================
-- 6. TABLE DOCUMENTATION
-- =====================================================

COMMENT ON TABLE staging.stg_customers IS
'Raw incremental customer records extracted from source';

COMMENT ON TABLE staging.stg_products IS
'Raw incremental product records extracted from source';

COMMENT ON TABLE staging.stg_orders IS
'Raw incremental order records extracted from source';

COMMENT ON TABLE staging.stg_order_items IS
'Raw incremental order item records extracted from source';


-- =====================================================
-- 7. VALIDATION
-- =====================================================

SELECT
    table_schema,
    table_name
FROM information_schema.tables
WHERE table_schema = 'staging'
  AND table_type = 'BASE TABLE'
ORDER BY table_name;
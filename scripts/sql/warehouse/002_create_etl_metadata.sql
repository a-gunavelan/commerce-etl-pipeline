-- =================================================
-- ETL METADATA TABLES
-- COMMERCE ETL PIPELINE
-- =================================================

CREATE SCHEMA IF NOT EXISTS audit;

-- =================================================
-- 1. ETL WATERMARK TABLE
-- =================================================

CREATE TABLE IF NOT EXISTS audit.etl_watermarks (

    source_table VARCHAR(100) PRIMARY KEY,

    primary_key_column VARCHAR(100) NOT NULL,

    last_successful_updated_at TIMESTAMPTZ
        NOT NULL DEFAULT '1970-01-01 00:00:00+00',

    last_successful_pk BIGINT
        NOT NULL DEFAULT 0,

    last_successful_run_id UUID,

    updated_at TIMESTAMPTZ
        NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_watermark_pk
        CHECK (last_successful_pk >= 0)
);

COMMENT ON TABLE audit.etl_watermarks IS
'Maintains the last successfully processed position for each source table';


-- =================================================
-- 2. ETL RUN HISTORY
-- =================================================

CREATE TABLE IF NOT EXISTS audit.etl_run_history (

    run_id UUID PRIMARY KEY,

    pipeline_name VARCHAR(150) NOT NULL,

    started_at TIMESTAMPTZ
        NOT NULL DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    status VARCHAR(20)
        NOT NULL DEFAULT 'RUNNING',

    rows_extracted BIGINT
        NOT NULL DEFAULT 0,

    rows_loaded BIGINT
        NOT NULL DEFAULT 0,

    error_message TEXT,

    CONSTRAINT chk_etl_run_status
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),

    CONSTRAINT chk_extracted_rows
        CHECK (rows_extracted >= 0),

    CONSTRAINT chk_loaded_rows
        CHECK (rows_loaded >= 0)
);

CREATE INDEX IF NOT EXISTS idx_etl_run_pipeline
ON audit.etl_run_history(pipeline_name, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_etl_run_status
ON audit.etl_run_history(status);


-- =================================================
-- 3. INITIALIZE WATERMARKS
-- =================================================

INSERT INTO audit.etl_watermarks (
    source_table,
    primary_key_column
)
VALUES
    ('customers', 'customer_id'),
    ('products', 'product_id'),
    ('orders', 'order_id'),
    ('order_items', 'order_item_id')

ON CONFLICT (source_table)
DO NOTHING;


-- =================================================
-- 4. INITIAL VALIDATION
-- =================================================

SELECT *
FROM audit.etl_watermarks
ORDER BY source_table;

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'audit'
ORDER BY table_name;
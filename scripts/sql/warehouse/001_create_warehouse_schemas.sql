-- ========================================
-- DATA WAREHOUSE SCHEMA INITIALIZATION
-- ========================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS dw;

CREATE SCHEMA IF NOT EXISTS audit;

COMMENT ON SCHEMA staging IS
'Temporary and intermediate ETL staging tables';

COMMENT ON SCHEMA dw IS
'Analytics-ready dimensional data warehouse';

COMMENT ON SCHEMA audit IS
'ETL execution and data quality audit records';
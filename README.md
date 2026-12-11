# Commerce ETL Pipeline
### Data Engineering | Engineering Architecture & Onboarding Guide

![Python](https://img.shields.io/badge/Python-3.14-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Status](https://img.shields.io/badge/Project-In%20Development-orange)

---

# 1. Project Overview

## 1.1 Business Objective

Build an end-to-end E-commerce Data Engineering Platform that extracts, processes, validates and transforms transactional data into an analytics-ready data warehouse.

The project simulates a production-style Data Engineering environment, covering the complete data lifecycle from source ingestion to analytical consumption.

## 1.2 Business Scenario

An e-commerce business generates transactional data across four major business entities:

- Customers
- Products
- Orders
- Order Items

The objective is to build a reliable data pipeline that processes this information, handles incremental updates, maintains historical records and provides structured datasets for business reporting.

## 1.3 Project Objectives

1. Build automated ETL pipelines using Python and SQL.
2. Implement incremental data extraction using watermarks.
3. Implement batch-based processing.
4. Develop staging and transformation layers.
5. Build a dimensional data warehouse using a star schema.
6. Implement Slowly Changing Dimensions (SCD Type 1 and Type 2).
7. Establish automated data quality checks.
8. Implement pipeline logging, auditing and recovery.
9. Orchestrate workflows using Apache Airflow.
10. Maintain reproducible development and deployment processes.

## 1.4 Project Scope

| Component | Scope | Status |
|---|---|---|
| Source database | PostgreSQL transactional database | Implemented |
| Synthetic data generation | Python + Faker | Implemented |
| Data validation | SQL + Python | Implemented |
| Incremental extraction | Watermark-based extraction | Planned |
| Staging layer | PostgreSQL staging tables | Schema created |
| Transformation | Python + SQL | Planned |
| Data warehouse | Dimensional modelling | Schemas created |
| SCD Type 1 | Product history management | Planned |
| SCD Type 2 | Customer history management | Planned |
| Orchestration | Apache Airflow | Planned |
| Monitoring | Logging and audit framework | Partially planned |
| Analytics | SQL / BI reporting | Planned |

---

# 2. Technology Stack

| Technology | Version / Configuration | Purpose |
|---|---|---|
| Python | 3.14 | ETL development |
| PostgreSQL | 16 | Source database and warehouse |
| Psycopg | 3.3.10 | PostgreSQL connectivity |
| SQLAlchemy | 2.1.10 | Database abstraction |
| Pandas | 3.1.2 | Data manipulation |
| Faker | 40.69.0 | Synthetic data generation |
| Requests | 2.34.2 | API integration |
| PyYAML | 6.0.4 | Configuration management |
| python-dotenv | 1.2.4 | Environment variables |
| Pytest | 9.2.0 | Automated testing |
| Docker Compose | 5.6.1 | Container management |
| Git | 2.56 | Version control |
| GitHub | Cloud repository | Source code management |
| GitHub Codespaces | Cloud Linux environment | Development and execution |
| Apache Airflow | To be configured | Workflow orchestration |

**Note:** The versions above reflect the development environment and installed packages. Future dependency upgrades should be validated and recorded.

---

# 3. Development Environment

The project is developed entirely through a browser-based workflow.

No local Python, PostgreSQL or Docker installation is required on the Mac.

## 3.1 Development Architecture

```text
              MACBOOK
                 |
              SAFARI
                 |
          GITHUB / GITHUB.COM
                 |
          GITHUB REPOSITORY
                 |
          GITHUB CODESPACES
           (Cloud Linux VM)
                 |
             VS CODE
                 |
          PYTHON + SQL CODE
                 |
          DOCKER COMPOSE
                 |
          POSTGRESQL DATABASES
```

## 3.2 Development Workflow

1. Open the GitHub repository.
2. Launch GitHub Codespaces.
3. Edit Python, SQL and configuration files.
4. Execute scripts through the Codespaces terminal.
5. Validate the results.
6. Commit and push changes to GitHub.

## 3.3 Repository Management

GitHub is the central source of truth for the project.

All important setup, execution and configuration logic must be maintained in version-controlled files.

Do not commit:

- `.env`
- `.venv/`
- Python cache files.
- Generated log files.
- Database credentials.
- Sensitive configuration.

Only `.env.example` should be maintained in GitHub.

---

# 4. Overall System Architecture

## 4.1 End-to-End Architecture

The target architecture consists of five logical layers:

1. Source Layer
2. Extraction Layer
3. Staging Layer
4. Transformation and Warehouse Layer
5. Analytics Layer

```mermaid
flowchart TB

    subgraph DEV["Development Environment"]
        A["GitHub Repository"]
        B["GitHub Codespaces"]
        A --> B
    end

    subgraph SOURCE["Source Layer"]
        C["E-commerce Source DB"]
        D["Customers"]
        E["Products"]
        F["Orders"]
        G["Order Items"]

        C --> D
        C --> E
        C --> F
        C --> G
    end

    subgraph ETL["ETL Processing Layer"]
        H["Python ETL Application"]
        I["Incremental Extraction"]
        J["Watermark Management"]
        K["Batch Processing"]
        L["Data Quality Checks"]
    end

    subgraph STAGING["Staging Layer"]
        M["PostgreSQL Staging Schema"]
    end

    subgraph WAREHOUSE["Data Warehouse Layer"]
        N["SQL Transformations"]
        O["Dimension Tables"]
        P["Fact Tables"]
        Q["Audit Schema"]
    end

    subgraph ANALYTICS["Analytics Layer"]
        R["SQL Reporting"]
        S["BI Dashboards"]
    end

    B --> H
    D --> H
    E --> H
    F --> H
    G --> H

    H --> I
    I --> J
    J --> K
    K --> M
    M --> L
    L --> N
    N --> O
    N --> P
    H --> Q

    O --> R
    P --> R
    R --> S

```

**Implementation status:** Source infrastructure, synthetic data generation and source validation are implemented. Incremental extraction, transformations, dimensional loading and reporting are upcoming development milestones.

## 4.2 Infrastructure Architecture

Two separate PostgreSQL databases are maintained.

| Database | Responsibility |
|---|---|
| commerce_source | Operational source data |
| commerce_warehouse | Staging, warehouse and audit data |

### Source Database

| Property | Value |
|---|---|
| Container | commerce_source_db |
| Database | commerce_source |
| Engine | PostgreSQL 16 |
| Host Port | 5433 |
| Schema | source |

### Warehouse Database

| Property | Value |
|---|---|
| Container | commerce_warehouse_db |
| Database | commerce_warehouse |
| Engine | PostgreSQL 16 |
| Host Port | 5434 |
| Schemas | staging, dw, audit |

## 4.3 Database Architecture

```mermaid
flowchart TB

    subgraph SRC["commerce_source"]
        A["source.customers"]
        B["source.products"]
        C["source.orders"]
        D["source.order_items"]
    end

    subgraph DWH["commerce_warehouse"]
        E["staging"]
        F["dw"]
        G["audit"]
    end

    SRC --> E
    E --> F
    F --> G

```

The schemas in the warehouse database have been initialized. Actual staging tables, dimensional tables and audit tables will be developed in subsequent milestones.

---

# 5. Source Data Model

## 5.1 Source Entities

The transactional source database contains four tables.

### Customers

| Column | Data Type | Description |
|---|---|---|
| customer_id | BIGINT | Primary key |
| first_name | VARCHAR(100) | First name |
| last_name | VARCHAR(100) | Last name |
| email | VARCHAR(255) | Unique email |
| city | VARCHAR(100) | City |
| state | VARCHAR(100) | State |
| country | VARCHAR(100) | Country |
| created_at | TIMESTAMPTZ | Record creation timestamp |
| updated_at | TIMESTAMPTZ | Last update timestamp |

### Products

| Column | Data Type | Description |
|---|---|---|
| product_id | BIGINT | Primary key |
| product_name | VARCHAR(255) | Product name |
| category | VARCHAR(100) | Product category |
| price | NUMERIC(12,2) | Product price |
| is_active | BOOLEAN | Product availability |
| created_at | TIMESTAMPTZ | Record creation timestamp |
| updated_at | TIMESTAMPTZ | Last update timestamp |

### Orders

| Column | Data Type | Description |
|---|---|---|
| order_id | BIGINT | Primary key |
| customer_id | BIGINT | Customer foreign key |
| order_date | TIMESTAMPTZ | Order timestamp |
| order_status | VARCHAR(30) | Order status |
| currency | VARCHAR(3) | Transaction currency |
| created_at | TIMESTAMPTZ | Record creation timestamp |
| updated_at | TIMESTAMPTZ | Last update timestamp |

### Order Items

| Column | Data Type | Description |
|---|---|---|
| order_item_id | BIGINT | Primary key |
| order_id | BIGINT | Order foreign key |
| product_id | BIGINT | Product foreign key |
| quantity | INTEGER | Units purchased |
| unit_price | NUMERIC(12,2) | Unit price |
| discount_amount | NUMERIC(12,2) | Discount applied |
| created_at | TIMESTAMPTZ | Record creation timestamp |
| updated_at | TIMESTAMPTZ | Last update timestamp |

## 5.2 Source Entity Relationships

```mermaid
erDiagram

    CUSTOMERS ||--o{ ORDERS : places

    ORDERS ||--|{ ORDER_ITEMS : contains

    PRODUCTS ||--o{ ORDER_ITEMS : referenced_by

    CUSTOMERS {
        bigint customer_id PK
        varchar first_name
        varchar last_name
        varchar email
    }

    PRODUCTS {
        bigint product_id PK
        varchar product_name
        varchar category
        numeric price
    }

    ORDERS {
        bigint order_id PK
        bigint customer_id FK
        timestamptz order_date
        varchar order_status
    }

    ORDER_ITEMS {
        bigint order_item_id PK
        bigint order_id FK
        bigint product_id FK
        integer quantity
        numeric unit_price
    }
```

## 5.3 Source Data Volume

The initial synthetic dataset contains:

| Table | Records |
|---|---:|
| Customers | 1,000 |
| Products | 200 |
| Orders | 5,000 |
| Order Items | 12,529 |
| **Total** | **18,729** |

These are the actual record counts generated and verified in PostgreSQL.

---

# 6. Source Data Generation

## 6.1 Generation Framework

Synthetic data is generated through Python and Faker.

Implementation files:

| File | Purpose |
|---|---|
| scripts/generate_source_data.py | Generates and inserts source records |
| scripts/seed_source_data.sh | Executes the generation process |
| requirements.txt | Maintains application dependencies |

## 6.2 Generation Logic

The generator follows this sequence:

1. Generate customer records.
2. Generate product records.
3. Generate order records.
4. Generate order-item records.
5. Connect to PostgreSQL.
6. Insert customers and products.
7. Insert orders.
8. Insert order items.
9. Validate final record counts.

A fixed random seed is used for reproducible generation of data values. Generated timestamps are relative to execution time.

## 6.3 Duplicate Prevention

The insert statements use:

```sql
ON CONFLICT (primary_key)
DO NOTHING;
```

This prevents duplicate primary-key insertion.

It does not update existing records.

A separate source-data mutation process will be introduced to simulate new and modified records for incremental ETL testing.

## 6.4 Execute Data Generation

```bash
bash scripts/seed_source_data.sh
```

---

# 7. Source Data Quality Framework

## 7.1 Objective

Source data must be validated before it enters the ETL processing flow.

The framework uses SQL for validation and Python for execution and reporting.

## 7.2 Implementation

| File | Responsibility |
|---|---|
| scripts/sql/validation/001_source_data_quality.sql | SQL validation rules |
| scripts/validate_source_data.py | Executes validation queries |
| scripts/run_source_quality_checks.sh | Runs the validation process |

## 7.3 Validation Coverage

The framework contains 18 validation checks covering:

- Customer, product, order and order-item counts.
- Duplicate customer IDs.
- Duplicate emails.
- Duplicate product IDs.
- Duplicate order IDs.
- Mandatory customer fields.
- Mandatory product fields.
- Mandatory order fields.
- Orphan customer references.
- Orphan order references.
- Orphan product references.
- Negative product prices.
- Invalid quantities.
- Invalid discounts.
- Invalid order statuses.

Database constraints also enforce primary-key, unique, foreign-key and selected numerical integrity rules. Some duplicate checks provide additional verification of those constraints.

## 7.4 Validation Execution Flow

```mermaid
flowchart TD

    A["Start Validation"]
    B["Connect to PostgreSQL"]
    C["Execute SQL Checks"]
    D["Collect Results"]
    E["Generate CSV Report"]
    F{"Any Failed Checks?"}
    G["Return Success"]
    H["Return Failure"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F -->|No| G
    F -->|Yes| H
```

## 7.5 Latest Execution Results

| Metric | Result |
|---|---:|
| Total Checks | 18 |
| Passed | 18 |
| Failed | 0 |
| Overall Status | PASS |

## 7.6 Execute Validation

```bash
bash scripts/run_source_quality_checks.sh
```

The generated CSV report is stored in:

```text
logs/
```

Generated reports are excluded from Git version control.

The Python validation process returns a non-zero exit code when checks fail.

---

# 8. Incremental ETL Extraction

**Status: Planned**

The next major development milestone is incremental extraction.

## 8.1 Objective

Extract only new and modified records rather than reprocessing the entire source dataset during every execution.

The source tables contain `updated_at` timestamps and indexes to support incremental extraction.

## 8.2 Watermark Management

The proposed approach:

1. Retrieve the last successful extraction watermark.
2. Capture a fixed upper timestamp for the current batch.
3. Identify records modified within the extraction window.
4. Extract records into the processing layer.
5. Load the extracted records into staging.
6. Validate and process the batch.
7. Advance the watermark only after successful completion.

## 8.3 Proposed Extraction Logic

Conceptually:

```sql
SELECT *
FROM source.customers
WHERE updated_at > :last_successful_watermark
  AND updated_at <= :batch_upper_timestamp;
```

Equivalent extraction logic will be applied to products, orders and order items.

The final implementation will also address timestamp ties, late-arriving changes and safe retry behaviour, using appropriate cursor or overlap strategies.

## 8.4 Incremental Processing Flow

```mermaid
flowchart TD

    A["Read Previous Watermark"]
    B["Capture Batch Upper Bound"]
    C["Extract Modified Records"]
    D["Load Staging"]
    E["Validate Batch"]
    F["Transform and Load Warehouse"]
    G{"Execution Successful?"}
    H["Commit New Watermark"]
    I["Retain Previous Watermark"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G

    G -->|Yes| H
    G -->|No| I
```

## 8.5 Important Engineering Considerations

- Use UTC consistently.
- Maintain watermarks independently for each source entity.
- Use fixed extraction boundaries within a batch.
- Ensure idempotent processing.
- Avoid advancing watermarks after failures.
- Handle late-arriving updates.
- Capture deletions through a dedicated mechanism if required.
- Maintain batch-level audit information.

A timestamp column alone cannot identify hard deletes. Delete handling will require additional source metadata or change-data-capture functionality.

---

# 9. Staging Layer

**Status: Implemented**

The warehouse staging schema contains four raw incremental
data staging tables.

| Source Table | Staging Table |
|---|---|
| source.customers | staging.stg_customers |
| source.products | staging.stg_products |
| source.orders | staging.stg_orders |
| source.order_items | staging.stg_order_items |

Each staging record maintains:

- batch_id: ETL execution identifier.
- extracted_at: Extraction timestamp.
- updated_at: Original source modification timestamp.

The composite primary key consists of the batch identifier
and source primary key.

SQL initialization:

scripts/sql/warehouse/003_create_staging_tables.sql

Execution:

    bash scripts/setup_staging_tables.sh

Staging tables are ready for incremental extraction.

---

# 10. Data Warehouse Design

**Status: Planned**

The target warehouse will follow a dimensional modelling approach using a star schema.

## 10.1 Proposed Dimension Tables

| Table | Purpose |
|---|---|
| dim_customer | Customer attributes and history |
| dim_product | Product attributes |
| dim_date | Calendar attributes |

## 10.2 Proposed Fact Table

| Table | Purpose |
|---|---|
| fact_sales | Order-item-level sales transactions |

## 10.3 Fact Table Grain

The fact table grain will be:

**One record per order item.**

Proposed measures:

- Quantity
- Unit price
- Gross sales
- Discount amount
- Net sales

## 10.4 Proposed Star Schema

```mermaid
flowchart TB

    C["dim_customer"]
    P["dim_product"]
    D["dim_date"]
    F["fact_sales"]

    C --> F
    P --> F
    D --> F
```

The actual keys, constraints and transformation logic will be defined during warehouse implementation.

---

# 11. Slowly Changing Dimensions

**Status: Planned**

The project will demonstrate two SCD strategies.

| Entity | Strategy | Business Purpose |
|---|---|---|
| Customer | SCD Type 2 | Preserve historical customer attributes |
| Product | SCD Type 1 | Maintain the latest product attributes |

## SCD Type 1

Existing dimension records are updated when attributes change.

Previous attribute values are not retained.

## SCD Type 2

When tracked customer attributes change:

1. Expire the current dimension record.
2. Set its effective end date.
3. Insert a new dimension version.
4. Mark the new version as current.

Proposed metadata:

- effective_start_date
- effective_end_date
- is_current
- version_number

The exact implementation will be documented after the dimension tables are created.

---

# 12. ETL Workflow Orchestration

**Status: Planned**

Apache Airflow will be used to schedule and monitor ETL workflows.

## Proposed Pipeline Sequence

```text
START
  |
  v
CHECK SOURCE DATABASE
  |
  v
RUN SOURCE VALIDATION
  |
  v
READ WATERMARKS
  |
  v
EXTRACT SOURCE DATA
  |
  v
LOAD STAGING
  |
  v
TRANSFORM DATA
  |
  v
LOAD DIMENSIONS
  |
  v
LOAD FACT TABLES
  |
  v
RUN TARGET VALIDATION
  |
  v
UPDATE ETL AUDIT
  |
  v
COMPLETE
```

Airflow will manage:

- Scheduling.
- Task dependencies.
- Retries.
- Execution monitoring.
- Failure notifications.

The DAG design and task dependencies will be documented when implemented.

---

# 13. Logging, Auditing and Monitoring

**Status: Application validation logging implemented; database audit framework planned.**

## 13.1 Application Logging

Python logging will capture:

- Execution start and end.
- Database connectivity.
- Extracted record counts.
- Loaded record counts.
- Processing duration.
- Validation outcomes.
- Exceptions and failures.

## 13.2 Proposed Audit Schema

The warehouse already contains:

```text
commerce_warehouse.audit
```

Proposed audit entities:

| Table | Purpose |
|---|---|
| etl_run_history | Pipeline execution history |
| etl_watermarks | Last successful extraction positions |
| etl_table_metrics | Per-table processing statistics |
| data_quality_results | Data validation outcomes |

## 13.3 Monitoring Objectives

The monitoring framework should make it possible to answer:

- When did the pipeline start?
- When did it finish?
- How many records were extracted?
- How many records were loaded?
- Did any records fail validation?
- Which task failed?
- Can the pipeline be restarted safely?

### ETL Metadata Management

The warehouse audit schema maintains two metadata tables.

**audit.etl_watermarks**

Maintains a composite extraction position consisting of
the last successful updated_at timestamp and primary key
for each source table.

**audit.etl_run_history**

Maintains execution identifiers, start/end timestamps,
pipeline status, extracted records, loaded records and
error details.

Four source entities are initialized:

- customers
- products
- orders
- order_items

The metadata tables are created using:

scripts/sql/warehouse/002_create_etl_metadata.sql

Execution:

    bash scripts/setup_etl_metadata.sh

Status: Implemented and initialized.

---

# 14. Error Handling and Recovery

The ETL framework will implement structured failure handling.

| Failure Scenario | Expected Handling |
|---|---|
| Source database unavailable | Fail execution and retry |
| Extraction failure | Retain previous watermark |
| Transformation failure | Do not commit affected batch |
| Data quality failure | Flag and stop affected processing |
| Duplicate records | Apply idempotent loading strategy |
| Invalid records | Reject or quarantine according to agreed rules |
| Partial failure | Recover from the last committed processing boundary |

**Core principle:** A failed batch must not be treated as successfully processed.

Every retry must be designed to avoid duplicate or inconsistent warehouse records.

---

# 15. Repository Structure

The repository is organised to separate application code, database scripts, infrastructure and testing.

```text
commerce-etl-pipeline/
│
├── README.md
├── requirements.txt
├── requirements-dev.txt
├── .gitignore
├── .env.example
│
├── .github/
│   └── workflows/
│
├── config/
│
├── data/
│   └── sample/
│
├── dags/
│
├── logs/
│
├── scripts/
│   ├── docker-compose.yml
│   ├── setup_project.sh
│   ├── install_python_dependencies.sh
│   ├── setup_database.sh
│   ├── generate_source_data.py
│   ├── seed_source_data.sh
│   ├── validate_source_data.py
│   ├── run_source_quality_checks.sh
│   │
│   └── sql/
│       ├── source/
│       ├── warehouse/
│       └── validation/
│
├── src/
│   └── etl/
│
└── tests/
```

## Directory Responsibilities

| Directory | Responsibility |
|---|---|
| scripts/ | Setup and execution scripts |
| scripts/sql/source/ | Source database DDL |
| scripts/sql/warehouse/ | Warehouse schema DDL |
| scripts/sql/validation/ | Data quality SQL |
| src/etl/ | ETL application logic |
| dags/ | Airflow DAG definitions |
| tests/ | Automated tests |
| config/ | Application configuration |
| data/sample/ | Sample datasets |
| logs/ | Generated execution and validation reports |
| .github/workflows/ | GitHub Actions automation |

---

# 16. Environment Configuration

Database credentials are maintained in the root-level `.env` file.

The `.env.example` file provides the configuration template.

Expected environment variables:

```env
SOURCE_DB_PASSWORD=
WAREHOUSE_DB_PASSWORD=

SOURCE_DB_HOST=localhost
SOURCE_DB_PORT=5433
SOURCE_DB_NAME=commerce_source

WAREHOUSE_DB_HOST=localhost
WAREHOUSE_DB_PORT=5434
WAREHOUSE_DB_NAME=commerce_warehouse

DB_USER=etl_user
```

Do not commit `.env` or expose database passwords in logs, SQL files or source code.

The actual database host and credentials must match the active Codespaces and Docker configuration.

---

# 17. Installation and Execution Guide

All commands below should be executed from the repository root in the GitHub Codespaces terminal.

## 17.1 Python Environment Setup

```bash
bash scripts/install_python_dependencies.sh
```

This script:

1. Verifies Python.
2. Creates `.venv`.
3. Installs Python dependencies.
4. Validates installed packages.

## 17.2 Database Setup

```bash
bash scripts/setup_database.sh
```

This script:

1. Validates Docker Compose configuration.
2. Creates `.env` from `.env.example` if missing.
3. Starts both PostgreSQL containers.
4. Waits for database availability.
5. Verifies database schemas.

## 17.3 Generate Source Data

```bash
bash scripts/seed_source_data.sh
```

## 17.4 Execute Data Quality Validation

```bash
bash scripts/run_source_quality_checks.sh
```

## 17.5 Check Database Container Status

```bash
docker compose \
  --env-file .env \
  -f scripts/docker-compose.yml \
  ps
```

## 17.6 Check Source Record Counts

```bash
docker compose \
  --env-file .env \
  -f scripts/docker-compose.yml \
  exec -T source-db \
  psql -U etl_user -d commerce_source \
  -c "SELECT 'customers' AS table_name, COUNT(*) FROM source.customers
      UNION ALL
      SELECT 'products', COUNT(*) FROM source.products
      UNION ALL
      SELECT 'orders', COUNT(*) FROM source.orders
      UNION ALL
      SELECT 'order_items', COUNT(*) FROM source.order_items;"
```

---

# 18. Data Engineering Development Standards

All new pipeline components should follow these principles.

### Code Management

- Maintain reusable Python modules.
- Keep SQL separate from Python logic.
- Avoid hardcoded credentials.
- Use configuration files for environment-specific values.
- Maintain reusable execution scripts.

### Data Processing

- Prefer batch processing for large datasets.
- Use parameterised SQL.
- Implement transaction management.
- Design incremental loads to be idempotent.
- Preserve source-to-target traceability.

### Data Quality

- Validate source data before transformation.
- Validate target data after loading.
- Maintain explicit business rules.
- Capture failed validation results.
- Avoid silently discarding invalid records.

### Reliability

- Implement structured logging.
- Handle exceptions appropriately.
- Use safe retry mechanisms.
- Maintain execution audit information.
- Never advance a watermark after a failed batch.

### Documentation

- Update this README whenever a major component changes.
- Keep architecture diagrams aligned with implementation.
- Document the actual data flow.
- Record important design decisions.
- Distinguish implemented functionality from planned work.

---

# 19. Implementation Status and Roadmap

| Milestone | Component | Status |
|---|---|---|
| 1 | GitHub repository and Codespaces setup | Completed |
| 2 | Python environment and dependencies | Completed |
| 3 | Project structure and reusable scripts | Completed |
| 4 | PostgreSQL source and warehouse databases | Completed |
| 5 | Source database schema | Completed |
| 6 | Synthetic source data generation | Completed |
| 7 | Source data quality framework | Completed |
| 8 | Incremental extraction and watermarks | Upcoming |
| 8.1 | ETL watermark and audit metadata | Completed |
| 8.2.1 | Staging table initialization | Completed |
| 8.2.2 | Database connection manager | Upcoming |
| 8.2.3 | Watermark management module | Upcoming |
| 8.2.4 | Incremental extraction engine | Upcoming |
| 8.2 | Incremental extraction engine | Upcoming |
| 8.3 | Staging table loading | Upcoming |
| 9 | Staging table implementation | Upcoming |
| 10 | Transformation framework | Upcoming |
| 11 | Dimensional data warehouse | Upcoming |
| 12 | SCD Type 1 and Type 2 | Upcoming |
| 13 | ETL audit framework | Upcoming |
| 14 | Apache Airflow orchestration | Upcoming |
| 15 | Target data quality and reconciliation | Upcoming |
| 16 | Automated integration testing | Upcoming |
| 17 | Operational monitoring and recovery | Upcoming |

The implementation status must be updated as milestones are completed and verified.

---

# 20. Official Technical References

The following official documentation is recommended for engineers working on this project.

| Technology | Official Reference |
|---|---|
| Python 3.14 | [Python Documentation](https://docs.python.org/3.14/) |
| PostgreSQL 16 | [PostgreSQL Documentation](https://www.postgresql.org/docs/16/) |
| Docker Compose | [Docker Compose Documentation](https://docs.docker.com/compose/) |
| GitHub Codespaces | [GitHub Codespaces Documentation](https://docs.github.com/en/codespaces) |
| GitHub Source Control | [GitHub Documentation](https://docs.github.com/en) |
| Psycopg 3 | [Psycopg Documentation](https://www.psycopg.org/psycopg3/docs/) |
| SQLAlchemy | [SQLAlchemy 2.0 Documentation](https://docs.sqlalchemy.org/en/20/) |
| Pandas | [Pandas Documentation](https://pandas.pydata.org/docs/) |
| Faker | [Faker Documentation](https://faker.readthedocs.io/en/stable/) |
| Pytest | [Pytest Documentation](https://docs.pytest.org/en/stable/) |
| Apache Airflow | [Apache Airflow Documentation](https://airflow.apache.org/docs/apache-airflow/stable/) |

These references should be used for official syntax, configuration, compatibility and implementation guidance.

---

## Document Ownership and Maintenance

This README is the single engineering reference document for the Commerce ETL Pipeline.

It serves three purposes:

1. **Onboarding:** Help a new Data Engineer understand the platform.
2. **Technical Reference:** Explain architecture, data models and pipeline logic.
3. **Operations Guide:** Explain setup, execution, validation and troubleshooting.

All major engineering changes must be reflected in this document.

The documentation must always distinguish between what is implemented, what has been tested and what remains planned.

**End of Engineering Guide**
# commerce-etl-pipeline
End-to-end E-commerce ETL Pipeline using Python, SQL, PostgreSQL and Airflow

## Python Environment Setup

This project uses an isolated Python virtual environment.

### Install dependencies

Run:

    bash scripts/install_python_dependencies.sh

The script automatically:

1. Checks the Python version.
2. Creates the virtual environment.
3. Upgrades pip.
4. Installs project dependencies.
5. Validates installed packages.

### Activate the environment

    source .venv/bin/activate

### Exit the environment

    deactivate

## Source Data Generation

The project uses Faker to generate reproducible
synthetic e-commerce source data.

### Initial dataset

| Table | Records |
|---|---:|
| Customers | 1,000 |
| Products | 200 |
| Orders | 5,000 |
| Order Items | 10,000–15,000 |

### Execute data generation

Run:

    bash scripts/seed_source_data.sh

### Features

- Deterministic data generation.
- PostgreSQL connectivity using Psycopg 3.
- Transaction-based loading.
- Duplicate prevention using ON CONFLICT.
- Referential integrity.
- Database record count validation.    
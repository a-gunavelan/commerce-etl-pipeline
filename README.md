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
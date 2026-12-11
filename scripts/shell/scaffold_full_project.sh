
#!/usr/bin/env bash
# Idempotent scaffold for the commerce-etl-pipeline repository.
# Existing files are preserved. Only missing directories/files are created.
# Run from any directory with: bash scripts/scaffold_full_project.sh

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CREATED_COUNT=0
KEPT_COUNT=0

write_file() {
    local relative_path="$1"
    local target="$PROJECT_ROOT/$relative_path"
    mkdir -p "$(dirname "$target")"

    if [[ -e "$target" ]]; then
        cat >/dev/null
        printf 'KEEP     %s\n' "$relative_path"
        KEPT_COUNT=$((KEPT_COUNT + 1))
    else
        cat > "$target"
        printf 'CREATE   %s\n' "$relative_path"
        CREATED_COUNT=$((CREATED_COUNT + 1))
    fi
}

create_dir() {
    local relative_path="$1"
    mkdir -p "$PROJECT_ROOT/$relative_path"
}

printf '\n==============================================\n'
printf ' COMMERCE ETL PROJECT - FULL SCAFFOLD\n'
printf '==============================================\n'
printf 'Project root: %s\n\n' "$PROJECT_ROOT"

# -----------------------------------------------------------------------------
# 1. Complete planned directory structure
# -----------------------------------------------------------------------------
for dir in \
    src/etl/config \
    src/etl/database \
    src/etl/extract \
    src/etl/transform \
    src/etl/load \
    src/etl/metadata \
    src/etl/pipeline \
    src/etl/quality \
    src/etl/utils \
    scripts/sql/source \
    scripts/sql/warehouse \
    scripts/sql/validation \
    tests/unit \
    tests/integration \
    tests/fixtures \
    dags \
    config \
    data/sample \
    logs; do
    create_dir "$dir"
done

# -----------------------------------------------------------------------------
# 2. Python package markers
# -----------------------------------------------------------------------------
for file in \
    src/etl/__init__.py \
    src/etl/config/__init__.py \
    src/etl/database/__init__.py \
    src/etl/extract/__init__.py \
    src/etl/transform/__init__.py \
    src/etl/load/__init__.py \
    src/etl/metadata/__init__.py \
    src/etl/pipeline/__init__.py \
    src/etl/quality/__init__.py \
    src/etl/utils/__init__.py \
    tests/__init__.py \
    tests/unit/__init__.py \
    tests/integration/__init__.py; do
    write_file "$file" <<'EOF'
"""Package marker."""
EOF
done

# -----------------------------------------------------------------------------
# 3. Core configuration and reusable database connections
# -----------------------------------------------------------------------------
write_file src/etl/config/settings.py <<'PYTHON'
"""Centralized application and database configuration."""

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")


def get_database_config(database: str) -> dict:
    """Return psycopg connection arguments for source or warehouse."""
    if database == "source":
        config = {
            "host": os.getenv("SOURCE_DB_HOST", "localhost"),
            "port": int(os.getenv("SOURCE_DB_PORT", "5433")),
            "dbname": os.getenv("SOURCE_DB_NAME", "commerce_source"),
            "user": os.getenv("DB_USER", "etl_user"),
            "password": os.getenv("SOURCE_DB_PASSWORD"),
        }
    elif database == "warehouse":
        config = {
            "host": os.getenv("WAREHOUSE_DB_HOST", "localhost"),
            "port": int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
            "dbname": os.getenv("WAREHOUSE_DB_NAME", "commerce_warehouse"),
            "user": os.getenv("DB_USER", "etl_user"),
            "password": os.getenv("WAREHOUSE_DB_PASSWORD"),
        }
    else:
        raise ValueError(f"Unsupported database: {database}")

    if not config["password"]:
        raise ValueError(f"Missing password for {database} database.")
    return config
PYTHON

write_file src/etl/database/connection.py <<'PYTHON'
"""Reusable PostgreSQL connection manager."""

import logging
from contextlib import contextmanager

import psycopg

from etl.config.settings import get_database_config

logger = logging.getLogger(__name__)


@contextmanager
def get_db_connection(database: str):
    """Yield a PostgreSQL connection and always close it afterwards.

    Transaction commits/rollbacks are deliberately controlled by callers.
    """
    connection = None
    try:
        config = get_database_config(database)
        logger.info("Connecting to %s database.", database)
        connection = psycopg.connect(**config)
        logger.info("Successfully connected to %s database.", database)
        yield connection
    except Exception:
        logger.exception("Database operation failed: %s", database)
        raise
    finally:
        if connection is not None:
            connection.close()
            logger.info("Closed %s database connection.", database)
PYTHON

# -----------------------------------------------------------------------------
# 4. ETL implementation modules (created as deliberate implementation points)
# -----------------------------------------------------------------------------
write_file src/etl/extract/source_extractor.py <<'PYTHON'
"""Extract changed source records using the persisted ETL watermark.

Implementation milestone: incremental extraction. Keep source reads read-only;
return bounded batches and do not advance a watermark from this module.
"""


class SourceExtractor:
    """Read source entities in deterministic, restartable batches."""

    pass
PYTHON

write_file src/etl/transform/customer_transformer.py <<'PYTHON'
"""Validate and normalize customer records before dimension loading."""


class CustomerTransformer:
    """Apply customer data type, nullability, and business-rule transforms."""

    pass
PYTHON

write_file src/etl/transform/product_transformer.py <<'PYTHON'
"""Validate and normalize product records before dimension loading."""


class ProductTransformer:
    """Apply product data type and business-rule transforms."""

    pass
PYTHON

write_file src/etl/transform/order_transformer.py <<'PYTHON'
"""Validate and normalize order header records."""


class OrderTransformer:
    """Apply order-level transformations and referential checks."""

    pass
PYTHON

write_file src/etl/transform/order_item_transformer.py <<'PYTHON'
"""Validate and normalize order line-item records."""


class OrderItemTransformer:
    """Apply line-item transformations and derived measures."""

    pass
PYTHON

write_file src/etl/load/staging_loader.py <<'PYTHON'
"""Load extracted batches into warehouse staging tables idempotently."""


class StagingLoader:
    """Persist a batch in staging using its batch ID and source keys."""

    pass
PYTHON

write_file src/etl/load/dimension_loader.py <<'PYTHON'
"""Load customer and product dimensions, including SCD Type 2 history."""


class DimensionLoader:
    """Maintain effective-dated dimension records in the warehouse."""

    pass
PYTHON

write_file src/etl/load/fact_loader.py <<'PYTHON'
"""Load the order-item-grain sales fact table."""


class FactLoader:
    """Resolve dimension keys and load fact rows idempotently."""

    pass
PYTHON

write_file src/etl/metadata/watermark_manager.py <<'PYTHON'
"""Read and advance per-entity ETL watermarks after successful loads.

Use a deterministic cursor and an overlap/replay strategy for late-arriving or
same-timestamp changes. Advance only after the corresponding warehouse work
has committed successfully.
"""


class WatermarkManager:
    """Manage durable incremental extraction checkpoints."""

    pass
PYTHON

write_file src/etl/metadata/run_tracker.py <<'PYTHON'
"""Track ETL run lifecycle and row-count/error metrics."""


class RunTracker:
    """Create RUNNING, SUCCESS, and FAILED audit records."""

    pass
PYTHON

write_file src/etl/quality/warehouse_checks.py <<'PYTHON'
"""Run post-load warehouse integrity and reconciliation checks."""


class WarehouseQualityChecks:
    """Check keys, relationships, duplicates, and measure reconciliation."""

    pass
PYTHON

write_file src/etl/pipeline/incremental_pipeline.py <<'PYTHON'
"""Coordinate an end-to-end incremental ETL run.

The intended sequence is: create run -> read watermark -> extract -> stage ->
transform -> load dimensions/facts -> validate -> commit -> advance watermark
-> mark run successful. Failures must be recorded and safely replayable.
"""


class IncrementalPipeline:
    """Orchestrate a restartable incremental batch for one source entity."""

    pass
PYTHON

write_file src/etl/utils/logging_config.py <<'PYTHON'
"""Configure consistent console and file logging for ETL execution."""

import logging
from pathlib import Path


def configure_logging(level: str = "INFO") -> None:
    """Configure root logging; create the repository log directory."""
    project_root = Path(__file__).resolve().parents[3]
    log_dir = project_root / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "etl.log"

    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(log_file)],
        force=True,
    )
PYTHON

write_file src/etl/main.py <<'PYTHON'
"""Command-line entry point for the Commerce ETL pipeline."""

import argparse

from etl.utils.logging_config import configure_logging


def main() -> None:
    parser = argparse.ArgumentParser(description="Commerce incremental ETL")
    parser.add_argument(
        "--entity",
        choices=("customers", "products", "orders", "order_items", "all"),
        default="all",
        help="Source entity to process (default: all).",
    )
    args = parser.parse_args()
    configure_logging()
    raise NotImplementedError(
        f"ETL execution for '{args.entity}' will be implemented in the pipeline milestone."
    )


if __name__ == "__main__":
    main()
PYTHON

# -----------------------------------------------------------------------------
# 5. Runtime configuration files
# -----------------------------------------------------------------------------
write_file config/pipeline.yaml <<'YAML'
# Runtime defaults for the incremental Commerce ETL pipeline.
pipeline:
  name: commerce_incremental_etl
  batch_size: 1000
  entities:
    - customers
    - products
    - orders
    - order_items

incremental:
  # The implementation will use a replay-safe cursor/overlap policy.
  overlap_seconds: 300
  timestamp_column: updated_at

warehouse:
  customer_dimension: dim_customers
  product_dimension: dim_products
  sales_fact: fact_order_items
  fact_grain: one row per order item

logging:
  level: INFO
YAML

write_file config/quality_rules.yaml <<'YAML'
# Data quality expectations; executable checks will be implemented in src/etl/quality.
source:
  customers:
    primary_key: customer_id
    required_columns: [customer_id, email, created_at, updated_at]
  products:
    primary_key: product_id
    required_columns: [product_id, product_name, price, created_at, updated_at]
  orders:
    primary_key: order_id
    required_columns: [order_id, customer_id, order_date, status, updated_at]
  order_items:
    primary_key: order_item_id
    required_columns: [order_item_id, order_id, product_id, quantity, unit_price]
warehouse:
  require_unique_business_keys: true
  require_valid_dimension_references: true
  require_non_negative_measures: true
YAML

# -----------------------------------------------------------------------------
# 6. Future warehouse SQL migration slots (existing SQL is never replaced)
# -----------------------------------------------------------------------------
write_file scripts/sql/warehouse/004_create_dimensions.sql <<'SQL'
-- TODO: Create dim_customers and dim_products.
-- Planned design: surrogate primary keys, source business keys, effective
-- start/end timestamps, current-row indicator, and SCD Type 2 change handling.
SQL

write_file scripts/sql/warehouse/005_create_facts.sql <<'SQL'
-- TODO: Create dim_date and fact_order_items.
-- Fact grain: one row per source order_item_id. Include order/customer/product
-- dimension keys, order date key, quantity, unit price, discount, and net sales.
SQL

write_file scripts/sql/warehouse/006_create_warehouse_indexes.sql <<'SQL'
-- TODO: Add indexes for dimension business keys, current-row lookups,
-- fact foreign keys, order identifiers, and common reporting date filters.
SQL

write_file scripts/sql/validation/002_warehouse_data_quality.sql <<'SQL'
-- TODO: Add warehouse checks for duplicate business keys, invalid dimension
-- references, multiple current SCD rows, null required attributes, and
-- reconciliation of order-item counts and sales measures.
SQL

# -----------------------------------------------------------------------------
# 7. Tests: configuration unit tests and database integration tests
# -----------------------------------------------------------------------------
write_file tests/conftest.py <<'PYTHON'
"""Shared pytest setup for importing the src-layout application package."""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
PYTHON

write_file tests/unit/test_settings.py <<'PYTHON'
"""Unit tests for centralized database configuration."""

import pytest

from etl.config.settings import get_database_config


def test_source_database_config(monkeypatch):
    monkeypatch.setenv("SOURCE_DB_PASSWORD", "test-source-password")
    config = get_database_config("source")
    assert config["dbname"] == "commerce_source"
    assert config["port"] == 5433
    assert config["password"] == "test-source-password"


def test_warehouse_database_config(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_DB_PASSWORD", "test-warehouse-password")
    config = get_database_config("warehouse")
    assert config["dbname"] == "commerce_warehouse"
    assert config["port"] == 5434
    assert config["password"] == "test-warehouse-password"


def test_unsupported_database_is_rejected():
    with pytest.raises(ValueError, match="Unsupported database"):
        get_database_config("unknown")


def test_missing_password_is_rejected(monkeypatch):
    monkeypatch.delenv("SOURCE_DB_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="Missing password"):
        get_database_config("source")
PYTHON

write_file tests/test_database_connection.py <<'PYTHON'
"""Integration tests; both PostgreSQL containers must be running."""

from etl.database.connection import get_db_connection


def test_source_database_connection():
    with get_db_connection("source") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            assert cursor.fetchone()[0] == "commerce_source"


def test_warehouse_database_connection():
    with get_db_connection("warehouse") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            assert cursor.fetchone()[0] == "commerce_warehouse"
PYTHON

# -----------------------------------------------------------------------------
# 8. Reusable shell entry points for tests and future ETL execution
# -----------------------------------------------------------------------------
write_file scripts/test_database_connections.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON="$PROJECT_ROOT/.venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found. Run scripts/install_python_dependencies.sh first." >&2
    exit 1
fi

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
"$PYTHON" -m pytest tests/test_database_connection.py -v
BASH

write_file scripts/run_unit_tests.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON="$PROJECT_ROOT/.venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found. Run scripts/install_python_dependencies.sh first." >&2
    exit 1
fi

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
"$PYTHON" -m pytest tests/unit -v
BASH

write_file scripts/run_all_tests.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON="$PROJECT_ROOT/.venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found. Run scripts/install_python_dependencies.sh first." >&2
    exit 1
fi

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
"$PYTHON" -m pytest tests -v
BASH

write_file scripts/run_incremental_etl.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON="$PROJECT_ROOT/.venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found. Run scripts/install_python_dependencies.sh first." >&2
    exit 1
fi

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
exec "$PYTHON" -m etl.main "$@"
BASH

write_file scripts/setup_warehouse_model.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$PROJECT_ROOT/.env"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "ERROR: .env not found. Run the project/database setup first." >&2
    exit 1
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")
for sql_file in \
    "$SCRIPT_DIR/sql/warehouse/004_create_dimensions.sql" \
    "$SCRIPT_DIR/sql/warehouse/005_create_facts.sql" \
    "$SCRIPT_DIR/sql/warehouse/006_create_warehouse_indexes.sql"; do
    if [[ ! -f "$sql_file" ]]; then
        echo "ERROR: Missing SQL migration: $sql_file" >&2
        exit 1
    fi
    echo "Applying $(basename "$sql_file")"
    "${COMPOSE[@]}" exec -T warehouse-db psql -U etl_user -d commerce_warehouse -v ON_ERROR_STOP=1 < "$sql_file"
done

echo "WAREHOUSE MODEL SETUP COMPLETED"
BASH

write_file scripts/run_warehouse_quality_checks.sh <<'BASH'
#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$PROJECT_ROOT/.env"
SQL_FILE="$SCRIPT_DIR/sql/validation/002_warehouse_data_quality.sql"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "ERROR: .env not found. Run the project/database setup first." >&2
    exit 1
fi
if [[ ! -f "$SQL_FILE" ]]; then
    echo "ERROR: Warehouse quality SQL file not found: $SQL_FILE" >&2
    exit 1
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f "$SCRIPT_DIR/docker-compose.yml")
"${COMPOSE[@]}" exec -T warehouse-db psql -U etl_user -d commerce_warehouse -v ON_ERROR_STOP=1 < "$SQL_FILE"
BASH

# -----------------------------------------------------------------------------
# 9. Orchestration placeholder. Airflow DAG code is added in its own milestone.
# -----------------------------------------------------------------------------
write_file dags/commerce_etl_dag.py <<'PYTHON'
"""Airflow orchestration entry point (to be implemented in orchestration phase).

The DAG will invoke the same tested application entry point as
scripts/run_incremental_etl.sh; business logic must remain in src/etl, not here.
"""

# Keep this module import-safe until Apache Airflow is added to the runtime.
PYTHON

# -----------------------------------------------------------------------------
# 10. Make generated shell scripts executable
# -----------------------------------------------------------------------------
for file in \
    scripts/test_database_connections.sh \
    scripts/run_unit_tests.sh \
    scripts/run_all_tests.sh \
    scripts/run_incremental_etl.sh \
    scripts/setup_warehouse_model.sh \
    scripts/run_warehouse_quality_checks.sh; do
    if [[ -f "$PROJECT_ROOT/$file" ]]; then
        chmod +x "$PROJECT_ROOT/$file"
    fi
done

printf '\n==============================================\n'
printf ' SCAFFOLD COMPLETED\n'
printf ' Created missing files: %s\n' "$CREATED_COUNT"
printf ' Preserved existing files: %s\n' "$KEPT_COUNT"
printf '\nNext checks:\n'
printf '  1. bash scripts/run_unit_tests.sh\n'
printf '  2. Start both database containers, then run:\n'
printf '     bash scripts/test_database_connections.sh\n'
printf '\nNote: ETL, SCD Type 2, warehouse SQL, quality, and Airflow\n'
printf 'modules are intentionally scaffolded for implementation in\n'
printf 'separate tested milestones. This script does not run ETL.\n'
printf '==============================================\n'
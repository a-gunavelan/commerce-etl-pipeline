#!/usr/bin/env bash

set -euo pipefail

# ==========================================
# POSTGRESQL DATABASE SETUP
# ==========================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
ENV_FILE="$PROJECT_ROOT/.env"

cd "$PROJECT_ROOT"

echo "===================================="
echo " POSTGRESQL DATABASE SETUP"
echo "===================================="

# Check Docker
if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: Docker is unavailable."
    exit 1
fi

# Check configuration files
if [ ! -f "$COMPOSE_FILE" ]; then
    echo "ERROR: docker-compose.yml not found."
    exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "Creating environment configuration..."
    cp "$PROJECT_ROOT/.env.example" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
fi

# Check SQL initialization files
if [ ! -f "$SCRIPT_DIR/sql/source/001_create_source_schema.sql" ]; then
    echo "ERROR: Source SQL file not found."
    exit 1
fi

if [ ! -f "$SCRIPT_DIR/sql/warehouse/001_create_warehouse_schemas.sql" ]; then
    echo "ERROR: Warehouse SQL file not found."
    exit 1
fi

# Define Docker Compose command
COMPOSE=(
    docker compose
    --env-file "$ENV_FILE"
    -f "$COMPOSE_FILE"
)

echo "Validating Docker Compose configuration..."

"${COMPOSE[@]}" config -q

# Start databases
echo "Starting PostgreSQL databases..."

"${COMPOSE[@]}" up -d source-db warehouse-db

# Wait for source database
echo "Waiting for source database..."

SOURCE_READY=false

for attempt in {1..30}; do
    if "${COMPOSE[@]}" exec -T source-db \
        pg_isready -U etl_user -d commerce_source; then
        SOURCE_READY=true
        break
    fi
    sleep 2
done

if [ "$SOURCE_READY" != true ]; then
    echo "ERROR: Source database failed to start."
    exit 1
fi

# Wait for warehouse database
echo "Waiting for warehouse database..."

WAREHOUSE_READY=false

for attempt in {1..30}; do
    if "${COMPOSE[@]}" exec -T warehouse-db \
        pg_isready -U etl_user -d commerce_warehouse; then
        WAREHOUSE_READY=true
        break
    fi
    sleep 2
done

if [ "$WAREHOUSE_READY" != true ]; then
    echo "ERROR: Warehouse database failed to start."
    exit 1
fi

# Verify source schema
echo "Checking source schema..."

"${COMPOSE[@]}" exec -T source-db \
    psql -U etl_user -d commerce_source \
    -c "SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name = 'source';"

# Verify warehouse schemas
echo "Checking warehouse schemas..."

"${COMPOSE[@]}" exec -T warehouse-db \
    psql -U etl_user -d commerce_warehouse \
    -c "SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name IN ('staging', 'dw', 'audit')
        ORDER BY schema_name;"

echo "===================================="
echo " DATABASE SETUP COMPLETED"
echo "===================================="
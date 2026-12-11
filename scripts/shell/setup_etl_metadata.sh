#!/usr/bin/env bash

set -euo pipefail

# ==========================================
# ETL METADATA SETUP
# ==========================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
ENV_FILE="$PROJECT_ROOT/.env"

SQL_FILE="$SCRIPT_DIR/sql/warehouse/002_create_etl_metadata.sql"

cd "$PROJECT_ROOT"

echo "======================================"
echo " ETL METADATA INITIALIZATION"
echo "======================================"

# Validate configuration

if [ ! -f "$COMPOSE_FILE" ]; then
    echo "ERROR: Docker Compose file not found."
    exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "ERROR: .env file not found."
    exit 1
fi

if [ ! -f "$SQL_FILE" ]; then
    echo "ERROR: ETL metadata SQL file not found."
    exit 1
fi

# Check warehouse availability

COMPOSE=(
    docker compose
    --env-file "$ENV_FILE"
    -f "$COMPOSE_FILE"
)

if ! "${COMPOSE[@]}" exec -T warehouse-db \
    pg_isready -U etl_user -d commerce_warehouse; then

    echo "ERROR: Warehouse database is unavailable."
    echo "Start databases using bash scripts/setup_database.sh"
    exit 1
fi

# Execute metadata SQL

echo "Creating ETL metadata tables..."

"${COMPOSE[@]}" exec -T warehouse-db \
    psql -v ON_ERROR_STOP=1 \
    -U etl_user \
    -d commerce_warehouse \
    < "$SQL_FILE"

echo ""
echo "======================================"
echo " ETL METADATA SETUP COMPLETED"
echo "======================================"
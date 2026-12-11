#!/usr/bin/env bash

set -euo pipefail

# ==========================================
# STAGING TABLE INITIALIZATION
# ==========================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
ENV_FILE="$PROJECT_ROOT/.env"

SQL_FILE="$SCRIPT_DIR/sql/warehouse/003_create_staging_tables.sql"

cd "$PROJECT_ROOT"

echo "======================================"
echo " STAGING TABLE INITIALIZATION"
echo "======================================"

if [ ! -f "$COMPOSE_FILE" ]; then
    echo "ERROR: Docker Compose configuration missing."
    exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "ERROR: Environment configuration missing."
    exit 1
fi

if [ ! -f "$SQL_FILE" ]; then
    echo "ERROR: Staging SQL file missing."
    exit 1
fi

COMPOSE=(
    docker compose
    --env-file "$ENV_FILE"
    -f "$COMPOSE_FILE"
)

echo "Checking warehouse database..."

"${COMPOSE[@]}" exec -T warehouse-db \
    pg_isready -U etl_user -d commerce_warehouse

echo "Creating staging tables..."

"${COMPOSE[@]}" exec -T warehouse-db \
    psql -v ON_ERROR_STOP=1 \
    -U etl_user \
    -d commerce_warehouse \
    < "$SQL_FILE"

echo ""
echo "======================================"
echo " STAGING TABLE SETUP COMPLETED"
echo "======================================"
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

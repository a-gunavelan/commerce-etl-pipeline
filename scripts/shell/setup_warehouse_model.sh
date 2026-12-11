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

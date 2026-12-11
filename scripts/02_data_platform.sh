#!/usr/bin/env bash
# Manage the two-PostgreSQL data platform, SQL migrations, source data and checks.
# Commands: up | down | status | init | seed | quality | bootstrap
# Run: bash scripts/02_data_platform.sh bootstrap

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"
export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"

ENV_FILE="$PROJECT_ROOT/.env"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
PYTHON="$PROJECT_ROOT/.venv/bin/python"
ACTION="${1:-bootstrap}"

fail() { echo "ERROR: $*" >&2; exit 1; }

[[ -f "$ENV_FILE" ]] || fail ".env is missing. Run scripts/01_repository_setup.sh first."
[[ -x "$PYTHON" ]] || fail ".venv is missing. Run scripts/01_repository_setup.sh first."
command -v docker >/dev/null 2>&1 || fail "Docker is required for database operations."

# Compose is stored under scripts/, and all relative bind mounts are resolved
# relative to this compose file location.
if [[ ! -f "$COMPOSE_FILE" ]]; then
  cat > "$COMPOSE_FILE" <<'YAML'
services:
  source-db:
    image: postgres:16
    container_name: commerce_source_db
    restart: unless-stopped
    environment:
      POSTGRES_DB: ${SOURCE_DB_NAME:-commerce_source}
      POSTGRES_USER: ${DB_USER:-etl_user}
      POSTGRES_PASSWORD: ${SOURCE_DB_PASSWORD:?Set SOURCE_DB_PASSWORD in .env}
    ports:
      - "${SOURCE_DB_PORT:-5433}:5432"
    volumes:
      - commerce_source_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${DB_USER:-etl_user} -d ${SOURCE_DB_NAME:-commerce_source}"]
      interval: 5s
      timeout: 5s
      retries: 20

  warehouse-db:
    image: postgres:16
    container_name: commerce_warehouse_db
    restart: unless-stopped
    environment:
      POSTGRES_DB: ${WAREHOUSE_DB_NAME:-commerce_warehouse}
      POSTGRES_USER: ${DB_USER:-etl_user}
      POSTGRES_PASSWORD: ${WAREHOUSE_DB_PASSWORD:?Set WAREHOUSE_DB_PASSWORD in .env}
    ports:
      - "${WAREHOUSE_DB_PORT:-5434}:5432"
    volumes:
      - commerce_warehouse_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${DB_USER:-etl_user} -d ${WAREHOUSE_DB_NAME:-commerce_warehouse}"]
      interval: 5s
      timeout: 5s
      retries: 20

volumes:
  commerce_source_data:
  commerce_warehouse_data:
YAML
  echo "Created scripts/docker-compose.yml."
fi

dotenv_value() {
  local key="$1"
  sed -n "s/^${key}=//p" "$ENV_FILE" | tail -n 1 | sed -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//"
}

COMPOSE=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")
DB_USER="${DB_USER:-$(dotenv_value DB_USER)}"
SOURCE_DB_NAME="${SOURCE_DB_NAME:-$(dotenv_value SOURCE_DB_NAME)}"
WAREHOUSE_DB_NAME="${WAREHOUSE_DB_NAME:-$(dotenv_value WAREHOUSE_DB_NAME)}"
DB_USER="${DB_USER:-etl_user}"
SOURCE_DB_NAME="${SOURCE_DB_NAME:-commerce_source}"
WAREHOUSE_DB_NAME="${WAREHOUSE_DB_NAME:-commerce_warehouse}"

compose_up() {
  echo "Starting source and warehouse PostgreSQL containers..."
  "${COMPOSE[@]}" up -d
  local attempt
  for attempt in $(seq 1 40); do
    if "${COMPOSE[@]}" exec -T source-db pg_isready -U "$DB_USER" -d "$SOURCE_DB_NAME" >/dev/null 2>&1 \
      && "${COMPOSE[@]}" exec -T warehouse-db pg_isready -U "$DB_USER" -d "$WAREHOUSE_DB_NAME" >/dev/null 2>&1; then
      echo "Both PostgreSQL databases are ready."
      return 0
    fi
    sleep 2
  done
  "${COMPOSE[@]}" ps
  fail "Databases did not become ready. Review Docker Compose logs."
}

apply_sql_directory() {
  local service="$1" db_name="$2" directory="$3" sql_file found=0
  [[ -d "$directory" ]] || fail "SQL directory not found: $directory"
  while IFS= read -r sql_file; do
    [[ -f "$sql_file" ]] || continue
    found=1
    echo "Applying $(basename "$sql_file") to $db_name..."
    "${COMPOSE[@]}" exec -T "$service" psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$db_name" < "$sql_file"
  done < <(find "$directory" -maxdepth 1 -type f -name '*.sql' | sort)
  [[ "$found" -eq 1 ]] || fail "No SQL migrations found in $directory"
}

run_source_temporal_integrity_repair() {
  local repair_sql="$SCRIPT_DIR/sql/source/002_repair_temporal_integrity.sql"
  local validation_sql="$SCRIPT_DIR/sql/validation/002_source_temporal_integrity.sql"
  [[ -f "$repair_sql" ]] || fail "Temporal repair migration is missing: $repair_sql"
  [[ -f "$validation_sql" ]] || fail "Temporal validation SQL is missing: $validation_sql"
  echo "Repairing generated customer/product event chronology..."
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$repair_sql"
  echo "Validating customer/product event chronology..."
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$validation_sql"
}

run_source_temporal_integrity_validation() {
  local validation_sql="$SCRIPT_DIR/sql/validation/002_source_temporal_integrity.sql"
  [[ -f "$validation_sql" ]] || fail "Temporal validation SQL is missing: $validation_sql"
  "${COMPOSE[@]}" exec -T source-db psql -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$SOURCE_DB_NAME" < "$validation_sql"
}

case "$ACTION" in
  up)
    compose_up
    ;;
  down)
    "${COMPOSE[@]}" down
    echo "Containers stopped. Named volumes were preserved."
    ;;
  status)
    "${COMPOSE[@]}" ps
    ;;
  init)
    compose_up
    apply_sql_directory source-db "$SOURCE_DB_NAME" "$SCRIPT_DIR/sql/source"
    apply_sql_directory warehouse-db "$WAREHOUSE_DB_NAME" "$SCRIPT_DIR/sql/warehouse"
    echo "Database SQL initialization completed."
    ;;
  seed)
    [[ -f "$PROJECT_ROOT/scripts/generate_source_data.py" ]] || fail "scripts/generate_source_data.py is missing."
    "$PYTHON" scripts/generate_source_data.py
    run_source_temporal_integrity_repair
    if [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]]; then
      "$PYTHON" scripts/validate_source_data.py
    fi
    ;;
  quality)
    [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]] || fail "scripts/validate_source_data.py is missing."
    "$PYTHON" scripts/validate_source_data.py
    run_source_temporal_integrity_validation
    ;;
  bootstrap)
    compose_up
    apply_sql_directory source-db "$SOURCE_DB_NAME" "$SCRIPT_DIR/sql/source"
    apply_sql_directory warehouse-db "$WAREHOUSE_DB_NAME" "$SCRIPT_DIR/sql/warehouse"
    [[ -f "$PROJECT_ROOT/scripts/generate_source_data.py" ]] || fail "scripts/generate_source_data.py is missing."
    "$PYTHON" scripts/generate_source_data.py
    run_source_temporal_integrity_repair
    if [[ -f "$PROJECT_ROOT/scripts/validate_source_data.py" ]]; then
      "$PYTHON" scripts/validate_source_data.py
    else
      echo "Source validation runner not found; seeding completed without this optional check."
    fi
    echo "=============================================="
    echo " DATA PLATFORM BOOTSTRAP COMPLETED"
    echo "=============================================="
    ;;
  *)
    echo "Usage: bash scripts/02_data_platform.sh {up|down|status|init|seed|quality|bootstrap}" >&2
    exit 2
    ;;
esac
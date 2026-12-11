#!/usr/bin/env bash
# One-command bootstrap for the commerce-etl-pipeline GitHub Codespace.
# Run from the repository root with: bash bootstrap_codespace.sh
#
# This script orchestrates the existing phase scripts. It deliberately does
# NOT delete Docker volumes, overwrite an existing .env, or stop persistent
# database services during normal execution.

set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

LOG_PREFIX="[codespace-bootstrap]"

log()  { printf '%s %s\n' "$LOG_PREFIX" "$*"; }
warn() { printf '%s WARNING: %s\n' "$LOG_PREFIX" "$*" >&2; }
die()  { printf '%s ERROR: %s\n' "$LOG_PREFIX" "$*" >&2; exit 1; }

on_error() {
    local exit_code=$?
    local line_no=${1:-unknown}
    printf '%s ERROR: command failed at line %s (exit %s).\n' \
        "$LOG_PREFIX" "$line_no" "$exit_code" >&2
    printf '%s No Docker volumes were removed. Inspect the preceding output and rerun after correcting the issue.\n' \
        "$LOG_PREFIX" >&2
    exit "$exit_code"
}
trap 'on_error $LINENO' ERR

require_file() {
    [[ -f "$1" ]] || die "Required repository file is missing: $1. Confirm that it is committed to GitHub."
}

run_phase() {
    local description=$1
    shift
    log "$description"
    "$@"
}

log "Starting full Codespace setup in: $ROOT_DIR"

# ---------------------------------------------------------------------------
# 1. Verify that this is a complete checkout of the project.
# ---------------------------------------------------------------------------
for file in \
    scripts/01_repository_setup.sh \
    scripts/02_data_platform.sh \
    scripts/03_build_etl_application.sh \
    scripts/04_project_operations.sh \
    scripts/generate_source_data.py \
    scripts/validate_source_data.py \
    scripts/sql/validation/001_source_data_quality.sql \
    scripts/sql/source/002_repair_temporal_integrity.sql \
    airflow/bootstrap_secrets.py \
    airflow/Makefile \
    Makefile \
    requirements.txt \
    requirements-dev.txt \
    .env.example; do
    require_file "$file"
done

# The database compose file is created by the repository setup phase on an
# initial checkout, so it is checked after that phase has completed.

# ---------------------------------------------------------------------------
# 2. Set up the Python environment and repository folders.
# ---------------------------------------------------------------------------
run_phase "Phase 1/7: repository setup and Python dependencies" \
    bash scripts/01_repository_setup.sh

[[ -x .venv/bin/python ]] || die "Expected virtual environment at .venv/bin/python after repository setup."
[[ -f .env ]] || die "Repository setup did not create .env. Check scripts/01_repository_setup.sh."

PYTHON_VERSION="$(.venv/bin/python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
[[ "$PYTHON_VERSION" == "3.14" ]] || die "This project is configured for Python 3.14; .venv is using Python ${PYTHON_VERSION}. Recreate the Codespace with Python 3.14 and rerun."

# ---------------------------------------------------------------------------
# 3. Verify Docker and wait briefly for the Codespaces daemon to become ready.
# ---------------------------------------------------------------------------
command -v docker >/dev/null 2>&1 || die "Docker CLI is not installed in this Codespace."
docker compose version >/dev/null 2>&1 || die "Docker Compose v2+ is required."

log "Checking Docker daemon availability"
docker_ready=0
for attempt in $(seq 1 30); do
    if docker info >/dev/null 2>&1; then
        docker_ready=1
        break
    fi
    sleep 2
done
[[ "$docker_ready" -eq 1 ]] || die "Docker daemon did not become ready. Restart the Codespace or enable Docker support, then rerun."

# ---------------------------------------------------------------------------
# 4. Create strong database credentials only when it is safe to do so.
#    Existing non-placeholder credentials are always preserved. If the .env
#    password is missing/placeholder while a project DB volume already exists,
#    stop instead of silently rotating credentials and breaking that volume.
# ---------------------------------------------------------------------------
log "Checking .env database credentials without printing secret values"

.venv/bin/python - <<'PY'
from pathlib import Path
import secrets
import subprocess
import sys

path = Path('.env')
if not path.is_file():
    raise SystemExit('ERROR: .env is missing after repository setup.')

lines = path.read_text(encoding='utf-8').splitlines()
values = {}
for line in lines:
    stripped = line.strip()
    if not stripped or stripped.startswith('#') or '=' not in line:
        continue
    key, value = line.split('=', 1)
    values[key.strip()] = value.strip().strip('"').strip("'")

placeholder_values = {
    '',
    'local_source_password_change_me',
    'local_warehouse_password_change_me',
    'change_me',
    'changeme',
    'password',
}
password_keys = ('SOURCE_DB_PASSWORD', 'WAREHOUSE_DB_PASSWORD')
needs_password = [
    key for key in password_keys
    if values.get(key, '').lower() in placeholder_values
]

# Inspect both literal volume names and Compose volume labels. This is a
# conservative guard: a pre-existing database volume must never be paired
# with newly generated credentials without an explicit operator decision.
existing_db_volume = False
try:
    listed = subprocess.run(
        ['docker', 'volume', 'ls', '-q'],
        check=True, capture_output=True, text=True,
    ).stdout.splitlines()
    for volume_name in listed:
        if volume_name in {'source_db_data', 'warehouse_db_data'}:
            existing_db_volume = True
            break
        label = subprocess.run(
            ['docker', 'volume', 'inspect', '--format',
             '{{ index .Labels "com.docker.compose.volume" }}', volume_name],
            check=False, capture_output=True, text=True,
        ).stdout.strip()
        if label in {'source_db_data', 'warehouse_db_data'}:
            existing_db_volume = True
            break
except (FileNotFoundError, subprocess.SubprocessError) as exc:
    raise SystemExit(f'ERROR: could not safely inspect Docker volumes: {exc}')

if needs_password and existing_db_volume:
    names = ', '.join(needs_password)
    raise SystemExit(
        'ERROR: ' + names + ' is missing or still a placeholder, but an existing '
        'source/warehouse database volume was detected. Refusing to rotate credentials '
        'because that could make the existing database inaccessible. Restore the '
        'original values in .env before rerunning.'
    )

updates = {}
for key in needs_password:
    updates[key] = secrets.token_urlsafe(36)

if 'DB_USER' not in values or not values['DB_USER']:
    updates['DB_USER'] = 'etl_user'

if updates:
    output = []
    written = set()
    for line in lines:
        if '=' in line and not line.lstrip().startswith('#'):
            key = line.split('=', 1)[0].strip()
            if key in updates:
                if key not in written:
                    output.append(f'{key}={updates[key]}')
                    written.add(key)
                continue
        output.append(line)
    for key, value in updates.items():
        if key not in written:
            output.append(f'{key}={value}')
    path.write_text('\n'.join(output).rstrip() + '\n', encoding='utf-8')
    print('Generated missing database credentials in .env.')
else:
    print('Existing database credentials preserved.')

path.chmod(0o600)
PY

# Generate Airflow metadata/API secrets while preserving any existing values.
run_phase "Generating/preserving Airflow secrets" .venv/bin/python airflow/bootstrap_secrets.py
chmod 600 .env

# ---------------------------------------------------------------------------
# 5. Build application/migration artifacts only when required files are absent.
#    Running the generator unconditionally could overwrite intentional edits.
# ---------------------------------------------------------------------------
log "Phase 2/7: checking ETL application and warehouse migration files"
required_core=(
    src/etl/metadata/watermark_manager.py
    src/etl/extract/source_extractor.py
    src/etl/load/staging_loader.py
)
for file in "${required_core[@]}"; do
    require_file "$file"
done

required_generated=(
    src/etl/load/dimension_loader.py
    src/etl/load/fact_loader.py
    src/etl/pipeline/incremental_pipeline.py
    src/etl/quality/warehouse_checks.py
    scripts/sql/warehouse/004_create_dimensions.sql
    scripts/sql/warehouse/005_create_facts.sql
    scripts/sql/warehouse/006_add_fact_indexes.sql
    scripts/sql/warehouse/007_add_fact_discount_amount.sql
)
missing_generated=0
for file in "${required_generated[@]}"; do
    if [[ ! -f "$file" ]]; then
        warn "Generated ETL artifact is missing: $file"
        missing_generated=1
    fi
done

if [[ "$missing_generated" -eq 1 ]]; then
    run_phase "Running the ETL application builder to create missing artifacts" \
        bash scripts/03_build_etl_application.sh
else
    log "ETL application and warehouse migration files already exist; preserving them."
fi

# Check that the data-platform compose file exists and is parseable before use.
require_file scripts/docker-compose.yml
docker compose --env-file .env -f scripts/docker-compose.yml config --quiet

# ---------------------------------------------------------------------------
# 6. Provision/seed databases, run source validation, ETL tests and recovery.
# ---------------------------------------------------------------------------
run_phase "Phase 3/7: starting databases, applying SQL migrations, generating data, and validating" \
    bash scripts/02_data_platform.sh bootstrap

export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"
run_phase "Running source SQL data-quality validation" \
    .venv/bin/python scripts/validate_source_data.py

run_phase "Checking source customer/product temporal integrity" \
    .venv/bin/python - <<'PY'
import os
import psycopg
from dotenv import load_dotenv

load_dotenv('.env', override=False)
config = {
    'host': os.getenv('SOURCE_DB_HOST', 'localhost'),
    'port': int(os.getenv('SOURCE_DB_PORT', '5433')),
    'dbname': os.getenv('SOURCE_DB_NAME', 'commerce_source'),
    'user': os.getenv('DB_USER', 'etl_user'),
    'password': os.getenv('SOURCE_DB_PASSWORD'),
}
if not config['password']:
    raise SystemExit('SOURCE_DB_PASSWORD is missing.')

query = '''
WITH customer_violations AS (
    SELECT COUNT(*)::bigint AS n
    FROM source.customers c
    JOIN (
        SELECT customer_id, MIN(order_date) AS first_transaction
        FROM source.orders GROUP BY customer_id
    ) f USING (customer_id)
    WHERE c.created_at > f.first_transaction
),
product_violations AS (
    SELECT COUNT(*)::bigint AS n
    FROM source.products p
    JOIN (
        SELECT oi.product_id, MIN(o.order_date) AS first_transaction
        FROM source.order_items oi
        JOIN source.orders o USING (order_id)
        GROUP BY oi.product_id
    ) f USING (product_id)
    WHERE p.created_at > f.first_transaction
)
SELECT (SELECT n FROM customer_violations),
       (SELECT n FROM product_violations)
'''
with psycopg.connect(**config) as conn:
    with conn.cursor() as cur:
        cur.execute(query)
        customers, products = cur.fetchone()

print(f'Customer chronology violations: {customers}')
print(f'Product chronology violations:  {products}')
if customers or products:
    raise SystemExit('Temporal-integrity validation failed.')
PY

run_phase "Phase 4/7: running unit and integration test suite" \
    bash scripts/04_project_operations.sh test

run_phase "Phase 5/7: running end-to-end idempotency and recovery tests" \
    bash scripts/04_project_operations.sh e2e

# ---------------------------------------------------------------------------
# 7. Validate and start Airflow. The DAG is unpaused after startup.
#    No 'down -v', volume prune, or other destructive cleanup is performed.
# ---------------------------------------------------------------------------
run_phase "Phase 6/7: building Airflow image and validating DAG imports" \
    make airflow-validate

run_phase "Phase 7/7: starting Airflow services" make airflow-up

# This target may report that no paused DAGs were found when the DAG is already
# active. That is a successful idempotent state, not a bootstrap failure.
log "Ensuring the commerce ETL DAG is unpaused"
if ! make airflow-unpause; then
    warn "The unpause target returned a non-zero status. Check Airflow status and DAG state manually."
fi

log "Airflow service status"
make airflow-status || warn "Could not retrieve Airflow status; inspect with make airflow-status."

cat <<'SUMMARY'

============================================================
COMMERCE ETL CODESPACE BOOTSTRAP FINISHED
============================================================
The source and warehouse databases have been provisioned and
validated. The ETL test suite and end-to-end recovery tests
have been run. Airflow has been built, DAG-validated, and
started.

Useful commands:
  make airflow-status
  make airflow-list
  make airflow-trigger
  bash scripts/04_project_operations.sh status

Important:
  - .env contains generated credentials and is chmod 600.
  - Existing database credentials and Docker volumes are preserved.
  - This script never runs 'docker compose down -v' or volume prune.
  - GitHub Codespaces can suspend when idle; this is not a 24/7
    production scheduler.
============================================================
SUMMARY
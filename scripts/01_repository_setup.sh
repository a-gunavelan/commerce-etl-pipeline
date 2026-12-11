#!/usr/bin/env bash
# Bootstrap the Commerce ETL repository and Python environment.
# Run from the repository root: bash scripts/01_repository_setup.sh

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON_BIN="${PYTHON_BIN:-python3}"
VENV="$PROJECT_ROOT/.venv"

log() { printf '\n[%s] %s\n' "$(date '+%H:%M:%S')" "$*"; }
fail() { echo "ERROR: $*" >&2; exit 1; }

command -v "$PYTHON_BIN" >/dev/null 2>&1 || fail "Python executable '$PYTHON_BIN' was not found."

log "Creating the repository directory structure"
mkdir -p \
  src/etl/config src/etl/database src/etl/extract src/etl/metadata \
  src/etl/transform src/etl/load src/etl/pipeline src/etl/quality src/etl/utils \
  scripts/sql/source scripts/sql/warehouse scripts/sql/validation \
  tests/unit tests/integration tests/fixtures config data/sample logs dags

for package_dir in \
  src/etl src/etl/config src/etl/database src/etl/extract src/etl/metadata \
  src/etl/transform src/etl/load src/etl/pipeline src/etl/quality src/etl/utils \
  tests tests/unit tests/integration; do
  marker="$package_dir/__init__.py"
  [[ -e "$marker" ]] || printf '%s\n' '"""Package marker."""' > "$marker"
done

log "Creating environment templates when missing"
if [[ ! -e .env.example ]]; then
  cat > .env.example <<'ENV'
# Local Codespaces development configuration. Change passwords before use.
DB_USER=etl_user
SOURCE_DB_PASSWORD=local_source_password_change_me
WAREHOUSE_DB_PASSWORD=local_warehouse_password_change_me
SOURCE_DB_HOST=localhost
SOURCE_DB_PORT=5433
SOURCE_DB_NAME=commerce_source
WAREHOUSE_DB_HOST=localhost
WAREHOUSE_DB_PORT=5434
WAREHOUSE_DB_NAME=commerce_warehouse
ENV
fi

if [[ ! -e .env ]]; then
  cp .env.example .env
  echo "Created .env from .env.example. Review local passwords before starting databases."
else
  echo "Preserved existing .env; it was not overwritten."
fi

if [[ ! -e requirements.txt ]]; then
  cat > requirements.txt <<'REQ'
psycopg[binary]>=3.2,<4
python-dotenv>=1.0,<2
pandas>=2.2,<4
SQLAlchemy>=2.0,<3
PyYAML>=6.0,<7
Faker>=30,<50
REQ
fi

if [[ ! -e requirements-dev.txt ]]; then
  cat > requirements-dev.txt <<'REQ'
-r requirements.txt
pytest>=8,<10
REQ
fi

if [[ ! -e .gitignore ]]; then
  touch .gitignore
fi
for pattern in ".env" ".venv/" "__pycache__/" "*.py[cod]" ".pytest_cache/" "logs/*" "!logs/.gitkeep"; do
  grep -Fqx "$pattern" .gitignore || printf '%s\n' "$pattern" >> .gitignore
done
# Keep a placeholder so the logs directory is present in git.
: > logs/.gitkeep

log "Creating the virtual environment when missing"
if [[ ! -x "$VENV/bin/python" ]]; then
  "$PYTHON_BIN" -m venv "$VENV"
fi

log "Installing project dependencies"
"$VENV/bin/python" -m pip install --upgrade pip
"$VENV/bin/python" -m pip install -r requirements-dev.txt

log "Checking repository prerequisites"
"$VENV/bin/python" --version
if command -v docker >/dev/null 2>&1; then
  docker --version
  docker compose version
else
  echo "Docker CLI not detected. Python setup is complete; database commands require Docker in Codespaces."
fi

chmod +x scripts/01_repository_setup.sh scripts/02_data_platform.sh \
  scripts/03_build_etl_application.sh scripts/04_project_operations.sh 2>/dev/null || true

cat <<'DONE'

==============================================
 REPOSITORY BOOTSTRAP COMPLETED
==============================================
Next:
  1. Review .env (never commit it).
  2. Run: bash scripts/03_build_etl_application.sh
  3. Run: bash scripts/04_project_operations.sh unit
==============================================
DONE
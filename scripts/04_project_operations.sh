#!/usr/bin/env bash
# Single operational command surface for tests, databases, data quality and ETL.
# Commands: help | up | down | status | bootstrap-db | seed | quality |
#           unit | integration | test | all | run | e2e

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PYTHON="$PROJECT_ROOT/.venv/bin/python"
ACTION="${1:-help}"
shift || true

fail() { echo "ERROR: $*" >&2; exit 1; }
require_python() { [[ -x "$PYTHON" ]] || fail "Python environment missing; run scripts/01_repository_setup.sh."; }
run_pytest() {
  require_python
  export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
  "$PYTHON" -m pytest "$@"
}

case "$ACTION" in
  help|-h|--help)
    cat <<'HELP'
Commerce ETL project operations

  bash scripts/04_project_operations.sh up             Start both databases
  bash scripts/04_project_operations.sh down           Stop databases; keep data volumes
  bash scripts/04_project_operations.sh status         Show container status
  bash scripts/04_project_operations.sh bootstrap-db   Initialize schemas and seed source data
  bash scripts/04_project_operations.sh seed           Generate synthetic source data
  bash scripts/04_project_operations.sh quality        Run source data quality checks
  bash scripts/04_project_operations.sh unit           Run unit tests (no database required)
  bash scripts/04_project_operations.sh integration    Run database connection tests
  bash scripts/04_project_operations.sh test            Run all tests (databases must be running)
  bash scripts/04_project_operations.sh all             Bootstrap data platform, then run all tests
  bash scripts/04_project_operations.sh run [args]      Run the incremental ETL CLI
  bash scripts/04_project_operations.sh e2e             Run the live repeat-run idempotency test (DBs must be seeded)
HELP
    ;;
  up|down|status)
    bash "$SCRIPT_DIR/02_data_platform.sh" "$ACTION"
    ;;
  bootstrap-db)
    bash "$SCRIPT_DIR/02_data_platform.sh" bootstrap
    ;;
  seed)
    require_python
    "$PYTHON" scripts/generate_source_data.py
    ;;
  quality)
    require_python
    "$PYTHON" scripts/validate_source_data.py
    ;;
  unit)
    run_pytest tests/unit -v
    ;;
  integration)
    run_pytest tests/test_database_connection.py -v
    ;;
  test)
    run_pytest tests -v
    ;;
  all)
    bash "$SCRIPT_DIR/02_data_platform.sh" bootstrap
    run_pytest tests -v
    ;;
  e2e)
    require_python
    export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
    RUN_ETL_E2E=1 "$PYTHON" -m pytest tests/integration/test_incremental_pipeline.py -v
    ;;
  run)
    require_python
    if grep -q 'NotImplementedError' src/etl/main.py 2>/dev/null; then
      fail "The end-to-end pipeline entry point is still a scaffold. Complete dimensional loading, SCD Type 2, fact loading, quality gates and orchestration before using 'run'."
    fi
    export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
    exec "$PYTHON" -m etl.main "$@"
    ;;
  *)
    echo "Unknown command: $ACTION" >&2
    echo "Run: bash scripts/04_project_operations.sh help" >&2
    exit 2
    ;;
esac
#!/usr/bin/env bash

set -euo pipefail

# ==========================================
# ETL PROJECT - PYTHON ENVIRONMENT SETUP
# ==========================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

echo "======================================"
echo " Starting Python Environment Setup"
echo "======================================"

PYTHON_BIN="${PYTHON_BIN:-python3}"

# 1. Verify Python installation
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
    echo "ERROR: Python3 is not installed."
    exit 1
fi

"$PYTHON_BIN" --version

# 2. Verify minimum Python version
"$PYTHON_BIN" - <<'PY'
import sys

if sys.version_info < (3, 12):
    raise SystemExit("Python 3.12 or newer is required.")

print("Python version check passed.")
PY

# 3. Create virtual environment
if [ ! -d ".venv" ]; then
    echo "Creating virtual environment..."
    "$PYTHON_BIN" -m venv .venv
else
    echo "Virtual environment already exists."
fi

# 4. Upgrade pip
echo "Upgrading pip..."

.venv/bin/python -m pip install --upgrade pip

# 5. Install application and development dependencies
echo "Installing project dependencies..."

.venv/bin/python -m pip install -r requirements-dev.txt

# 6. Validate installations
echo "Checking installed packages..."

.venv/bin/python - <<'PY'
from importlib.metadata import version

packages = [
    "pandas",
    "SQLAlchemy",
    "psycopg",
    "requests",
    "python-dotenv",
    "PyYAML",
    "pytest",
    "Faker",
]

for package in packages:
    print(f"{package}: {version(package)}")

print("\nAll dependencies installed successfully!")
PY

echo "======================================"
echo " Python Environment Setup Completed"
echo "======================================"
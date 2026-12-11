#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

echo "======================================"
echo " SOURCE DATA QUALITY VALIDATION"
echo "======================================"

# Validate Python environment
if [ ! -x ".venv/bin/python" ]; then
    echo "ERROR: Python environment not found."
    exit 1
fi

# Validate configuration
if [ ! -f ".env" ]; then
    echo "ERROR: .env file not found."
    exit 1
fi

# Execute quality validation
.venv/bin/python scripts/validate_source_data.py

echo "======================================"
echo " VALIDATION EXECUTION COMPLETED"
echo "======================================"
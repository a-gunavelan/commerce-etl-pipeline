#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

echo "======================================"
echo " E-COMMERCE SOURCE DATA GENERATION"
echo "======================================"

# Verify Python environment
if [ ! -x ".venv/bin/python" ]; then
    echo "ERROR: Python virtual environment not found."
    echo "Run the dependency installation script first."
    exit 1
fi

# Verify environment configuration
if [ ! -f ".env" ]; then
    echo "ERROR: .env configuration not found."
    exit 1
fi

# Verify PostgreSQL containers are running
docker compose \
    --env-file .env \
    -f scripts/docker-compose.yml \
    ps

# Execute generator
.venv/bin/python scripts/generate_source_data.py

echo "======================================"
echo " SOURCE DATA GENERATION COMPLETED"
echo "======================================"
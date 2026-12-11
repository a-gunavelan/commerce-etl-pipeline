#!/usr/bin/env bash

set -euo pipefail

# Identify project root
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

echo "Creating ETL project directory structure..."

# Create project directories
directories=(
    "src/etl"
    "sql/source"
    "sql/staging"
    "sql/warehouse"
    "sql/transformations"
    "dags"
    "tests"
    "scripts"
    "config"
    "data/sample"
    "logs"
    ".github/workflows"
)

for dir in "${directories[@]}"; do
    mkdir -p "$dir"
    touch "$dir/.gitkeep"
    echo "Created: $dir"
done

echo ""
echo "ETL project directory structure created successfully!"

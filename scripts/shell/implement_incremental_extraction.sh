
#!/usr/bin/env bash
# Correct the two mock cursor-count expectations in the source extractor tests,
# rerun the unit suite, and update README only after a green test run.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PYTHON="$PROJECT_ROOT/.venv/bin/python"
TEST_FILE="$PROJECT_ROOT/tests/unit/test_source_extractor.py"
README="$PROJECT_ROOT/README.md"

if [[ ! -x "$PYTHON" ]]; then
    echo "ERROR: .venv Python not found: $PYTHON" >&2
    exit 1
fi
if [[ ! -f "$TEST_FILE" ]]; then
    echo "ERROR: Source extractor test file not found: $TEST_FILE" >&2
    exit 1
fi

"$PYTHON" - "$TEST_FILE" <<'PYTHON'
from pathlib import Path
import sys

path = Path(sys.argv[1])
text = path.read_text()
wrong = "assert connection.cursor.call_count == 1"
right = "assert connection.cursor.call_count == 2"
count = text.count(wrong)
if count != 2:
    raise SystemExit(
        f"Expected exactly 2 cursor-count assertions to correct; found {count}. "
        "No test file changes were made. Inspect the failure trace before proceeding."
    )
path.write_text(text.replace(wrong, right))
print("Corrected 2 mock expectations: each no-data/empty-window path opens")
print("one cursor for transaction setup and a second for the MAX(updated_at) query.")
PYTHON

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
echo "=============================================="
echo " FULL ETL UNIT TEST SUITE"
echo "=============================================="
"$PYTHON" -m pytest "$PROJECT_ROOT/tests/unit" -v

"$PYTHON" - "$README" <<'PYTHON'
from pathlib import Path
import sys

readme = Path(sys.argv[1])
if not readme.exists():
    raise SystemExit(f"README not found: {readme}")

start = "<!-- BEGIN GENERATED ETL MILESTONE STATUS -->"
end = "<!-- END GENERATED ETL MILESTONE STATUS -->"
block = """<!-- BEGIN GENERATED ETL MILESTONE STATUS -->
## Current Implementation Status

| Component | Status |
|---|---|
| Repository structure and project scaffold | Created |
| PostgreSQL source and warehouse databases | Configured |
| Synthetic source data generation and source quality checks | Implemented and verified |
| ETL metadata and staging table setup | Initialized |
| Centralized database configuration and connection manager | Implemented and verified; 4 configuration tests and 2 database integration tests passed |
| Watermark management | Implemented and unit-tested; timestamp overlap and guarded advancement |
| Incremental source extraction | Implemented and unit-tested; fixed source upper bound and keyset-paginated batches |

Incremental extraction reads from `customers`, `products`, `orders`, and `order_items` using an inclusive watermark overlap and a source-side `MAX(updated_at)` upper boundary. Rows are paginated by `(updated_at, primary key)` to avoid OFFSET pagination and handle multiple rows sharing a timestamp. Extraction is read-only and does not advance watermarks. Replayed rows must be loaded idempotently downstream; watermark advancement belongs in the warehouse transaction that commits the corresponding successful load.

Next implementation milestone: source-to-staging batch loading.
<!-- END GENERATED ETL MILESTONE STATUS -->"""

text = readme.read_text()
if start in text and end in text:
    before, remainder = text.split(start, 1)
    _, after = remainder.split(end, 1)
    text = before.rstrip() + "\n\n" + block + after
else:
    text = text.rstrip() + "\n\n" + block + "\n"
readme.write_text(text)
print("README milestone status updated after successful tests.")
PYTHON

echo "=============================================="
echo " EXTRACTION TEST FIX COMPLETED"
echo "=============================================="
echo "Next milestone: source-to-staging batch loading."
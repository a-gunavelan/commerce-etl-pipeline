"""Command-line entry point for the Commerce incremental ETL pipeline."""
import argparse
import json
from datetime import datetime

from etl.pipeline.incremental_pipeline import run_pipeline
from etl.utils.logging_config import configure_logging


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Commerce incremental ETL pipeline")
    parser.add_argument("--entity", choices=("customers", "products", "orders", "order_items", "all"), default="all")
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--overlap-seconds", type=int, default=300)
    parser.add_argument("--replay-from", help="Optional timezone-aware ISO timestamp for a controlled historical replay, e.g. 2026-01-01T00:00:00+00:00")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    configure_logging(args.log_level)
    replay_from = datetime.fromisoformat(args.replay_from.replace("Z", "+00:00")) if args.replay_from else None
    if replay_from is not None and (replay_from.tzinfo is None or replay_from.utcoffset() is None):
        parser.error("--replay-from must include a timezone offset")
    result = run_pipeline(entity=args.entity, batch_size=args.batch_size, overlap_seconds=args.overlap_seconds, replay_from=replay_from)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()

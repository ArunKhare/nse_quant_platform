"""Import a bounded historical option-stream Bronze range through the Medallion owner.

The source historical Bronze database is opened read-only. All target Bronze,
Silver and Gold writes are performed by the configured Medallion store owner.
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from nse_quant.data_platform.medallion_capture_consumer import configured_consumer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-bronze-db", type=Path, required=True)
    parser.add_argument("--underlying", required=True)
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--max-batch", type=int, default=100)
    parser.add_argument("--actor-id", default="historical-option-stream-migration")
    parser.add_argument("--code-revision", required=True)
    args = parser.parse_args(argv)

    if args.start_date > args.end_date:
        parser.error("--start-date must be <= --end-date")
    if not args.actor_id.strip():
        parser.error("--actor-id cannot be empty")
    if not 1 <= args.max_batch <= 500:
        parser.error("--max-batch must be between 1 and 500")
    if len(args.code_revision) != 40 or any(
        character not in "0123456789abcdef" for character in args.code_revision
    ):
        parser.error("--code-revision must be a lowercase 40-character Git SHA")

    consumer = configured_consumer(
        code_revision=args.code_revision,
        actor=args.actor_id,
        poll_seconds=1.0,
        enable_native_surface=False,
    )
    result = consumer.process_historical_option_stream_bronze(
        bronze_path=args.source_bronze_db,
        underlying=args.underlying,
        start_date=args.start_date,
        end_date=args.end_date,
        max_silver_batch=args.max_batch,
    )
    print(json.dumps(result, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

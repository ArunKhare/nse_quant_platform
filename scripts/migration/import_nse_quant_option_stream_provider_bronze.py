"""Migrate only provider-origin option_stream observations from nse_quant into Bronze.

Dry-run is read-only. Apply writes through the configured single Medallion owner.
No Silver or Gold builders are invoked.
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from nse_quant.data_platform.nse_quant_option_stream_provider_migration import (
    MAX_BATCH_SIZE,
    inspect_source,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", type=Path, required=True)
    parser.add_argument("--underlying", default="NIFTY")
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--batch-size", type=int, default=10000)
    parser.add_argument("--actor-id", default="nse-quant-provider-option-stream-migration")
    parser.add_argument("--code-revision")
    parser.add_argument("--mode", choices=("dry-run", "apply"), default="dry-run")
    args = parser.parse_args(argv)

    if args.start_date > args.end_date:
        parser.error("--start-date must be <= --end-date")
    if not args.actor_id.strip():
        parser.error("--actor-id cannot be empty")
    if not 1 <= args.batch_size <= MAX_BATCH_SIZE:
        parser.error(f"--batch-size must be between 1 and {MAX_BATCH_SIZE}")
    if args.mode == "apply" and (
        args.code_revision is None
        or len(args.code_revision) != 40
        or any(c not in "0123456789abcdef" for c in args.code_revision)
    ):
        parser.error("--code-revision must be supplied as a lowercase 40-character Git SHA for apply")

    from nse_quant.core.settings import get_settings

    historical_resources = get_settings().medallion.resources.historical
    inventory = inspect_source(
        args.source_db,
        underlying=args.underlying,
        start_date=args.start_date,
        end_date=args.end_date,
        batch_size=args.batch_size,
        source_memory_limit=historical_resources.source_memory_limit,
    )
    if inventory["invalid_rows"]:
        print(json.dumps({"status": "BLOCKED", **inventory}, sort_keys=True), flush=True)
        return 2
    if args.mode == "dry-run":
        print(
            json.dumps(
                {
                    "status": "DRY_RUN_PASS",
                    **inventory,
                    "excluded_columns": ["iv", "delta", "gamma", "vega", "theta", "quote_status"],
                    "silver_writes": 0,
                    "gold_writes": 0,
                },
                sort_keys=True,
            ),
            flush=True,
        )
        return 0

    from nse_quant.data_platform.medallion_capture_consumer import configured_consumer

    consumer = configured_consumer(
        code_revision=args.code_revision,
        actor=args.actor_id,
        poll_seconds=1.0,
        enable_native_surface=False,
        resource_profile="historical",
    )
    result = consumer.process_nse_quant_option_stream_provider_bronze(
        source_db=args.source_db,
        underlying=args.underlying,
        start_date=args.start_date,
        end_date=args.end_date,
        batch_size=args.batch_size,
    )
    print(json.dumps({"status": "APPLIED", **result}, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

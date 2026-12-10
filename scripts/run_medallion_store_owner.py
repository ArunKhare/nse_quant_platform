"""Run the sole continuous writer for the unified Medallion DuckDB."""

from __future__ import annotations

import argparse
import json

from nse_quant.data_platform.medallion_capture_consumer import configured_consumer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--actor", default="medallion_store_owner")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one discovery/import pass and exit instead of holding the owner process",
    )
    parser.add_argument(
        "--disable-native-surface",
        action="store_true",
        help="Skip optional Kite-backed native surface acquisition for this owner run",
    )
    args = parser.parse_args(argv)
    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive")
    consumer = configured_consumer(
        code_revision=args.code_revision,
        actor=args.actor,
        poll_seconds=args.poll_seconds,
        enable_native_surface=not args.disable_native_surface,
    )
    if args.once:
        outcomes = consumer.run_once()
        print(json.dumps({"status": "COMPLETE", "outcomes": outcomes}, indent=2))
        return 0
    consumer.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

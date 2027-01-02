"""Offline entry point. No arguments: inventory only. No mode both prunes and unlinks."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from nse_quant.data_platform.bronze_lifecycle import CAN_RUN, FAILURES, READ_ONLY, execute
from nse_quant.data_platform.bronze_lifecycle_runs import Policy


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--mode", choices=sorted(set(CAN_RUN) | READ_ONLY | {"refresh", "resume"}), default="plan")
    p.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/medallion/medallion.duckdb"),
        help="Existing store. Root for journals, archives, runs and Parquet is its parent.",
    )
    p.add_argument("--session-id", action="append", default=[], help="Exact ID. Repeat for a fixed cohort.")
    p.add_argument(
        "--cohort-plan",
        type=Path,
        help="Verify only: compare against the prior READY_TO_PRUNE cohort. "
        "Explicit IDs can narrow the check but cannot add sessions.",
    )
    p.add_argument(
        "--require-pruned", action="store_true", help="Verify only: require zero physical rows for every ID."
    )
    p.add_argument(
        "--session-type", choices=["all", "live", "historical", "historical-1m", "historical-day"], default="all"
    )
    p.add_argument("--policy", type=Path, help="Standalone lifecycle TOML; CLI options take precedence.")
    p.add_argument("--backup-root", type=Path, help="Existing independent volume. No destination: BACKUP_DISABLED.")
    p.add_argument("--run-id", help="Previous lifecycle run ID, only with --mode resume.")
    p.add_argument(
        "--recovery-from",
        type=Path,
        help="Verify/prune: recheck completed copies from a stopped, pre-prune Tier A batch; never selects IDs.",
    )
    p.add_argument("--approved-plan", type=Path, help="Reviewed, explicit-session plan.json from --mode plan.")
    p.add_argument("--plan-sha256", help="Digest pinned at review, not a fresh hash of an unreviewed plan.")
    for key, default in vars(Policy()).items():
        p.add_argument("--" + key.replace("_", "-"), type=int, help=f"Default: {default}")
    for flag in (
        "confirm-prune",
        "keep-originals",
        "confirm-unlink",
        "confirm-reconcile",
        "accept-no-independent-backup",
    ):
        p.add_argument("--" + flag, action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        result = execute(args)
    except FAILURES as exc:
        print(f"BLOCKED: {type(exc).__name__}: {str(exc)[:320]}", file=sys.stderr)
        return 2
    print(f"Evidence: {result}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

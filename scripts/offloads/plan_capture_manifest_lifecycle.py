"""Plan and optionally gzip-archive capture-ingestion manifests from final Bronze receipts.

The Bronze lifecycle plan is the hand-off: this command does not rescan Bronze or
Silver event tables, rehash journal TAR files, or unlink canonical manifests.
"""

from __future__ import annotations

import argparse
import os
from datetime import UTC, datetime
from pathlib import Path

from nse_quant.data_platform.json_codec import dumps_pretty
from nse_quant.data_platform.manifest_lifecycle import ManifestLifecycleError, plan_manifest_lifecycle

DEFAULT_DB = Path("data/medallion/medallion.duckdb")
DEFAULT_MANIFEST_ROOT = Path("data/medallion/manifests/capture_ingestion")
DEFAULT_JOURNAL_ARCHIVE_ROOT = Path("data/medallion/archive/journals")
DEFAULT_MANIFEST_ARCHIVE_ROOT = Path("data/medallion/archive/manifests/capture_ingestion")
DEFAULT_LIFECYCLE_PLANS = Path("data/medallion/lifecycle_plans")


def _latest_bronze_plan(plan_dir: Path) -> Path:
    if plan_dir.is_symlink() or not plan_dir.is_dir():
        raise ManifestLifecycleError(f"LIFECYCLE_PLAN_DIR_MISSING_OR_UNSAFE:{plan_dir}")
    candidates = sorted(
        path for path in plan_dir.glob("bronze_lifecycle_plan_*.json")
        if path.is_file() and not path.is_symlink()
    )
    if not candidates:
        raise ManifestLifecycleError(f"NO_BRONZE_LIFECYCLE_PLAN:{plan_dir}")
    return candidates[-1]


def _write_report(report: dict[str, object], output: Path) -> Path:
    current = output.expanduser().absolute()
    while True:
        if current.is_symlink():
            raise ManifestLifecycleError(f"OUTPUT_PATH_CONTAINS_SYMLINK:{output}")
        if current.parent == current:
            break
        current = current.parent
    target = output.expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            handle.write(dumps_pretty(report, sort_keys=True, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB)
    parser.add_argument("--manifest-root", type=Path, default=DEFAULT_MANIFEST_ROOT)
    parser.add_argument("--bronze-plan-dir", type=Path, default=DEFAULT_LIFECYCLE_PLANS)
    parser.add_argument(
        "--bronze-plan",
        type=Path,
        default=None,
        help="Exact versioned Bronze lifecycle plan; defaults to newest in --bronze-plan-dir",
    )
    parser.add_argument("--journal-archive-root", type=Path, default=DEFAULT_JOURNAL_ARCHIVE_ROOT)
    parser.add_argument("--archive-root", type=Path, default=DEFAULT_MANIFEST_ARCHIVE_ROOT)
    parser.add_argument(
        "--archive-eligible",
        action="store_true",
        help="Write content-addressed gzip copies and verify decompression/readback",
    )
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)

    try:
        bronze_plan = args.bronze_plan or _latest_bronze_plan(args.bronze_plan_dir)
        report = plan_manifest_lifecycle(
            db_path=args.db_path,
            manifest_root=args.manifest_root,
            parity_report_root=None,
            archive_root=args.archive_root,
            archive_verified=args.archive_eligible,
            bronze_lifecycle_plan_path=bronze_plan,
            journal_archive_root=args.journal_archive_root,
        )
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        output = args.output or (args.bronze_plan_dir / f"manifest_lifecycle_plan_{stamp}.json")
        output_path = _write_report(report, output)
    except (ManifestLifecycleError, OSError, ValueError) as exc:
        parser.exit(2, f"Capture manifest lifecycle failed: {type(exc).__name__}: {exc}\n")

    summary = report["summary"]
    print(f"Plan written: {output_path}")
    print(f"Bronze plan: {bronze_plan}")
    print(f"  manifests: {summary['manifest_count']}")
    print(f"  ready_to_archive: {summary['ready_to_archive_count']}")
    print(f"  archived_verified: {summary['archived_verified_count']}")
    print(f"  blocked_manifests: {summary['blocked_manifest_count']}")
    print(f"  blocked_sessions: {summary['blocked_session_count']}")
    print("  archive_format: gzip")
    print("  canonical_manifests_retained: true")
    print("  local_pruning_authorized: false")
    return 2 if summary["blocked_manifest_count"] or summary["blocked_session_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

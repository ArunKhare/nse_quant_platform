"""Plan or archive verified content-addressed capture-ingestion manifests.

This command never deletes canonical manifest files. Archive mode writes a
verified immutable copy to the configured archive root.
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
DEFAULT_PARITY_ROOT = Path("data/medallion/parity_reports/capture_ingestion")
DEFAULT_ARCHIVE_ROOT = Path("data/medallion/archive/manifests/capture_ingestion")


def _has_symlink_component(path: Path) -> bool:
    current = path.expanduser().absolute()
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


def _write_report(report: dict[str, object], output: Path) -> Path:
    if _has_symlink_component(output):
        raise ManifestLifecycleError(f"OUTPUT_PATH_CONTAINS_SYMLINK:{output}")
    resolved = output.expanduser().resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    temporary = resolved.with_name(f".{resolved.name}.tmp")
    temporary.write_text(dumps_pretty(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, resolved)
    return resolved


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB)
    parser.add_argument("--manifest-root", type=Path, default=DEFAULT_MANIFEST_ROOT)
    parser.add_argument("--parity-report-root", type=Path, default=DEFAULT_PARITY_ROOT)
    parser.add_argument("--archive-root", type=Path, default=DEFAULT_ARCHIVE_ROOT)
    parser.add_argument("--archive-verified", action="store_true", help="Copy eligible manifests; retain canonical originals")
    parser.add_argument("--output", type=Path, default=None, help="Plan JSON path; defaults to <db-parent>/lifecycle_plans")
    args = parser.parse_args(argv)

    try:
        report = plan_manifest_lifecycle(
            db_path=args.db_path,
            manifest_root=args.manifest_root,
            parity_report_root=args.parity_report_root,
            archive_root=args.archive_root,
            archive_verified=args.archive_verified,
        )
        if args.output is None:
            output_dir = args.db_path.parent / "lifecycle_plans"
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            output = output_dir / f"manifest_lifecycle_plan_{stamp}.json"
        else:
            output = args.output
        resolved_output = _write_report(report, output)
    except (ManifestLifecycleError, OSError, ValueError) as exc:
        parser.exit(2, f"Manifest lifecycle planning failed: {type(exc).__name__}: {exc}\n")

    summary = report["summary"]
    print(f"Plan written: {resolved_output}")
    print(f"  manifests: {summary['manifest_count']}")
    print(f"  ready_to_archive: {summary['ready_to_archive_count']}")
    print(f"  archived_verified: {summary['archived_verified_count']}")
    print(f"  blocked_manifests: {summary['blocked_manifest_count']}")
    print(f"  blocked_sessions: {summary['blocked_session_count']}")
    print("  canonical_manifests_retained: true")
    print("  local_pruning_authorized: false")
    return 0 if summary["blocked_manifest_count"] == 0 and summary["blocked_session_count"] == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Run the independent option-stream and native IV30 migration acceptance checks."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

from nse_quant.data_platform.native_iv30_migration import reconcile_native_iv30_sidecars
from scripts.migration import reconcile_option_stream_medallion
from scripts.migration.reconcile_option_stream_analytics import reconcile_option_stream_analytics


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--option-stream-source-bronze-db", type=Path, action="append", required=True
    )
    parser.add_argument("--option-stream-source-silver-db", type=Path, required=True)
    parser.add_argument("--option-stream-source-gold-db", type=Path, required=True)
    parser.add_argument("--native-iv30-source-bronze-db", type=Path, required=True)
    parser.add_argument("--native-iv30-source-silver-db", type=Path, required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    raw_option_bronze_paths = [
        path.expanduser() for path in args.option_stream_source_bronze_db
    ]
    if any(path.is_symlink() or not path.is_file() for path in raw_option_bronze_paths):
        parser.error("Option-stream Bronze sources must be regular non-symlink files")
    option_bronze_paths = list(
        dict.fromkeys(path.resolve() for path in raw_option_bronze_paths)
    )
    source_silver_path = args.option_stream_source_silver_db.expanduser()
    source_gold_path = args.option_stream_source_gold_db.expanduser()
    native_bronze_path = args.native_iv30_source_bronze_db.expanduser()
    native_silver_path = args.native_iv30_source_silver_db.expanduser()
    owner_path = args.owner_db.expanduser()
    sources = [
        *option_bronze_paths,
        source_silver_path,
        source_gold_path,
        native_bronze_path,
        native_silver_path,
        owner_path,
    ]
    if any(path.is_symlink() or not path.is_file() for path in sources):
        parser.error("Every source and owner database must exist as a regular non-symlink file")
    resolved = [path.resolve() for path in sources]
    resolved_owner = owner_path.resolve()
    # Option-stream Silver may already be owned by the unified database. All
    # other source stores remain distinct and are reconciled independently.
    unique_sources = [
        path for path in resolved
        if path != resolved_owner or path is owner_path.resolve()
    ]
    normalized_unique = [
        path for index, path in enumerate(resolved)
        if index != 1 or path != resolved_owner
    ]
    if len(set(normalized_unique)) != len(normalized_unique):
        parser.error(
            "Source databases must be distinct; option-stream Silver may equal --owner-db"
        )
    output = args.output.expanduser()
    if output.is_symlink() or output.resolve() in set(resolved):
        parser.error("Output must be a separate non-symlink path")

    owner_path = args.owner_db.expanduser().resolve()
    owner_sha_before = _sha_file(owner_path)
    option_report = reconcile_option_stream_medallion.reconcile(
        option_bronze_paths,
        owner_path,
    )
    option_analytics_report = reconcile_option_stream_analytics(
        option_bronze_paths[0],
        args.option_stream_source_silver_db.expanduser().resolve(),
        args.option_stream_source_gold_db.expanduser().resolve(),
        owner_path,
    )
    native_report = reconcile_native_iv30_sidecars(
        args.native_iv30_source_bronze_db.expanduser().resolve(),
        args.native_iv30_source_silver_db.expanduser().resolve(),
        owner_path,
    )
    owner_sha_after = _sha_file(owner_path)
    owner_stable = owner_sha_before == owner_sha_after
    report: dict[str, Any] = {
        "schema_version": "medallion-source-family-reconciliation@1",
        "option_stream_bronze": option_report,
        "option_stream_silver_gold": option_analytics_report,
        "native_iv30": native_report,
        "owner_database_path": str(owner_path),
        "owner_database_sha256": owner_sha_after,
        "owner_stable_during_reconciliation": owner_stable,
        "status": (
            "PASS"
            if option_report.get("status") == "PASS"
            and option_analytics_report.get("status") == "PASS"
            and native_report.get("status") == "PASS"
            and owner_stable
            else "FAIL"
        ),
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())

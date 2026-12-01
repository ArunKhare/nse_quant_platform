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
    sources = [
        *option_bronze_paths,
        args.option_stream_source_silver_db.expanduser(),
        args.option_stream_source_gold_db.expanduser(),
        args.native_iv30_source_bronze_db.expanduser(),
        args.native_iv30_source_silver_db.expanduser(),
        args.owner_db.expanduser(),
    ]
    if any(path.is_symlink() or not path.is_file() for path in sources):
        parser.error("Every source and owner database must exist as a regular non-symlink file")
    resolved = [path.resolve() for path in sources]
    if len(set(resolved)) != len(resolved):
        parser.error("Every source database and the unified owner database must be distinct")
    output = args.output.expanduser()
    if output.is_symlink() or output.resolve() in set(resolved):
        parser.error("Output must be a separate non-symlink path")

    owner_path = args.owner_db.expanduser().resolve()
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
    report: dict[str, Any] = {
        "schema_version": "medallion-source-family-reconciliation@1",
        "option_stream_bronze": option_report,
        "option_stream_silver_gold": option_analytics_report,
        "native_iv30": native_report,
        "status": (
            "PASS"
            if option_report.get("status") == "PASS"
            and option_analytics_report.get("status") == "PASS"
            and native_report.get("status") == "PASS"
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

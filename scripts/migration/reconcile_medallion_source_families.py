"""Reconcile native IV30 Bronze and S2 Silver sidecars against unified Medallion."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

from nse_quant.data_platform.native_iv30_migration import reconcile_native_iv30_sidecars


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-iv30-source-bronze-db", type=Path, required=True)
    parser.add_argument("--native-iv30-source-silver-db", type=Path, required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    source_bronze = args.native_iv30_source_bronze_db.expanduser()
    source_silver = args.native_iv30_source_silver_db.expanduser()
    owner_path = args.owner_db.expanduser()
    sources = (source_bronze, source_silver, owner_path)
    if any(path.is_symlink() or not path.is_file() for path in sources):
        parser.error("Every source and owner database must exist as a regular non-symlink file")
    resolved_bronze, resolved_silver, resolved_owner = (
        path.resolve() for path in sources
    )
    if len({resolved_bronze, resolved_silver, resolved_owner}) != 3:
        parser.error("Native IV30 Bronze, Silver and unified owner databases must be distinct")

    output = args.output.expanduser()
    if output.is_symlink() or output.resolve() in {
        resolved_bronze, resolved_silver, resolved_owner
    }:
        parser.error("Output must be a separate non-symlink path")

    owner_sha_before = _sha_file(resolved_owner)
    native_report = reconcile_native_iv30_sidecars(
        resolved_bronze,
        resolved_silver,
        resolved_owner,
    )
    owner_sha_after = _sha_file(resolved_owner)
    owner_stable = owner_sha_before == owner_sha_after
    report: dict[str, Any] = {
        "schema_version": "medallion-native-iv30-reconciliation@1",
        "native_iv30": native_report,
        "owner_database_path": str(resolved_owner),
        "owner_database_sha256": owner_sha_after,
        "owner_stable_during_reconciliation": owner_stable,
        "status": "PASS" if native_report.get("status") == "PASS" and owner_stable else "FAIL",
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(output)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())

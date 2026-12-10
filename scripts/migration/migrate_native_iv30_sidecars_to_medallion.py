"""Run native IV30 sidecar migration under the unified owner lock and inventory gate."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_iv30_migration import migrate_native_iv30_sidecars
from scripts.migration.inventory_medallion_sources import DEFAULT_REQUIRED


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_and_validate_inventory(
    report_path: Path,
    *,
    source_bronze: Path,
    source_silver: Path,
    owner_db: Path,
) -> dict[str, Any]:
    """Require a complete, hash-valid, quiescent inventory of the actual stores."""
    if report_path.is_symlink() or not report_path.is_file():
        raise ValueError("NATIVE_IV30_INVENTORY_REPORT_MISSING_OR_UNSAFE")
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if not isinstance(report, dict) or report.get("schema_version") != "medallion-source-inventory@1":
        raise ValueError("NATIVE_IV30_INVENTORY_SCHEMA_MISMATCH")
    unsigned = dict(report)
    supplied_digest = unsigned.pop("report_sha256", None)
    expected_digest = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    if supplied_digest != expected_digest:
        raise ValueError("NATIVE_IV30_INVENTORY_HASH_MISMATCH")
    if report.get("source_scope_complete") is not True:
        raise ValueError("NATIVE_IV30_SOURCE_INVENTORY_INCOMPLETE")
    if not set(DEFAULT_REQUIRED).issubset(set(report.get("required_families", []))):
        raise ValueError("NATIVE_IV30_DEFAULT_SOURCE_FAMILY_SCOPE_REQUIRED")
    for field in (
        "missing_required_families",
        "unresolved_families",
        "missing_ownership_metadata_families",
    ):
        if report.get(field) != []:
            raise ValueError(f"NATIVE_IV30_SOURCE_INVENTORY_OPEN_ITEMS:{field}")

    entries_value = report.get("databases_and_roots")
    if not isinstance(entries_value, list):
        raise ValueError("NATIVE_IV30_SOURCE_INVENTORY_ENTRIES_INVALID")
    entries = {
        str(item.get("family")): item
        for item in entries_value
        if isinstance(item, dict) and isinstance(item.get("family"), str)
    }
    if len(entries) != len(entries_value):
        raise ValueError("NATIVE_IV30_SOURCE_INVENTORY_FAMILY_DUPLICATE")

    for family in DEFAULT_REQUIRED:
        item = entries.get(family)
        if not isinstance(item, dict):
            raise ValueError(f"NATIVE_IV30_SOURCE_FAMILY_NOT_DECLARED:{family}")
        if item.get("status") not in {"INSPECTED", "NO_SOURCE_ROWS_CONFIRMED"}:
            raise ValueError(f"NATIVE_IV30_SOURCE_FAMILY_NOT_INSPECTED:{family}")
        if item.get("writer_lock_status") not in {"NOT_HELD", "NOT_APPLICABLE"}:
            raise ValueError(f"NATIVE_IV30_SOURCE_WRITER_NOT_QUIESCENT:{family}")

    expected_paths = {
        "native_iv30_bronze": source_bronze,
        "native_iv30_silver_sidecar": source_silver,
        "black76_gold": owner_db,
    }
    for family, expected_path in expected_paths.items():
        item = entries[family]
        if item.get("status") != "INSPECTED":
            raise ValueError(f"NATIVE_IV30_REQUIRED_STORE_NOT_INSPECTED:{family}")
        try:
            inventoried_path = Path(str(item["path"])).resolve()
        except (KeyError, OSError, RuntimeError) as exc:
            raise ValueError(f"NATIVE_IV30_INVENTORY_PATH_INVALID:{family}") from exc
        if inventoried_path != expected_path.resolve():
            raise ValueError(f"NATIVE_IV30_INVENTORY_PATH_MISMATCH:{family}")
        if item.get("file_sha256") != _sha_file(expected_path):
            raise ValueError(f"NATIVE_IV30_INVENTORY_FILE_HASH_MISMATCH:{family}")
    if report.get("migration_authorization") is not False:
        raise ValueError("NATIVE_IV30_INVENTORY_AUTHORITY_FLAG_INVALID")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-bronze-db", type=Path, required=True)
    parser.add_argument("--source-silver-db", type=Path, required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--inventory-report", type=Path, required=True)
    parser.add_argument("--actor", required=True)
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    sources = [args.source_bronze_db.expanduser(), args.source_silver_db.expanduser()]
    owner_path = args.owner_db.expanduser()
    inventory_path = args.inventory_report.expanduser()
    output = args.output.expanduser()
    if any(path.is_symlink() or not path.is_file() for path in [*sources, owner_path]):
        parser.error("Source and owner databases must be existing regular non-symlink files")
    resolved_sources = [path.resolve() for path in sources]
    resolved_owner = owner_path.resolve()
    if len(set(resolved_sources)) != 2 or resolved_owner in resolved_sources:
        parser.error("Source databases must be distinct from each other and the owner database")
    if (
        output.is_symlink()
        or output.resolve() in {*resolved_sources, resolved_owner, inventory_path.resolve()}
    ):
        parser.error("Output must be separate from source, owner and inventory report paths")

    try:
        _load_and_validate_inventory(
            inventory_path,
            source_bronze=resolved_sources[0],
            source_silver=resolved_sources[1],
            owner_db=resolved_owner,
        )
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        parser.exit(2, f"NATIVE_IV30_MIGRATION_PREFLIGHT_FAILED:{exc}\n")

    owner = MedallionCaptureConsumer(
        journal_root=resolved_owner.parent / "capture_journals",
        medallion_db=resolved_owner,
        manifest_root=resolved_owner.parent / "manifests" / "capture_ingestion",
        actor=args.actor,
        code_revision=args.code_revision,
    )
    with owner._owner_lock():
        # Recheck the source and owner hashes under the owner lock, before
        # opening the target writable (which may itself update DuckDB metadata).
        _load_and_validate_inventory(
            inventory_path,
            source_bronze=resolved_sources[0],
            source_silver=resolved_sources[1],
            owner_db=resolved_owner,
        )
        with duckdb.connect(str(resolved_owner)) as target:
            report = migrate_native_iv30_sidecars(
                resolved_sources[0],
                resolved_sources[1],
                target,
                actor_id=args.actor,
                code_revision=args.code_revision,
            )
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(output)
    print(json.dumps(report, sort_keys=True))
    bronze_complete = (
        report["bronze"]["migrated_event_count"] + report["bronze"]["exact_retry_count"]
        == report["bronze"]["source_event_count"]
    )
    silver_complete = (
        report["silver"]["migrated_surface_count"] + report["silver"]["exact_retry_count"]
        == report["silver"]["source_surface_count"]
    )
    return 0 if bronze_complete and silver_complete else 2


if __name__ == "__main__":
    raise SystemExit(main())

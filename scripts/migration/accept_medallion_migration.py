"""Run MD2-03..MD2-06 acceptance over frozen source and migration reports.

This command is deliberately offline and fail-closed. It validates signed-by-hash
JSON reports, confirms source immutability, reconciles Silver/Gold and native
IV30 replay/lineage evidence, then performs an isolated backup/restore rehearsal.
It never mutates a source or the active Medallion database.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform import native_surface_recording
from scripts.migration.inventory_medallion_sources import DEFAULT_REQUIRED


def _json_digest(value: dict[str, Any]) -> str:
    unsigned = dict(value)
    unsigned.pop("report_sha256", None)
    payload = json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def _load_report(path: Path, *, schema_version: str) -> dict[str, Any]:
    if _has_symlink_component(path) or not path.is_file():
        raise ValueError(f"ACCEPTANCE_REPORT_MISSING_OR_UNSAFE:{path}")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("schema_version") != schema_version:
        raise ValueError(f"ACCEPTANCE_REPORT_SCHEMA_MISMATCH:{schema_version}")
    if value.get("report_sha256") != _json_digest(value):
        raise ValueError(f"ACCEPTANCE_REPORT_HASH_MISMATCH:{path}")
    return value


def _has_symlink_component(path: Path) -> bool:
    candidate = path.expanduser()
    return any(part.is_symlink() for part in (candidate, *candidate.parents))


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _artifact_manifest(root: Path) -> list[dict[str, Any]]:
    if _has_symlink_component(root) or not root.is_dir():
        raise ValueError(f"ARTIFACT_ROOT_MISSING_OR_UNSAFE:{root}")
    result: list[dict[str, Any]] = []
    for item in sorted(root.rglob("*")):
        if item.is_symlink():
            raise ValueError(f"ARTIFACT_ROOT_CONTAINS_SYMLINK:{item}")
        if item.is_file():
            stat = item.stat()
            result.append(
                {
                    "relative_path": item.relative_to(root).as_posix(),
                    "size_bytes": stat.st_size,
                    "sha256": _file_sha256(item),
                }
            )
    return result


def _artifact_digest(manifest: list[dict[str, Any]]) -> str:
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def _assert_inventory_reconciliation_consistent(
    inventory: dict[str, Any],
    reconciliation: dict[str, Any],
) -> None:
    required = set(DEFAULT_REQUIRED)
    declared_required = set(inventory.get("required_families", []))
    if not required.issubset(declared_required):
        raise ValueError("MD2_DEFAULT_SOURCE_FAMILY_SCOPE_REQUIRED")

    entries = {
        str(item["family"]): item
        for item in inventory["databases_and_roots"]
    }

    def inspected_file(family: str) -> dict[str, Any]:
        item = entries.get(family)
        if (
            not isinstance(item, dict)
            or item.get("status") != "INSPECTED"
            or not isinstance(item.get("file_sha256"), str)
        ):
            raise ValueError(f"MD2_RECONCILIATION_SOURCE_NOT_INVENTORIED:{family}")
        return item

    option_bronze = reconciliation["option_stream_bronze"]
    source_sidecars = option_bronze.get("source_sidecars")
    if not isinstance(source_sidecars, list):
        raise ValueError("MD2_OPTION_STREAM_SOURCE_PATHS_MISSING")
    expected_bronze_paths = {
        str(Path(str(item["path"])).resolve())
        for family, item in entries.items()
        if family.startswith("option_stream_")
        and family.endswith("_bronze")
        and item.get("status") == "INSPECTED"
        and item.get("source_role", "NATIVE_BRONZE_DATABASE") == "NATIVE_BRONZE_DATABASE"
    }
    reconciled_bronze_paths = {
        str(Path(str(item["path"])).resolve())
        for item in source_sidecars
        if isinstance(item, dict) and isinstance(item.get("path"), str)
    }
    if not expected_bronze_paths or reconciled_bronze_paths != expected_bronze_paths:
        raise ValueError("MD2_OPTION_STREAM_INVENTORY_RECONCILIATION_PATH_MISMATCH")

    analytics = reconciliation["option_stream_silver_gold"]
    live_bronze = inspected_file("option_stream_live_bronze")
    silver = inspected_file("option_stream_silver")
    gold = inspected_file("option_stream_gold")
    if (
        analytics.get("source_bronze_database_sha256") != live_bronze["file_sha256"]
        or analytics.get("source_silver_database_sha256") != silver["file_sha256"]
        or analytics.get("source_gold_database_sha256") != gold["file_sha256"]
    ):
        raise ValueError("MD2_OPTION_STREAM_RECONCILIATION_INVENTORY_HASH_MISMATCH")

    native = reconciliation["native_iv30"]
    native_bronze = inspected_file("native_iv30_bronze")
    native_silver = inspected_file("native_iv30_silver")
    if (
        native.get("source_bronze_database_sha256") != native_bronze["file_sha256"]
        or native.get("source_silver_database_sha256") != native_silver["file_sha256"]
    ):
        raise ValueError("MD2_NATIVE_IV30_RECONCILIATION_INVENTORY_HASH_MISMATCH")

    owner = inspected_file("black76_gold")
    if (
        reconciliation.get("owner_database_path") != str(Path(str(owner["path"])).resolve())
        or reconciliation.get("owner_database_sha256") != owner["file_sha256"]
        or reconciliation.get("owner_stable_during_reconciliation") is not True
    ):
        raise ValueError("MD2_OWNER_RECONCILIATION_INVENTORY_HASH_MISMATCH")


def _assert_reconciliation(report: dict[str, Any]) -> None:
    if report.get("status") != "PASS":
        raise ValueError("MD2_RECONCILIATION_NOT_PASS")
    for key in (
        "sidecar_retirement_authorized",
        "writer_cutover_authorized",
        "decision_eligibility_asserted",
    ):
        if report.get(key) is not False:
            raise ValueError(f"MD2_PROHIBITED_AUTHORITY_FLAG:{key}")

    option_bronze = report.get("option_stream_bronze")
    option_analytics = report.get("option_stream_silver_gold")
    native = report.get("native_iv30")
    if not all(
        isinstance(item, dict) and item.get("status") == "PASS"
        for item in (option_bronze, option_analytics, native)
    ):
        raise ValueError("MD2_REQUIRED_RECONCILIATION_FAMILY_MISSING_OR_FAILED")

    assert isinstance(option_bronze, dict)
    assert isinstance(option_analytics, dict)
    assert isinstance(native, dict)

    empty_fields = {
        "option_stream_bronze": (
            "missing_in_unified",
            "source_target_mismatches",
            "migration_receipt_errors",
            "target_only_events",
        ),
        "option_stream_silver_gold": (
            "missing_silver_revisions",
            "missing_source_silver_revisions",
            "silver_replay_mismatches",
            "missing_gold_revisions",
            "gold_replay_mismatches",
            "target_only_silver_revisions",
            "source_only_silver_revisions",
            "target_only_gold_revisions",
            "source_only_gold_revisions",
        ),
        "native_iv30": (
            "missing_bronze_receipts",
            "bronze_replay_mismatches",
            "missing_surface_receipts",
            "surface_replay_mismatches",
        ),
    }
    for family, fields in empty_fields.items():
        item = report[family]
        if not isinstance(item, dict):
            raise ValueError(f"MD2_REQUIRED_RECONCILIATION_FAMILY_MISSING:{family}")
        for field in fields:
            if item.get(field) != []:
                raise ValueError(f"MD2_LINEAGE_EXCEPTION:{family}:{field}")
    if option_analytics.get("source_files_stable") is not True:
        raise ValueError("MD2_OPTION_STREAM_SOURCE_NOT_STABLE")
    if native.get("source_stable_during_reconciliation") is not True:
        raise ValueError("MD2_NATIVE_IV30_SOURCE_NOT_STABLE")
    if option_analytics.get("source_gold_orphan_count") != 0:
        raise ValueError("MD2_OPTION_STREAM_GOLD_ORPHANS_PRESENT")
    if option_analytics.get("target_gold_orphan_count") != 0:
        raise ValueError("MD2_OPTION_STREAM_TARGET_GOLD_ORPHANS_PRESENT")


def _validate_database(path: Path, expected_tables: list[dict[str, Any]]) -> int:
    with duckdb.connect(str(path), read_only=True) as conn:
        actual = conn.execute(
            "SELECT table_schema, table_name, table_type "
            "FROM information_schema.tables "
            "WHERE table_catalog=current_database() ORDER BY table_schema, table_name"
        ).fetchall()
        expected_identity = [
            (str(row["schema"]), str(row["table"]), str(row["type"]))
            for row in expected_tables
        ]
        if actual != expected_identity:
            raise ValueError(f"RESTORED_DATABASE_SCHEMA_MISMATCH:{path}")
        for row in expected_tables:
            schema = '"' + str(row["schema"]).replace('"', '""') + '"'
            table = '"' + str(row["table"]).replace('"', '""') + '"'
            count_row = conn.execute(
                f"SELECT count(*) FROM {schema}.{table}"
            ).fetchone()
            if count_row is None or count_row[0] != row["row_count"]:
                raise ValueError(
                    f"RESTORED_DATABASE_ROW_COUNT_MISMATCH:{row['schema']}.{row['table']}"
                )
        surface_table = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='silver' AND table_name='s2_surface_variants'"
        ).fetchone()
        bronze_table = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='bronze' AND table_name='event_variants'"
        ).fetchone()
        if surface_table is None or bronze_table is None:
            raise ValueError("RESTORED_NATIVE_SURFACE_CATALOG_UNAVAILABLE")
        replay_count = 0
        if surface_table[0] and bronze_table[0]:
            pins = conn.execute(
                "SELECT scope, digest FROM silver.s2_surface_variants ORDER BY scope, digest"
            ).fetchall()
            for observation_id, digest in pins:
                native_surface_recording.replay_medallion_owner(
                    conn,
                    observation_id=str(observation_id),
                    expected_sha256=str(digest),
                )
                replay_count += 1
        return replay_count


def _copy_verified(
    entry: dict[str, Any],
    backup_root: Path,
    restore_root: Path,
) -> dict[str, Any]:
    family = str(entry["family"])
    source = Path(str(entry["path"]))
    if _has_symlink_component(source):
        raise ValueError(f"MD2_SOURCE_SYMLINK:{family}")
    expected_manifest: list[dict[str, Any]] | None
    if "tables" in entry:
        wal_path = Path(str(source) + ".wal")
        if wal_path.exists() or wal_path.is_symlink():
            raise ValueError(f"MD2_DUCKDB_WAL_MUST_BE_CHECKPOINTED:{family}")
        if not source.is_file() or _file_sha256(source) != entry.get("file_sha256"):
            raise ValueError(f"MD2_SOURCE_CHANGED_SINCE_INVENTORY:{family}")
        expected_manifest = None
        source_kind = "duckdb"
    elif "files" in entry:
        expected_manifest = _artifact_manifest(source)
        if expected_manifest != entry["files"]:
            raise ValueError(f"MD2_ARTIFACT_ROOT_CHANGED_SINCE_INVENTORY:{family}")
        source_kind = "artifact_root"
    else:
        raise ValueError(f"MD2_INVENTORY_ENTRY_UNSUPPORTED:{family}")

    family_dir = family.replace("/", "_").replace("\\", "_")
    backup_dir = backup_root / family_dir
    restored_dir = restore_root / family_dir
    if backup_dir.exists() or restored_dir.exists():
        raise ValueError(f"MD2_RECOVERY_DESTINATION_ALREADY_EXISTS:{family}")
    backup_dir.mkdir(parents=True)
    restored_dir.mkdir(parents=True)
    backup_path = backup_dir / source.name
    restored_path = restored_dir / source.name

    if source_kind == "duckdb":
        shutil.copy2(source, backup_path)
        if _file_sha256(backup_path) != entry["file_sha256"]:
            raise ValueError(f"MD2_BACKUP_HASH_MISMATCH:{family}")
        shutil.copy2(backup_path, restored_path)
        if _file_sha256(restored_path) != entry["file_sha256"]:
            raise ValueError(f"MD2_RESTORE_HASH_MISMATCH:{family}")
        native_surface_replay_count = _validate_database(restored_path, entry["tables"])
        backup_hash = entry["file_sha256"]
        restored_hash = _file_sha256(restored_path)
        item_count = len(entry["tables"])
    else:
        native_surface_replay_count = 0
        shutil.copytree(source, backup_path)
        backup_manifest = _artifact_manifest(backup_path)
        if backup_manifest != expected_manifest:
            raise ValueError(f"MD2_BACKUP_CONTENT_MISMATCH:{family}")
        shutil.copytree(backup_path, restored_path)
        restored_manifest = _artifact_manifest(restored_path)
        if restored_manifest != expected_manifest:
            raise ValueError(f"MD2_RESTORE_CONTENT_MISMATCH:{family}")
        backup_hash = _artifact_digest(backup_manifest)
        restored_hash = _artifact_digest(restored_manifest)
        item_count = len(restored_manifest)

    if source_kind == "duckdb":
        source_hash_after = _file_sha256(source)
        if source_hash_after != entry["file_sha256"]:
            raise ValueError(f"MD2_SOURCE_MUTATED_DURING_RECOVERY:{family}")
    else:
        if _artifact_manifest(source) != expected_manifest:
            raise ValueError(f"MD2_SOURCE_MUTATED_DURING_RECOVERY:{family}")
    return {
        "family": family,
        "source_path": str(source),
        "backup_path": str(backup_path),
        "restored_path": str(restored_path),
        "kind": source_kind,
        "backup_sha256": backup_hash,
        "restored_sha256": restored_hash,
        "verified_item_count": item_count,
        "native_surface_replay_count": native_surface_replay_count,
        "status": "PASS",
    }


def accept(
    inventory_path: Path,
    reconciliation_path: Path,
    backup_root: Path,
    restore_root: Path,
    output_path: Path,
) -> dict[str, Any]:
    inventory = _load_report(
        inventory_path, schema_version="medallion-source-inventory@1"
    )
    reconciliation = _load_report(
        reconciliation_path, schema_version="medallion-source-family-reconciliation@1"
    )
    if inventory.get("source_scope_complete") is not True:
        raise ValueError("MD2_SOURCE_INVENTORY_INCOMPLETE")
    if not set(DEFAULT_REQUIRED).issubset(set(inventory.get("required_families", []))):
        raise ValueError("MD2_DEFAULT_SOURCE_FAMILY_SCOPE_REQUIRED")
    open_inventory_fields = (
        "missing_required_families",
        "unresolved_families",
        "missing_ownership_metadata_families",
    )
    if any(inventory.get(field) != [] for field in open_inventory_fields):
        raise ValueError("MD2_SOURCE_INVENTORY_HAS_OPEN_ITEMS")

    entries = inventory.get("databases_and_roots")
    if not isinstance(entries, list) or not entries:
        raise ValueError("MD2_SOURCE_INVENTORY_EMPTY")
    for entry in entries:
        if entry.get("status") == "NO_SOURCE_ROWS_CONFIRMED":
            continue
        if entry.get("status") != "INSPECTED":
            raise ValueError(f"MD2_SOURCE_NOT_INSPECTED:{entry.get('family')}")
        if entry.get("writer_lock_status") not in {"NOT_HELD", "NOT_APPLICABLE"}:
            raise ValueError(f"MD2_SOURCE_WRITER_NOT_QUIESCENT:{entry.get('family')}")

    _assert_reconciliation(reconciliation)
    _assert_inventory_reconciliation_consistent(inventory, reconciliation)

    roots = (backup_root.expanduser().resolve(), restore_root.expanduser().resolve())
    output = output_path.expanduser()
    if roots[0] == roots[1] or roots[0] in roots[1].parents or roots[1] in roots[0].parents:
        raise ValueError("MD2_RECOVERY_ROOTS_MUST_BE_SEPARATE")
    if _has_symlink_component(output):
        raise ValueError("MD2_OUTPUT_MUST_NOT_TRAVERSE_SYMLINKS")
    if output.exists():
        raise ValueError("MD2_OUTPUT_ALREADY_EXISTS")
    if output.resolve() in {inventory_path.resolve(), reconciliation_path.resolve()}:
        raise ValueError("MD2_OUTPUT_MUST_NOT_OVERWRITE_INPUT_REPORT")
    if any(
        output.resolve() == root.resolve()
        or output.resolve() in root.resolve().parents
        or root.resolve() in output.resolve().parents
        for root in roots
    ):
        raise ValueError("MD2_OUTPUT_MUST_BE_OUTSIDE_RECOVERY_ROOTS")
    for root in roots:
        if _has_symlink_component(root):
            raise ValueError(f"MD2_RECOVERY_ROOT_MUST_NOT_TRAVERSE_SYMLINKS:{root}")
        if root.exists() and any(root.iterdir()):
            raise ValueError(f"MD2_RECOVERY_ROOT_MUST_BE_NEW_OR_EMPTY:{root}")
        root.mkdir(parents=True, exist_ok=True)
    for entry in entries:
        if entry.get("status") == "INSPECTED":
            source = Path(str(entry["path"])).resolve()
            for root in (*roots, output.resolve()):
                if root == source or source in root.parents or root in source.parents:
                    raise ValueError(f"MD2_RECOVERY_PATH_OVERLAPS_SOURCE:{entry['family']}")

    family_dirs = [
        str(entry["family"]).replace("/", "_").replace("\\\\", "_")
        for entry in entries
        if entry.get("status") == "INSPECTED"
    ]
    if len(family_dirs) != len(set(family_dirs)):
        raise ValueError("MD2_RECOVERY_FAMILY_DIRECTORY_COLLISION")
    recovery = [
        _copy_verified(entry, roots[0], roots[1])
        for entry in entries
        if entry.get("status") == "INSPECTED"
    ]
    if not recovery:
        raise ValueError("MD2_RECOVERY_NO_SOURCES_VERIFIED")
    expected_native_replays = reconciliation["native_iv30"].get(
        "source_surface_record_count"
    )
    actual_native_replays = sum(
        int(item["native_surface_replay_count"]) for item in recovery
    )
    if (
        not isinstance(expected_native_replays, int)
        or expected_native_replays < 0
        or actual_native_replays < expected_native_replays
    ):
        raise ValueError("MD2_RESTORED_NATIVE_IV30_REPLAY_COUNT_MISMATCH")

    report: dict[str, Any] = {
        "schema_version": "medallion-migration-acceptance@1",
        "accepted_at": datetime.now(UTC).isoformat(),
        "source_inventory_sha256": inventory["report_sha256"],
        "source_reconciliation_sha256": reconciliation["report_sha256"],
        "gates": {
            "MD2-03": {
                "status": "PASS",
                "detail": (
                    "Complete, hashed, quiescent source inventory; source hashes "
                    "rechecked during recovery."
                ),
            },
            "MD2-04": {
                "status": "PASS",
                "detail": "Option-stream Silver/Gold and native IV30 replay parity accepted.",
            },
            "MD2-05": {
                "status": "PASS",
                "detail": (
                    "Bronze migration receipts, Silver/Gold replay and native IV30 "
                    "audit lineage have no reported exceptions."
                ),
            },
            "MD2-06": {
                "status": "PASS",
                "detail": (
                    "Isolated backups restored; hashes, DuckDB schema/row counts and "
                    "retained native S2 replay verified."
                ),
            },
        },
        "recovery_items": recovery,
        "status": "PASS",
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
        "live_execution_authorized": False,
    }
    report["report_sha256"] = _json_digest(report)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory-report", type=Path, required=True)
    parser.add_argument("--reconciliation-report", type=Path, required=True)
    parser.add_argument("--backup-root", type=Path, required=True)
    parser.add_argument("--restore-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = accept(
            args.inventory_report,
            args.reconciliation_report,
            args.backup_root,
            args.restore_root,
            args.output,
        )
    except (OSError, ValueError, duckdb.Error) as exc:
        parser.exit(2, f"MD2_ACCEPTANCE_FAILED:{exc}\n")
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

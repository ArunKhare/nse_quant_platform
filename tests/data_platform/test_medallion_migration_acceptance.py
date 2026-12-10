from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from scripts.migration.accept_medallion_migration import _json_digest, accept
from scripts.migration.inventory_medallion_sources import (
    DEFAULT_REQUIRED,
    LOGICAL_TABLE_FAMILY_SCOPES,
    build_inventory,
)

ARTIFACT_FAMILIES = {"kite_capture_journal", "immutable_market_state_snapshots"}


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _complete_inventory(tmp_path: Path) -> tuple[dict[str, Any], dict[str, Path]]:
    databases: list[tuple[str, Path, dict[str, Any]]] = []
    artifact_roots: list[tuple[str, Path, dict[str, Any]]] = []
    paths: dict[str, Path] = {}
    metadata = {
        "owner": "test_owner",
        "writer": "test_writer",
        "readers": ["test_reader"],
        "writer_lock_status": "NOT_HELD",
    }
    for family in DEFAULT_REQUIRED:
        if family in ARTIFACT_FAMILIES:
            root = tmp_path / family
            root.mkdir()
            (root / "segment.json").write_text('{"segment":1}', encoding="utf-8")
            artifact_roots.append((family, root, dict(metadata)))
            paths[family] = root
            continue
        database = tmp_path / f"{family}.duckdb"
        with duckdb.connect(str(database)) as conn:
            if family == "legacy_market_data":
                conn.execute("CREATE SCHEMA bronze")
                conn.execute("CREATE TABLE bronze.events (event_id VARCHAR, value INTEGER)")
                conn.execute("INSERT INTO bronze.events VALUES ('event-1', 42), ('event-2', 84)")
            else:
                scoped_table = LOGICAL_TABLE_FAMILY_SCOPES.get(family)
                if scoped_table is not None:
                    schema, table = scoped_table[0].split(".", 1)
                    conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
                    conn.execute(
                        f'CREATE TABLE "{schema}"."{table}" (event_id VARCHAR)'
                    )
                    conn.execute(
                        f'INSERT INTO "{schema}"."{table}" VALUES (?)',
                        [family],
                    )
                else:
                    conn.execute("CREATE TABLE inventory_marker (family VARCHAR)")
                    conn.execute("INSERT INTO inventory_marker VALUES (?)", [family])
        databases.append((family, database, dict(metadata)))
        paths[family] = database
    return build_inventory(databases, artifact_roots, DEFAULT_REQUIRED), paths


def _reconciliation(paths: dict[str, Path]) -> dict[str, Any]:
    # The historical option stream is a logical SQL source inside the
    # legacy database, not a native Bronze sidecar.
    bronze_families = ("option_stream_live_bronze",)
    return {
        "schema_version": "medallion-source-family-reconciliation@1",
        "status": "PASS",
        "option_stream_bronze": {
            "status": "PASS",
            "source_sidecars": [{"path": str(paths[family].resolve()), "event_count": 1} for family in bronze_families],
            "missing_in_unified": [],
            "source_target_mismatches": [],
            "migration_receipt_errors": [],
            "target_only_events": [],
        },
        "option_stream_silver_gold": {
            "status": "PASS",
            "source_bronze_database_sha256": _sha(paths["option_stream_live_bronze"]),
            "source_silver_database_sha256": _sha(paths["option_stream_silver"]),
            "source_gold_database_sha256": _sha(paths["option_stream_gold"]),
            "missing_silver_revisions": [],
            "missing_source_silver_revisions": [],
            "silver_replay_mismatches": [],
            "missing_gold_revisions": [],
            "gold_replay_mismatches": [],
            "target_only_silver_revisions": [],
            "source_only_silver_revisions": [],
            "target_only_gold_revisions": [],
            "source_only_gold_revisions": [],
            "source_files_stable": True,
            "source_gold_orphan_count": 0,
            "target_gold_orphan_count": 0,
        },
        "native_iv30": {
            "status": "PASS",
            "source_bronze_database_sha256": _sha(paths["native_iv30_bronze"]),
            "source_silver_database_sha256": _sha(paths["native_iv30_silver"]),
            "source_surface_record_count": 0,
            "missing_bronze_receipts": [],
            "bronze_replay_mismatches": [],
            "missing_surface_receipts": [],
            "surface_replay_mismatches": [],
            "source_stable_during_reconciliation": True,
        },
        "owner_database_path": str(paths["black76_gold"].resolve()),
        "owner_database_sha256": _sha(paths["black76_gold"]),
        "owner_stable_during_reconciliation": True,
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }


def _write_report(path: Path, report: dict[str, Any]) -> None:
    report["report_sha256"] = _json_digest(report)
    path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def test_acceptance_requires_all_gates_and_restores_duckdb_exactly(tmp_path: Path) -> None:
    inventory, paths = _complete_inventory(tmp_path)
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    _write_report(inventory_path, inventory)
    _write_report(reconciliation_path, _reconciliation(paths))

    report = accept(
        inventory_path,
        reconciliation_path,
        tmp_path / "backups",
        tmp_path / "restores",
        tmp_path / "acceptance.json",
    )

    assert report["status"] == "PASS"
    assert {key: value["status"] for key, value in report["gates"].items()} == {
        "MD2-03": "PASS",
        "MD2-04": "PASS",
        "MD2-05": "PASS",
        "MD2-06": "PASS",
    }
    database_restore = next(
        Path(item["restored_path"]) for item in report["recovery_items"] if item["family"] == "legacy_market_data"
    )
    with duckdb.connect(str(database_restore), read_only=True) as conn:
        assert conn.execute("SELECT * FROM bronze.events ORDER BY event_id").fetchall() == [
            ("event-1", 42),
            ("event-2", 84),
        ]
    artifact_restore = next(
        Path(item["restored_path"]) for item in report["recovery_items"] if item["family"] == "kite_capture_journal"
    )
    assert (artifact_restore / "segment.json").read_text(encoding="utf-8") == '{"segment":1}'
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False
    assert report["live_execution_authorized"] is False


def test_acceptance_rejects_uncheckpointed_duckdb_wal(tmp_path: Path) -> None:
    inventory, paths = _complete_inventory(tmp_path)
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    _write_report(inventory_path, inventory)
    _write_report(reconciliation_path, _reconciliation(paths))
    Path(str(paths["legacy_market_data"]) + ".wal").write_bytes(b"uncheckpointed")

    with pytest.raises(ValueError, match="MD2_DUCKDB_WAL_MUST_BE_CHECKPOINTED"):
        accept(
            inventory_path,
            reconciliation_path,
            tmp_path / "backups",
            tmp_path / "restores",
            tmp_path / "acceptance.json",
        )


def test_acceptance_fails_closed_on_lineage_exceptions(tmp_path: Path) -> None:
    inventory, paths = _complete_inventory(tmp_path)
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    reconciliation = _reconciliation(paths)
    reconciliation["option_stream_bronze"]["migration_receipt_errors"] = ["MIGRATION_RECEIPT_MISSING:event-1"]
    _write_report(inventory_path, inventory)
    _write_report(reconciliation_path, reconciliation)

    with pytest.raises(ValueError, match="MD2_LINEAGE_EXCEPTION"):
        accept(
            inventory_path,
            reconciliation_path,
            tmp_path / "backups",
            tmp_path / "restores",
            tmp_path / "acceptance.json",
        )
    assert not (tmp_path / "backups").exists()


def test_acceptance_rejects_target_only_option_stream_analytics(tmp_path: Path) -> None:
    inventory, paths = _complete_inventory(tmp_path)
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    reconciliation = _reconciliation(paths)
    reconciliation["option_stream_silver_gold"]["target_only_silver_revisions"] = [
        "unexpected-target-revision"
    ]
    _write_report(inventory_path, inventory)
    _write_report(reconciliation_path, reconciliation)

    with pytest.raises(ValueError, match="MD2_LINEAGE_EXCEPTION"):
        accept(
            inventory_path,
            reconciliation_path,
            tmp_path / "backups",
            tmp_path / "restores",
            tmp_path / "acceptance.json",
        )

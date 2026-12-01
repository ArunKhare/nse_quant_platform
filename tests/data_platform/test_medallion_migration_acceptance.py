from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from scripts.migration.accept_medallion_migration import (
    _json_digest,
    accept,
)
from scripts.migration.inventory_medallion_sources import build_inventory


def _write_report(path: Path, report: dict[str, Any]) -> None:
    report["report_sha256"] = _json_digest(report)
    path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _reconciliation() -> dict[str, Any]:
    return {
        "schema_version": "medallion-source-family-reconciliation@1",
        "status": "PASS",
        "option_stream_bronze": {
            "status": "PASS",
            "missing_in_unified": [],
            "source_target_mismatches": [],
            "migration_receipt_errors": [],
            "target_only_events": [],
        },
        "option_stream_silver_gold": {
            "status": "PASS",
            "missing_silver_revisions": [],
            "missing_source_silver_revisions": [],
            "silver_replay_mismatches": [],
            "missing_gold_revisions": [],
            "gold_replay_mismatches": [],
            "source_files_stable": True,
            "source_gold_orphan_count": 0,
        },
        "native_iv30": {
            "status": "PASS",
            "missing_bronze_receipts": [],
            "bronze_replay_mismatches": [],
            "missing_surface_receipts": [],
            "surface_replay_mismatches": [],
            "source_stable_during_reconciliation": True,
        },
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }


def test_acceptance_requires_all_gates_and_restores_duckdb_exactly(tmp_path: Path) -> None:
    source = tmp_path / "source.duckdb"
    with duckdb.connect(str(source)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE TABLE bronze.events (event_id VARCHAR, value INTEGER)")
        conn.execute("INSERT INTO bronze.events VALUES ('event-1', 42), ('event-2', 84)")

    artifact_root = tmp_path / "capture-journal"
    artifact_root.mkdir()
    (artifact_root / "segment.json").write_text('{"segment":1}', encoding="utf-8")
    inventory = build_inventory(
        [
            (
                "source_family",
                source,
                {
                    "owner": "source_owner",
                    "writer": "source_writer",
                    "readers": ["medallion_owner"],
                    "writer_lock_status": "NOT_HELD",
                },
            )
        ],
        [
            (
                "capture_journal",
                artifact_root,
                {
                    "owner": "kite_stream",
                    "writer": "kite_stream",
                    "readers": ["medallion_owner"],
                    "writer_lock_status": "NOT_HELD",
                },
            )
        ],
        ("source_family", "capture_journal"),
    )
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    _write_report(inventory_path, inventory)
    _write_report(reconciliation_path, _reconciliation())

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
        Path(item["restored_path"])
        for item in report["recovery_items"]
        if item["kind"] == "duckdb"
    )
    with duckdb.connect(str(database_restore), read_only=True) as conn:
        assert conn.execute("SELECT * FROM bronze.events ORDER BY event_id").fetchall() == [
            ("event-1", 42),
            ("event-2", 84),
        ]
    artifact_restore = next(
        Path(item["restored_path"])
        for item in report["recovery_items"]
        if item["kind"] == "artifact_root"
    )
    assert (artifact_restore / "segment.json").read_text(encoding="utf-8") == '{"segment":1}'
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False
    assert report["live_execution_authorized"] is False


def test_acceptance_fails_closed_on_lineage_exceptions(tmp_path: Path) -> None:
    source = tmp_path / "source.duckdb"
    with duckdb.connect(str(source)) as conn:
        conn.execute("CREATE TABLE events (event_id VARCHAR)")
        conn.execute("INSERT INTO events VALUES ('event-1')")
    inventory = build_inventory(
        [
            (
                "source_family",
                source,
                {
                    "owner": "source_owner",
                    "writer": "source_writer",
                    "readers": ["none"],
                    "writer_lock_status": "NOT_HELD",
                },
            )
        ],
        [],
        ("source_family",),
    )
    inventory_path = tmp_path / "inventory.json"
    reconciliation_path = tmp_path / "reconciliation.json"
    reconciliation = _reconciliation()
    reconciliation["option_stream_bronze"]["migration_receipt_errors"] = [
        "MIGRATION_RECEIPT_MISSING:event-1"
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
    assert not (tmp_path / "backups").exists()

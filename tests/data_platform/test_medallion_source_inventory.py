from __future__ import annotations

from pathlib import Path

import duckdb

from scripts.migration.inventory_medallion_sources import build_inventory


def test_inventory_is_complete_only_when_every_required_family_is_declared_and_inspected(
    tmp_path: Path,
) -> None:
    database = tmp_path / "market_data.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE TABLE bronze.spot (event_ts TIMESTAMP, value DOUBLE)")
        conn.execute("INSERT INTO bronze.spot VALUES ('2026-11-30 10:00:00', 100.0)")

    partial = build_inventory(
        [
            (
                "legacy_market_data",
                database,
                {
                    "owner": "legacy",
                    "writer": "legacy_ingestor",
                    "readers": ["paper_loop"],
                    "writer_lock_status": "NOT_HELD",
                },
            )
        ],
        [],
        ("legacy_market_data", "native_iv30_bronze"),
    )
    assert partial["source_scope_complete"] is False
    assert partial["missing_required_families"] == ["native_iv30_bronze"]

    native_bronze = tmp_path / "native_iv30_bronze.duckdb"
    with duckdb.connect(str(native_bronze)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE TABLE bronze.option_chain (received_at TIMESTAMP, payload BLOB)")

    complete = build_inventory(
        [
            (
                "legacy_market_data",
                database,
                {
                    "owner": "legacy",
                    "writer": "legacy_ingestor",
                    "readers": ["paper_loop"],
                    "writer_lock_status": "NOT_HELD",
                },
            ),
            (
                "native_iv30_bronze",
                native_bronze,
                {
                    "owner": "native_iv30",
                    "writer": "native_iv30",
                    "readers": ["surface_provider"],
                    "writer_lock_status": "NOT_HELD",
                },
            ),
        ],
        [],
        ("legacy_market_data", "native_iv30_bronze"),
    )
    assert complete["source_scope_complete"] is True
    assert complete["ownership_is_operator_declared"] is True
    entry = complete["databases_and_roots"][0]
    assert entry["tables"][0]["row_count"] == 1
    assert entry["tables"][0]["date_range"]["minimum"].startswith("2026-11-30")
    assert complete["writer_cutover_authorized"] is False


def test_inventory_marks_missing_database_as_unresolved(tmp_path: Path) -> None:
    report = build_inventory(
        [("native_iv30_bronze", tmp_path / "missing.duckdb", {})],
        [],
        ("native_iv30_bronze",),
    )
    assert report["source_scope_complete"] is False
    assert report["unresolved_families"] == ["native_iv30_bronze"]


def test_inventory_requires_explicit_confirmation_for_absent_legacy_source(tmp_path: Path) -> None:
    metadata = {
        "owner": "legacy_market_data_owner",
        "writer": "no_active_writer_confirmed",
        "readers": ["none"],
        "writer_lock_status": "NOT_APPLICABLE",
    }
    report = build_inventory(
        [("legacy_market_data", tmp_path / "market_data.duckdb", metadata)],
        [],
        ("legacy_market_data",),
        ("legacy_market_data",),
    )
    assert report["source_scope_complete"] is True
    assert report["databases_and_roots"][0]["status"] == "NO_SOURCE_ROWS_CONFIRMED"

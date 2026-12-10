from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from scripts.migration.inventory_medallion_sources import (
    build_inventory,
    configured_artifact_root_specs,
)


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


def test_inventory_identifies_logical_families_sharing_unified_medallion_store(
    tmp_path: Path,
) -> None:
    database = tmp_path / "medallion.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE SCHEMA silver")
        conn.execute(
            "CREATE TABLE silver.option_stream_observations "
            "(event_ts TIMESTAMP, observation_id VARCHAR)"
        )
        conn.execute(
            "INSERT INTO silver.option_stream_observations "
            "VALUES ('2026-12-04 10:00:00', 'observation-1')"
        )

    report = build_inventory(
        [
            ("black76_gold", database, {}),
            ("option_stream_silver", database, {}),
        ],
        [],
        ("black76_gold", "option_stream_silver"),
    )

    assert report["source_scope_complete"] is False
    entries = {item["family"]: item for item in report["databases_and_roots"]}
    assert entries["option_stream_silver"]["status"] == "INSPECTED"
    assert entries["option_stream_silver"]["storage_layout"] == (
        "SHARED_UNIFIED_MEDALLION_DATABASE"
    )
    assert entries["option_stream_silver"]["physical_store_families"] == [
        "black76_gold",
        "option_stream_silver",
    ]
    assert entries["option_stream_silver"]["file_sha256"] == entries["black76_gold"]["file_sha256"]
    assert report["writer_cutover_authorized"] is False
    assert report["sidecar_retirement_authorized"] is False

def test_configured_capture_journal_root_is_inventoried_from_medallion_settings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    session = journal_root / "session-001"
    session.mkdir(parents=True)
    (session / "session_start.json").write_text(
        '{"capture_session_id":"session-001"}\n',
        encoding="utf-8",
    )
    market_state_root = tmp_path / "market_state"
    (market_state_root / "snapshots").mkdir(parents=True)
    (market_state_root / "history" / "manifests").mkdir(parents=True)
    (market_state_root / "latest.json").write_text(
        '{"schema_version":"market_state_v1"}\n',
        encoding="utf-8",
    )
    (market_state_root / "snapshots" / "snapshot-001.json").write_text(
        '{"schema_version":"market_state_v1"}\n',
        encoding="utf-8",
    )
    settings = SimpleNamespace(
        medallion=SimpleNamespace(
            root_path=tmp_path / "medallion",
            bronze=SimpleNamespace(root_path=tmp_path / "bronze"),
        )
    )
    monkeypatch.setattr(
        "scripts.migration.inventory_medallion_sources.get_settings",
        lambda: settings,
    )

    roots = configured_artifact_root_specs()
    assert roots == [
        ("kite_capture_journal", journal_root),
        ("immutable_market_state_snapshots", market_state_root),
        ("captured_rv", market_state_root / "snapshots"),
    ]

    report = build_inventory(
        [],
        [
            (
                family,
                path,
                {
                    "owner": (
                        "native_kite_capture"
                        if family == "kite_capture_journal"
                        else "kite_stream"
                    ),
                    "writer": (
                        "kite_capture_cli"
                        if family == "kite_capture_journal"
                        else "kite_stream"
                    ),
                    "readers": (
                        ["medallion_capture_consumer"]
                        if family == "kite_capture_journal"
                        else ["UNRECONCILED_EXTERNAL_OR_OPERATOR_CONSUMERS"]
                    ),
                    "writer_lock_status": "SESSION_EXCLUSIVE_CREATE",
                },
            )
            for family, path in roots
        ],
        ("kite_capture_journal", "immutable_market_state_snapshots"),
    )

    assert report["source_scope_complete"] is True
    entries = {item["family"]: item for item in report["databases_and_roots"]}
    journal_entry = entries["kite_capture_journal"]
    assert journal_entry["status"] == "INSPECTED"
    assert journal_entry["file_count"] == 1
    assert journal_entry["files"][0]["relative_path"] == "session-001/session_start.json"
    market_state_entry = entries["immutable_market_state_snapshots"]
    assert market_state_entry["status"] == "INSPECTED"
    assert market_state_entry["file_count"] == 2
    assert {
        item["relative_path"] for item in market_state_entry["files"]
    } == {"latest.json", "snapshots/snapshot-001.json"}
    assert report["migration_authorization"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["sidecar_retirement_authorized"] is False
    assert report["decision_eligibility_asserted"] is False

def test_inventory_exposes_legacy_source_tables_without_claiming_bronze_targets(
    tmp_path: Path,
) -> None:
    database = tmp_path / "legacy.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute(
            "CREATE TABLE main.daily_rv_observations "
            "(symbol VARCHAR, trading_date DATE, rv DOUBLE, observation_count BIGINT)"
        )
        conn.execute(
            "INSERT INTO main.daily_rv_observations "
            "VALUES ('NIFTY', DATE '2026-11-30', 0.12, 375)"
        )
        conn.execute(
            "CREATE TABLE main.underlying_iv_observations "
            "(ts TIMESTAMPTZ, underlying VARCHAR, expiry DATE, iv DOUBLE, "
            "spot DOUBLE, source VARCHAR)"
        )
        conn.execute(
            "INSERT INTO main.underlying_iv_observations "
            "VALUES (TIMESTAMPTZ '2026-11-30 10:00:00+00', 'NIFTY', "
            "DATE '2026-12-31', 0.14, 24000.0, 'legacy')"
        )
        conn.execute(
            "CREATE TABLE main.option_stream "
            "(run_id VARCHAR, ts TIMESTAMPTZ, instrument_token BIGINT)"
        )
        conn.execute(
            "CREATE TABLE main.spot_candles "
            "(instrument_token BIGINT, symbol VARCHAR, interval VARCHAR, ts TIMESTAMPTZ)"
        )

    report = build_inventory(
        [("legacy_market_data", database, {})],
        [],
        ("legacy_market_data", "legacy_underlying_iv_observations_bronze"),
    )

    legacy = report["databases_and_roots"][0]
    contracts = {
        item["family"]: item for item in legacy["legacy_source_contracts"]
    }
    option_stream = contracts["legacy_option_stream_sql_source"]
    assert option_stream["source_table"] == "main.option_stream"
    assert option_stream["source_table_status"] == "INSPECTED"
    assert option_stream["source_tables_observed"][0]["row_count"] == 0
    assert option_stream["payload_format"] == "legacy-option-stream-snapshot@1"
    assert option_stream["origin_kind"] == "historical_import"
    assert option_stream["calculated_fields_policy"] == (
        "RETAINED_AUDIT_ONLY_RECOMPUTE_IN_MEDALLION"
    )

    spot_candles = contracts["legacy_spot_candles_sql_source"]
    assert spot_candles["source_table"] == "main.spot_candles"
    assert spot_candles["source_table_status"] == "INSPECTED"
    assert spot_candles["source_tables_observed"][0]["row_count"] == 0
    assert spot_candles["payload_format"] == "legacy-spot-candles-snapshot@1"
    assert spot_candles["origin_kind"] == "legacy_snapshot"

    iv = contracts["legacy_underlying_iv_observations_bronze"]
    assert iv["source_table"] == "main.underlying_iv_observations"
    assert iv["source_table_status"] == "INSPECTED"
    assert iv["source_tables_observed"][0]["row_count"] == 1
    assert iv["payload_format"] == "legacy-underlying-iv-snapshot@1"
    assert iv["origin_kind"] == "legacy_snapshot"
    assert iv["bronze_target_status"] == "NOT_CONFIGURED_IN_SETTINGS"

    rv = contracts["legacy_daily_rv_bronze"]
    rv_observations = contracts["legacy_daily_rv_observations_bronze"]
    assert rv["source_table"] == rv_observations["source_table"]
    assert rv["payload_format"] != rv_observations["payload_format"]
    assert rv["source_tables_observed"][0]["row_count"] == 1
    assert rv_observations["source_tables_observed"][0]["row_count"] == 1

    assert report["source_scope_complete"] is False
    assert "legacy_underlying_iv_observations_bronze" in report["missing_required_families"]
    assert report["migration_authorization"] is False
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False


def test_captured_rv_negative_source_finding_does_not_satisfy_required_family() -> None:
    report = build_inventory([], [], ("captured_rv",))

    # A negative source finding must not be treated as a declared/migrated family.
    assert report["declared_families"] == []
    assert report["missing_required_families"] == ["captured_rv"]
    assert report["unresolved_families"] == []
    assert report["source_scope_complete"] is False
    assert report["migration_authorization"] is False
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False


def test_inventory_scopes_legacy_logical_families_to_their_source_tables(tmp_path: Path) -> None:
    database = tmp_path / "legacy.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE TABLE main.option_stream (run_id VARCHAR, ts TIMESTAMPTZ)")
        conn.execute("INSERT INTO main.option_stream VALUES ('r1', TIMESTAMPTZ '2026-12-01 10:00:00+00')")
        conn.execute("CREATE TABLE main.daily_rv_observations (symbol VARCHAR, rv DOUBLE)")
        conn.execute("INSERT INTO main.daily_rv_observations VALUES ('NIFTY', 0.12)")
        conn.execute("CREATE TABLE main.underlying_iv_observations (symbol VARCHAR, iv DOUBLE)")
        conn.execute("INSERT INTO main.underlying_iv_observations VALUES ('NIFTY', 0.14)")
    metadata = {
        "owner": "legacy_market_data_owner",
        "writer": "legacy_market_data_writer",
        "readers": ["migration_inventory"],
        "writer_lock_status": "NOT_HELD",
    }
    families = [
        "option_stream_historical_bronze",
        "legacy_daily_rv_bronze",
        "legacy_daily_rv_observations_bronze",
        "legacy_underlying_iv_observations_bronze",
    ]
    report = build_inventory(
        [(family, database, metadata) for family in families],
        [],
        tuple(families),
    )
    entries = {item["family"]: item for item in report["databases_and_roots"]}
    assert report["source_scope_complete"] is True
    assert entries["option_stream_historical_bronze"]["source_role"] == "LEGACY_SQL_SOURCE_NOT_BRONZE"
    assert entries["option_stream_historical_bronze"]["source_table_scope"] == "main.option_stream"
    assert [item["table"] for item in entries["option_stream_historical_bronze"]["tables"]] == ["option_stream"]
    assert [item["table"] for item in entries["legacy_daily_rv_bronze"]["tables"]] == ["daily_rv_observations"]
    assert [item["table"] for item in entries["legacy_daily_rv_observations_bronze"]["tables"]] == ["daily_rv_observations"]
    assert [item["table"] for item in entries["legacy_underlying_iv_observations_bronze"]["tables"]] == ["underlying_iv_observations"]
    assert all(item["storage_layout"] == "LOGICAL_TABLE_ALIAS" for item in entries.values())
    assert len({item["file_sha256"] for item in entries.values()}) == 1
    assert report["writer_cutover_authorized"] is False
    assert report["sidecar_retirement_authorized"] is False

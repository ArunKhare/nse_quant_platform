from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import scripts.migration.inventory_medallion_sources as inventory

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
        conn.execute("CREATE SCHEMA gold")
        conn.execute(
            "CREATE TABLE silver.option_stream_observations "
            "(event_ts TIMESTAMP, observation_id VARCHAR)"
        )
        conn.execute(
            "INSERT INTO silver.option_stream_observations "
            "VALUES ('2026-12-04 10:00:00', 'observation-1')"
        )
        conn.execute(
            "CREATE TABLE gold.option_chain_feature_sets "
            "(recorded_at TIMESTAMP, feature_revision_id VARCHAR)"
        )

    report = build_inventory(
        [
            ("black76_gold", database, {}),
            ("option_stream_silver", database, {}),
            ("option_stream_gold", database, {}),
        ],
        [],
        ("black76_gold", "option_stream_silver", "option_stream_gold"),
    )

    assert report["source_scope_complete"] is False
    entries = {item["family"]: item for item in report["databases_and_roots"]}
    for family in ("option_stream_silver", "option_stream_gold"):
        assert entries[family]["status"] == "INSPECTED"
        assert entries[family]["storage_layout"] == "SHARED_UNIFIED_MEDALLION_DATABASE"
        assert entries[family]["physical_store_families"] == [
            "black76_gold",
            "option_stream_gold",
            "option_stream_silver",
        ]
        assert entries[family]["file_sha256"] == entries["black76_gold"]["file_sha256"]
    assert report["writer_cutover_authorized"] is False
    assert report["sidecar_retirement_authorized"] is False


def test_configured_option_stream_gold_uses_unified_medallion_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "medallion"
    settings = SimpleNamespace(
        storage=SimpleNamespace(db_path=tmp_path / "legacy.duckdb"),
        medallion=SimpleNamespace(
            root_path=root,
            bronze=SimpleNamespace(root_path=root / "bronze"),
            silver=SimpleNamespace(root_path=root / "silver"),
            gold=SimpleNamespace(root_path=root / "gold"),
        ),
    )
    monkeypatch.setattr(inventory, "get_settings", lambda: settings)
    monkeypatch.setattr(
        inventory.NativeIV30StorePaths,
        "from_settings",
        staticmethod(lambda _settings: None),
    )
    monkeypatch.setattr(
        inventory,
        "option_stream_bronze_path",
        lambda _settings: root / "bronze" / "option_stream.duckdb",
    )
    monkeypatch.setattr(
        inventory,
        "operational_store_path",
        lambda _store: tmp_path / "operational.duckdb",
    )

    configured = dict(inventory.configured_database_specs())
    unified = root / "medallion.duckdb"

    assert configured["option_stream_silver"] == unified
    assert configured["option_stream_gold"] == unified
    assert configured["black76_gold"] == unified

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
        ("kite_capture_journal", "immutable_market_state_snapshots", "captured_rv"),
    )

    assert report["source_scope_complete"] is False
    assert report["unresolved_source_contract_families"] == ["captured_rv"]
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
    captured_rv_entry = entries["captured_rv"]
    assert captured_rv_entry["status"] == "INSPECTED"
    assert captured_rv_entry["source_contract_status"] == "IMPLEMENTED_AWAITING_QA"
    contract = captured_rv_entry["source_contract"]
    assert contract["codec"] == "captured-rv-market-state-bronze@1"
    assert contract["payload_schema"] == "market_state_v1"
    assert contract["raw_payload_target"] == "bronze.event_variants"
    assert contract["measurement_target"] == "bronze.captured_rv_measurements"
    assert contract["bronze_target_status"] == "UNIFIED_MEDALLION_BRONZE_CONFIGURED"
    assert contract["measurements"][0]["field"] == "spot.latest_feature.rv_1m_30"
    assert contract["measurements"][1]["field"] == "option_features.realized_vol"
    assert contract["measurements"][1]["methodology_status"] == (
        "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_AND_WINDOW_UNPINNED"
    )
    assert contract["missing_value_policy"] == (
        "NULL_WITH_EXPLICIT_MISSING_STATUS_ZERO_REMAINS_PRESENT"
    )
    assert contract["decision_eligibility_asserted"] is False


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


def test_captured_rv_remains_unresolved_without_a_native_source_contract() -> None:
    report = build_inventory([], [], ("captured_rv",))

    assert report["declared_families"] == []
    assert report["missing_required_families"] == ["captured_rv"]
    assert report["unresolved_families"] == []
    assert report["source_scope_complete"] is False
    assert report["migration_authorization"] is False
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False

def test_artifact_inventory_reports_locked_file_without_aborting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "capture-journals"
    root.mkdir()
    readable = root / "session.json"
    locked = root / "audit.duckdb"
    readable.write_text("{}", encoding="utf-8")
    locked.write_bytes(b"duckdb")
    original_sha = inventory._sha

    def sha_with_locked_file(path: Path) -> str:
        if path == locked:
            raise PermissionError(13, "Permission denied", str(path))
        return original_sha(path)

    monkeypatch.setattr(
        "scripts.migration.inventory_medallion_sources._sha",
        sha_with_locked_file,
    )
    report = build_inventory(
        [],
        [
            (
                "kite_capture_journal",
                root,
                {
                    "owner": "capture_owner",
                    "writer": "capture_writer",
                    "readers": ["medallion_capture_consumer"],
                    "writer_lock_status": "SESSION_EXCLUSIVE_CREATE",
                },
            )
        ],
        ("kite_capture_journal",),
    )

    entry = report["databases_and_roots"][0]
    assert entry["status"] == "BUSY_OR_UNREADABLE"
    assert entry["file_count"] == 1
    assert entry["unreadable_files"] == [
        {"relative_path": "audit.duckdb", "error": "PermissionError"}
    ]
    assert report["source_scope_complete"] is False
    assert report["unresolved_families"] == ["kite_capture_journal"]
    assert report["writer_cutover_authorized"] is False

def test_inventory_classifies_unified_medallion_without_black76_family(
    tmp_path: Path,
) -> None:
    database = tmp_path / "medallion.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE SCHEMA silver")
        conn.execute("CREATE SCHEMA gold")
        conn.execute(
            "CREATE TABLE silver.option_stream_observations "
            "(event_ts TIMESTAMP, observation_id VARCHAR)"
        )
        conn.execute(
            "CREATE TABLE gold.option_chain_feature_sets "
            "(recorded_at TIMESTAMP, feature_revision_id VARCHAR)"
        )

    report = build_inventory(
        [
            ("option_stream_silver", database, {}),
            ("option_stream_gold", database, {}),
        ],
        [],
        ("option_stream_silver", "option_stream_gold"),
    )

    entries = {item["family"]: item for item in report["databases_and_roots"]}
    for family in ("option_stream_silver", "option_stream_gold"):
        assert entries[family]["storage_layout"] == "SHARED_UNIFIED_MEDALLION_DATABASE"
        assert entries[family]["physical_store_families"] == [
            "option_stream_gold",
            "option_stream_silver",
        ]


def test_inventory_distinguishes_generic_shared_database_from_medallion_store(
    tmp_path: Path,
) -> None:
    database = tmp_path / "shared.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE TABLE first_table (value INTEGER)")
        conn.execute("CREATE TABLE second_table (value INTEGER)")

    report = build_inventory(
        [
            ("first_family", database, {}),
            ("second_family", database, {}),
        ],
        [],
        ("first_family", "second_family"),
    )

    entries = report["databases_and_roots"]
    assert {item["storage_layout"] for item in entries} == {"SHARED_DATABASE"}


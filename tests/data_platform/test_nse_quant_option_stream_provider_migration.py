from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.nse_quant_option_stream_provider_migration import (
    inspect_source,
    migrate_source,
)


def _source_db(
    path: Path, *, include_derived_in_payload: bool = False, empty_payload: bool = False,
    include_legacy_import: bool = False,
) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute("""
            CREATE TABLE option_stream (
                run_id VARCHAR, ts TIMESTAMPTZ, underlying VARCHAR, expiry DATE,
                strike DOUBLE, option_type VARCHAR, tradingsymbol VARCHAR,
                instrument_token BIGINT, lot_size INTEGER, spot DOUBLE,
                ltp DOUBLE, bid DOUBLE, ask DOUBLE, volume BIGINT, oi BIGINT,
                iv DOUBLE, delta DOUBLE, gamma DOUBLE, vega DOUBLE, theta DOUBLE,
                quote_status VARCHAR, payload_json JSON,
                PRIMARY KEY (run_id, ts, instrument_token)
            )
        """)
        payload = {
            "instrument_token": 12345,
            "ltp": 101.5,
            "bid": 101.0,
            "ask": 102.0,
            "volume": 1000,
            "oi": 5000,
            "exchange_ts": "2026-11-18T09:20:00",
            "trade_ts": "2026-11-18T09:19:58",
            "received_at": "2026-11-18T03:50:01.123456Z",
        }
        if include_derived_in_payload:
            payload["delta"] = 0.5
        if empty_payload:
            payload = {}
        conn.execute(
            """
            INSERT INTO option_stream VALUES (
                'run-1', TIMESTAMPTZ '2026-11-18 09:20:01+05:30',
                'NIFTY', DATE '2026-11-26', 24000, 'CE', 'NIFTY26NOV24000CE',
                12345, 65, 24012.5, 101.5, 101.0, 102.0, 1000, 5000,
                0.21, 0.5, 0.001, 12.0, -8.0, 'ready', ?::JSON
            )
            """,
            [json.dumps(payload, separators=(",", ":"))],
        )
        if include_legacy_import:
            conn.execute(
                """
                INSERT INTO option_stream VALUES (
                    'legacy:import', TIMESTAMPTZ '2026-11-18 09:20:01+05:30',
                    'NIFTY', DATE '2026-11-26', 24000, 'CE', 'NIFTY26NOV24000CE',
                    12345, 65, 24012.5, 101.5, 101.0, 102.0, 1000, 5000,
                    0.21, 0.5, 0.001, 12.0, -8.0, 'legacy_import', '{}'::JSON
                )
                """
            )
    finally:
        conn.close()


def _target() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    BronzeEventStore(conn).initialize()
    AuditLedger(conn).initialize()
    return conn


def test_provider_migration_excludes_derived_columns_and_is_replay_safe(tmp_path: Path) -> None:
    source_path = tmp_path / "nse_quant.duckdb"
    _source_db(source_path, include_legacy_import=True)
    target = _target()
    try:
        inventory = inspect_source(
            source_path,
            underlying="NIFTY",
            start_date=date(2026, 11, 18),
            end_date=date(2026, 11, 18),
        )
        assert inventory == {
            "source_rows": 2,
            "excluded_non_provider_rows": 1,
            "provider_candidate_rows": 1,
            "eligible_provider_rows": 1,
            "invalid_rows": 0,
        }

        result = migrate_source(
            target,
            source_path,
            underlying="NIFTY",
            start_date=date(2026, 11, 18),
            end_date=date(2026, 11, 18),
            actor_id="test-migration",
            code_revision="a" * 40,
            batch_size=10,
        )
        assert result["source_rows"] == 2
        assert result["excluded_non_provider_rows"] == 1
        assert result["provider_candidate_rows"] == 1
        assert result["bronze_migrated"] == 1
        assert result["bronze_conflicted"] == 0
        observation_count = target.execute(
            "SELECT count(*) FROM bronze.option_stream_provider_observations"
        ).fetchone()
        assert observation_count is not None
        assert observation_count[0] == 1
        columns = {
            row[0]
            for row in target.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema='bronze'
                  AND table_name='option_stream_provider_observations'
                """
            ).fetchall()
        }
        assert not {"iv", "delta", "gamma", "vega", "theta", "quote_status"}.intersection(columns)
        stored_payload_row = target.execute(
            "SELECT payload FROM bronze.event_variants"
        ).fetchone()
        assert stored_payload_row is not None
        stored_payload = stored_payload_row[0]
        decoded = json.loads(bytes(stored_payload))
        assert decoded["artifact_format"] == "legacy-option-stream-provider-observation@1"
        assert "iv" not in decoded["provider_observation"]
        migration_count = target.execute(
            "SELECT count(*) FROM medallion_audit.nse_quant_option_stream_provider_migrations"
        ).fetchone()
        assert migration_count is not None
        assert migration_count[0] == 1
        contract_version = target.execute(
            """
            SELECT contract_version FROM medallion_audit.dataset_contracts
            WHERE dataset_name='bronze.option_stream_provider_observations'
            """
        ).fetchone()
        assert contract_version is not None
        assert contract_version == ("1",)
        analytical_table_count = target.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema IN ('silver', 'gold')"
        ).fetchone()
        assert analytical_table_count is not None
        assert analytical_table_count[0] == 0

        replay = migrate_source(
            target,
            source_path,
            underlying="NIFTY",
            start_date=date(2026, 11, 18),
            end_date=date(2026, 11, 18),
            actor_id="test-migration",
            code_revision="a" * 40,
            batch_size=10,
        )
        assert replay["already_receipted"] == 1
        replay_observation_count = target.execute(
            "SELECT count(*) FROM bronze.option_stream_provider_observations"
        ).fetchone()
        assert replay_observation_count is not None
        assert replay_observation_count[0] == 1
    finally:
        target.close()


def test_provider_migration_rejects_derived_fields_embedded_in_payload(tmp_path: Path) -> None:
    source_path = tmp_path / "nse_quant_derived_payload.duckdb"
    _source_db(source_path, include_derived_in_payload=True)
    inventory = inspect_source(
        source_path,
        underlying="NIFTY",
        start_date=date(2026, 11, 18),
        end_date=date(2026, 11, 18),
    )
    assert inventory == {
        "source_rows": 1,
        "excluded_non_provider_rows": 0,
        "provider_candidate_rows": 1,
        "eligible_provider_rows": 0,
        "invalid_rows": 1,
    }


def test_provider_migration_retains_rows_with_empty_tick_payload(tmp_path: Path) -> None:
    source_path = tmp_path / "nse_quant_empty_tick.duckdb"
    _source_db(source_path, empty_payload=True)
    inventory = inspect_source(
        source_path,
        underlying="NIFTY",
        start_date=date(2026, 11, 18),
        end_date=date(2026, 11, 18),
    )
    assert inventory == {
        "source_rows": 1,
        "excluded_non_provider_rows": 0,
        "provider_candidate_rows": 1,
        "eligible_provider_rows": 1,
        "invalid_rows": 0,
    }

    target = _target()
    try:
        result = migrate_source(
            target,
            source_path,
            underlying="NIFTY",
            start_date=date(2026, 11, 18),
            end_date=date(2026, 11, 18),
            actor_id="test-migration",
            code_revision="a" * 40,
            batch_size=10,
        )
        assert result["bronze_migrated"] == 1
        row = target.execute(
            """
            SELECT received_at_basis, provider_payload_json, ltp, bid, ask, volume, oi
            FROM bronze.option_stream_provider_observations
            """
        ).fetchone()
        assert row == ("legacy_snapshot_ts_fallback", "{}", 101.5, 101.0, 102.0, 1000, 5000)
    finally:
        target.close()

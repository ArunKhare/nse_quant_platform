"""Owner-scheduled native VRP Gold publication tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb

from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def _owner(tmp_path: Path) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=tmp_path / "journal",
        medallion_db=tmp_path / "medallion.duckdb",
        manifest_root=tmp_path / "manifests",
        actor="vrp-test",
        code_revision="a" * 40,
        warmup_settings=SimpleNamespace(
            enabled=False,
            evaluation_interval_seconds=60,
            max_instruments_per_cycle=5,
            instruments=[SimpleNamespace(symbol="NIFTY", instrument_token=256265)],
        ),
        trading_calendar=cast(Any, object()),
        native_surface_underlyings=("NIFTY",),
        kite_forward_provider=cast(Any, object()),
        vrp_minimum_by_underlying={"NIFTY": 0.0},
    )


def _connection() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.instrument_processing_registry_schema_versions (
            version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO medallion_audit.instrument_processing_registry_schema_versions VALUES (1,?)",
        ["medallion-instrument-processing-registry@1"],
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.instrument_processing_registry (
            symbol VARCHAR, instrument_token BIGINT, source VARCHAR, origin_kind VARCHAR,
            last_seen_session_date DATE, last_seen_candle_ts TIMESTAMPTZ,
            last_seen_recorded_at TIMESTAMPTZ, active BOOLEAN,
            first_seen_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
            PRIMARY KEY(symbol,instrument_token)
        )
        """
    )
    conn.execute(
        "INSERT INTO medallion_audit.instrument_processing_registry VALUES (?,?,?,?,?,?,?,?,?,?)",
        ["NIFTY",256265,"kite_rest_historical","historical_import",
         datetime.now(UTC).date(),datetime.now(UTC),datetime.now(UTC),True,
         datetime.now(UTC),datetime.now(UTC)],
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.native_iv30_surface_schedule (
            underlying VARCHAR PRIMARY KEY, observation_id VARCHAR,
            surface_sha256 VARCHAR, market_as_of TIMESTAMPTZ, recorded_at TIMESTAMPTZ
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.har_rv_gold_schedule (
            symbol VARCHAR, instrument_token BIGINT, last_build_id VARCHAR,
            last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.vrp_gold_schedule (
            underlying VARCHAR PRIMARY KEY, last_attempt_at TIMESTAMPTZ,
            last_status VARCHAR, last_build_id VARCHAR, last_error VARCHAR,
            iv30_observation_id VARCHAR, iv30_surface_sha256 VARCHAR,
            har_rv_build_id VARCHAR, configured_minimum_vrp DOUBLE
        )
        """
    )
    now = datetime.now(UTC)
    conn.execute(
        "INSERT INTO medallion_audit.native_iv30_surface_schedule VALUES (?,?,?,?,?)",
        ["NIFTY", "1" * 64, "2" * 64, now - timedelta(seconds=5), now],
    )
    conn.execute(
        "INSERT INTO medallion_audit.har_rv_gold_schedule VALUES (?,?,?,?)",
        ["NIFTY", 256265, "3" * 64, "PUBLISHED"],
    )
    return conn


def test_vrp_scheduler_uses_exact_pins_with_warmup_disabled_and_skips_unchanged(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    conn = _connection()
    calls: list[dict[str, Any]] = []

    def publish(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "status": "PUBLISHED",
            "build_id": "4" * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module, "publish_vrp_gold", publish)
    try:
        first = owner._run_vrp_gold_cycle(conn, now=datetime.now(UTC))
        assert first[0]["status"] == "PUBLISHED"
        assert calls[0]["iv30_observation_id"] == "1" * 64
        assert calls[0]["iv30_surface_sha256"] == "2" * 64
        assert calls[0]["har_rv_build_id"] == "3" * 64
        assert calls[0]["configured_minimum_vrp"] == 0.0
        second = owner._run_vrp_gold_cycle(conn, now=datetime.now(UTC))
        assert second[0]["status"] == "UNCHANGED_INPUTS"
        assert len(calls) == 1
        assert conn.execute(
            """
            SELECT last_status,last_build_id,configured_minimum_vrp
            FROM medallion_audit.vrp_gold_schedule WHERE underlying='NIFTY'
            """
        ).fetchone() == ("PUBLISHED", "4" * 64, 0.0)
        owner.vrp_minimum_by_underlying["NIFTY"] = 0.1
        changed_policy = owner._run_vrp_gold_cycle(conn, now=datetime.now(UTC))
        assert changed_policy[0]["status"] == "PUBLISHED"
        assert len(calls) == 2
        assert calls[1]["configured_minimum_vrp"] == 0.1
    finally:
        conn.close()


def test_vrp_scheduler_fails_closed_without_calibrated_har_pin(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    conn = _connection()
    conn.execute("DELETE FROM medallion_audit.har_rv_gold_schedule")
    try:
        result = owner._run_vrp_gold_cycle(conn)
        assert result[0]["status"] == "BLOCKED"
        assert result[0]["reason"] == "VRP_EXACT_IV30_OR_CALIBRATED_HAR_RV_PIN_UNAVAILABLE"
        assert result[0]["decision_eligibility_asserted"] is False
        assert conn.execute("SELECT count(*) FROM medallion_audit.vrp_gold_schedule").fetchone() == (0,)
    finally:
        conn.close()

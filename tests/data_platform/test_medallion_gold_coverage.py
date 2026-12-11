"""Continuous six-family Medallion Gold coverage checks."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb

from nse_quant.data_platform import medallion_decision_context
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def _owner(tmp_path: Path) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=tmp_path / "journal",
        medallion_db=tmp_path / "medallion.duckdb",
        manifest_root=tmp_path / "manifests",
        actor="gold-coverage-test",
        code_revision="a" * 40,
        warmup_settings=SimpleNamespace(
            enabled=False,
            instruments=[SimpleNamespace(symbol="NIFTY", instrument_token=256265)],
            policies=[SimpleNamespace(analytics_family="multi_timeframe_trend", timeframe="15m")],
        ),
        trading_calendar=cast(Any, object()),
        decision_context_underlyings=("NIFTY",),
        native_surface_underlyings=("NIFTY",),
        # Coverage tests exercise Gold membership, not live native-surface capture.
        # Supply a sentinel provider to satisfy the owner's enabled-surface contract.
        kite_forward_provider=cast(Any, object()),
    )


def _connection() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    definitions = (
        "CREATE TABLE medallion_audit.spot_features_gold_schedule \
            (symbol VARCHAR,instrument_token BIGINT,last_build_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.multi_timeframe_gold_schedule \
            (symbol VARCHAR,instrument_token BIGINT,timeframe_key VARCHAR,last_build_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.har_rv_gold_schedule \
            (symbol VARCHAR,instrument_token BIGINT,last_build_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.vrp_gold_schedule \
            (underlying VARCHAR,last_build_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.institutional_regime_gold_schedule \
            (underlying VARCHAR,last_build_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.option_chain_gold_schedule \
            (underlying VARCHAR,feature_revision_id VARCHAR,last_status VARCHAR)",
        "CREATE TABLE medallion_audit.gold_coverage_checks \
            (coverage_id VARCHAR PRIMARY KEY,symbol VARCHAR,checked_at TIMESTAMPTZ,status VARCHAR,\
                family_status_json VARCHAR,member_pins_json VARCHAR,\
                decision_eligibility_asserted BOOLEAN CHECK(decision_eligibility_asserted=FALSE))",
        "CREATE TABLE medallion_audit.gold_coverage_schedule \
            (symbol VARCHAR PRIMARY KEY,last_checked_at TIMESTAMPTZ,last_coverage_id VARCHAR,last_status VARCHAR)",
    )
    for statement in definitions:
        conn.execute(statement)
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
         datetime(2026,12,2).date(),datetime(2026,12,2,4,15,tzinfo=UTC),
         datetime(2026,12,2,10,0,tzinfo=UTC),True,
         datetime(2026,12,2,10,0,tzinfo=UTC),datetime(2026,12,2,10,0,tzinfo=UTC)],
    )
    rows = (
        (
            "INSERT INTO medallion_audit.spot_features_gold_schedule VALUES (?,?,?,?)",
            ["NIFTY", 256265, "1" * 64, "PUBLISHED"],
        ),
        (
            "INSERT INTO medallion_audit.multi_timeframe_gold_schedule VALUES (?,?,?,?,?)",
            ["NIFTY", 256265, "15m", "2" * 64, "PUBLISHED"],
        ),
        (
            "INSERT INTO medallion_audit.har_rv_gold_schedule VALUES (?,?,?,?)",
            ["NIFTY", 256265, "3" * 64, "PUBLISHED"],
        ),
        (
            "INSERT INTO medallion_audit.vrp_gold_schedule VALUES (?,?,?)",
            ["NIFTY", "4" * 64, "PUBLISHED"],
        ),
        (
            "INSERT INTO medallion_audit.institutional_regime_gold_schedule VALUES (?,?,?)",
            ["NIFTY", "5" * 64, "PUBLISHED"],
        ),
        (
            "INSERT INTO medallion_audit.option_chain_gold_schedule VALUES (?,?,?)",
            ["NIFTY", "6" * 64, "PUBLISHED"],
        ),
    )
    for statement, values in rows:
        conn.execute(statement, values)
    return conn


def test_gold_coverage_verifies_all_six_exact_members_without_native_surface_and_persists_audit(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    owner.native_surface_underlyings = ()
    conn = _connection()
    seen: list[tuple[str, str]] = []

    def verify(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        seen.append((kwargs["family"], kwargs["build_id"]))
        return {
            "family": kwargs["family"],
            "build_id": kwargs["build_id"],
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(medallion_decision_context, "verify_member", verify)
    checked_at = datetime(2026, 12, 2, 9, 0, tzinfo=UTC)
    try:
        result = owner._run_gold_coverage_cycle(conn, now=checked_at)
        assert result[0]["status"] == "COMPLETE"
        assert len(seen) == 6
        assert conn.execute(
            "SELECT status,decision_eligibility_asserted FROM medallion_audit.gold_coverage_checks"
        ).fetchone() == ("COMPLETE", False)
        assert conn.execute(
            "SELECT last_status FROM medallion_audit.gold_coverage_schedule WHERE symbol='NIFTY'"
        ).fetchone() == ("COMPLETE",)
        deferred = owner._run_gold_coverage_cycle(conn, now=checked_at + timedelta(seconds=30))
        assert deferred[0]["status"] == "CHECK_DEFERRED"
        assert conn.execute("SELECT count(*) FROM medallion_audit.gold_coverage_checks").fetchone() == (1,)
    finally:
        conn.close()


def test_gold_coverage_marks_missing_or_invalid_members_incomplete(tmp_path: Path, monkeypatch: Any) -> None:
    owner = _owner(tmp_path)
    conn = _connection()
    conn.execute("UPDATE medallion_audit.vrp_gold_schedule SET last_status='BLOCKED'")
    conn.execute("UPDATE medallion_audit.option_chain_gold_schedule SET feature_revision_id=NULL")

    def verify(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        if kwargs["family"] == "har_rv":
            raise ValueError("integrity mismatch")
        return {
            "family": kwargs["family"],
            "build_id": kwargs["build_id"],
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(medallion_decision_context, "verify_member", verify)
    try:
        result = owner._run_gold_coverage_cycle(conn, now=datetime(2026, 12, 2, 9, 0, tzinfo=UTC))
        assert result[0]["status"] == "INCOMPLETE"
        assert result[0]["missing_or_invalid_families"] == ["har_rv", "option_chain", "vrp"]
        row = conn.execute("SELECT family_status_json FROM medallion_audit.gold_coverage_checks").fetchone()
        assert row is not None, "Expected a row in gold_coverage_checks"

        family_json = row[0]
        assert '"status":"INVALID"' in family_json
        assert '"status":"MISSING"' in family_json
    finally:
        conn.close()

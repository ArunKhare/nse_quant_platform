"""Tests for the read-only Medallion research preflight."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import duckdb
import pytest

from nse_quant.core.settings import Settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.research.medallion_research_readiness import build_research_preflight_report

START = date(2026, 12, 1)
END = date(2026, 12, 2)
AS_OF = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)


def _settings() -> Settings:
    return Settings(
        strategies={
            "iron_condor_monitor": {
                "enabled": True,
                "strategy_type": "iron_condor",
                "underlyings": ["NIFTY"],
            }
        }
    )


def _connection(*, omit_last_candle: bool = False, second_token: bool = False) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute("""
        CREATE TABLE silver.market_candles_1m (
            source_observation_id VARCHAR, revision_id VARCHAR, job_id VARCHAR,
            symbol VARCHAR, instrument_token BIGINT, source VARCHAR,
            origin_kind VARCHAR, "interval" VARCHAR, candle_ts TIMESTAMPTZ,
            recorded_at TIMESTAMPTZ, publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
    """)
    conn.execute("CREATE TABLE medallion_audit.jobs (job_id VARCHAR,command_name VARCHAR,parent_job_id VARCHAR)")
    conn.execute("CREATE TABLE medallion_audit.job_events (job_id VARCHAR,event_index INTEGER,state VARCHAR)")
    conn.executemany(
        "INSERT INTO medallion_audit.jobs VALUES (?,?,?)",
        [
            ("ingest-1", "medallion.ingest_kite_session@1", None),
            ("normalize-1", "medallion.normalize_historical_candles_1m@1", "ingest-1"),
        ],
    )
    conn.executemany(
        "INSERT INTO medallion_audit.job_events VALUES (?,?,?)",
        [
            ("ingest-1", 1, "PLANNED"),
            ("ingest-1", 2, "RUNNING"),
            ("ingest-1", 3, "SUCCEEDED"),
            ("normalize-1", 1, "PLANNED"),
            ("normalize-1", 2, "RUNNING"),
            ("normalize-1", 3, "SUCCEEDED"),
        ],
    )
    sessions = NSETradingCalendar().sessions_between(START, END)
    rows = []
    index = 0
    tokens = [256265, 999999] if second_token else [256265]
    for token in tokens:
        for session in sessions:
            stamp, closed = session.opens_at.astimezone(UTC), session.closes_at.astimezone(UTC)
            while stamp < closed:
                if (
                    omit_last_candle
                    and token == 256265
                    and session.session_date == END
                    and stamp == closed - timedelta(minutes=1)
                ):
                    stamp += timedelta(minutes=1)
                    continue
                index += 1
                rows.append(
                    (
                        f"observation-{token}-{index}",
                        f"{index:064x}",
                        "normalize-1",
                        "NIFTY",
                        token,
                        "kite_rest_historical",
                        "historical_import",
                        "1m",
                        stamp,
                        AS_OF,
                        False,
                        False,
                    )
                )
                stamp += timedelta(minutes=1)
    conn.executemany("INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    return conn


def _report(conn: duckdb.DuckDBPyConnection, *, instrument_token: int | None = None) -> dict[str, Any]:
    return build_research_preflight_report(
        conn,
        settings=_settings(),
        strategy_id="iron_condor_monitor",
        underlying="NIFTY",
        start_date=START,
        end_date=END,
        instrument_token=instrument_token,
        as_of=AS_OF,
    )


def test_option_chain_source_absence_is_reported_without_inventing_coverage() -> None:
    conn = _connection()
    try:
        report = _report(conn)
        coverage = report["historical_option_chain_coverage"]
        assert coverage["source_available"] is False
        assert coverage["all_observed_snapshots_replay_verified"] is False
        assert coverage["capture_completeness_asserted"] is False
        assert "silver.native_option_chain_snapshots" in coverage["missing_tables"]
        assert "NO_NATIVE_OPTION_CHAIN_OBSERVATIONS" not in coverage["reason"]
    finally:
        conn.close()


def test_native_iv30_source_absence_is_reported_without_claiming_coverage() -> None:
    conn = _connection()
    try:
        before = conn.execute(
            "SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2"
        ).fetchall()
        coverage = _report(conn)["historical_native_iv30_coverage"]
        after = conn.execute(
            "SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2"
        ).fetchall()
        assert before == after
        assert coverage["source_available"] is False
        assert coverage["all_observed_surfaces_replay_verified"] is False
        assert coverage["surface_completeness_asserted"] is False
        assert "silver.s2_surface_variants" in coverage["missing_tables"]
        assert "NO_NATIVE_IV30_SURFACE_OBSERVATIONS" not in coverage["reason"]
    finally:
        conn.close()


def test_native_iv30_bronze_schema_mismatch_fails_closed() -> None:
    conn = _connection()
    try:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE TABLE bronze.event_variants (placeholder INTEGER)")
        conn.execute("CREATE TABLE bronze.ingest_batches (placeholder INTEGER)")
        conn.execute("CREATE TABLE bronze.input_artifacts (placeholder INTEGER)")
        conn.execute("CREATE TABLE silver.s2_surface_variants (scope VARCHAR)")
        conn.execute("CREATE TABLE medallion_audit.capture_session_receipts (placeholder INTEGER)")
        coverage = _report(conn)["historical_native_iv30_coverage"]
        assert coverage["source_available"] is True
        assert coverage["schema_compatible"] is False
        assert coverage["all_observed_surfaces_replay_verified"] is False
        assert coverage["reason"] == "NATIVE_IV30_BRONZE_OR_AUDIT_SCHEMA_MISMATCH"
    finally:
        conn.close()


def test_complete_session_grid_is_measured_but_never_grants_readiness() -> None:
    conn = _connection()
    try:
        before = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        report = _report(conn)
        after = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        coverage = report["historical_canonical_1m_coverage"]
        assert before == after
        assert coverage["complete_for_requested_window"] is True
        assert coverage["complete_session_count"] == 2
        assert report["strategy_profile"]["profile_found"] is True
        assert report["strategy_profile"]["immutable_strategy_approval_verified"] is False
        assert report["experiment_definition"]["immutable_definition_verified"] is False
        assert report["research_execution_permitted"] is False
        assert report["backtest_execution_attempted"] is False
        assert report["decision_eligibility_asserted"] is False
        assert report["execution_authorized"] is False
    finally:
        conn.close()


def test_missing_minute_is_reported_against_governed_session_grid() -> None:
    conn = _connection(omit_last_candle=True)
    try:
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["incomplete_session_count"] == 1
        assert coverage["sessions"][1]["missing_candles"] == 1
        assert "ONE_OR_MORE_GOVERNED_SESSIONS" in coverage["reason"]
    finally:
        conn.close()


def test_ambiguous_instrument_tokens_fail_closed() -> None:
    conn = _connection(second_token=True)
    try:
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["reason"] == "INSTRUMENT_TOKEN_AMBIGUOUS_SUPPLY_EXPLICIT_TOKEN"
        assert coverage["instrument_tokens"] == [256265, 999999]
    finally:
        conn.close()


def test_explicit_instrument_token_without_matching_source_rows_is_reported() -> None:
    conn = _connection()
    try:
        coverage = _report(conn, instrument_token=123456)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["reason"] == "EXPLICIT_INSTRUMENT_TOKEN_HAS_NO_SOURCE_OBSERVATIONS"
    finally:
        conn.close()


def test_failed_normalization_lineage_is_not_counted_as_verified_history() -> None:
    conn = _connection()
    try:
        conn.execute(
            "UPDATE medallion_audit.job_events \
                     SET state='FAILED' WHERE job_id='normalize-1' AND event_index=3"
        )
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["verified_candle_count"] == 0
        assert "NO_SUCCESSFUL_AUDITED_NORMALIZATION_OBSERVATIONS" in coverage["reason"]
    finally:
        conn.close()


def test_invalid_scope_and_naive_as_of_are_rejected() -> None:
    conn = _connection()
    try:
        with pytest.raises(ValueError, match="underlying_must_be_canonical"):
            build_research_preflight_report(
                conn,
                settings=_settings(),
                strategy_id="iron_condor_monitor",
                underlying="Nifty",
                start_date=START,
                end_date=END,
                as_of=AS_OF,
            )
        with pytest.raises(ValueError, match="as_of_must_be_timezone_aware"):
            build_research_preflight_report(
                conn,
                settings=_settings(),
                strategy_id="iron_condor_monitor",
                underlying="NIFTY",
                start_date=START,
                end_date=END,
                as_of=datetime(2026, 12, 3),
            )
    finally:
        conn.close()


def test_institutional_regime_source_absence_is_reported_without_schema_mutation() -> None:
    conn = _connection()
    try:
        before = conn.execute(
            "SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2"
        ).fetchall()
        coverage = _report(conn)["historical_institutional_regime_coverage"]
        after = conn.execute(
            "SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2"
        ).fetchall()
        assert before == after
        assert coverage["source_available"] is False
        assert coverage["all_observed_builds_replay_verified"] is False
        assert coverage["source_completeness_asserted"] is False
        assert "gold.institutional_regime_builds" in coverage["missing_tables"]
        assert "NO_INSTITUTIONAL_REGIME_GOLD_BUILDS" not in coverage["reason"]
    finally:
        conn.close()

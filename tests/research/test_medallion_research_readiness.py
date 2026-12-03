"""Tests for the read-only Medallion research preflight."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import duckdb
import pytest

from nse_quant.core.settings import Settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import (
    medallion_india_vix_history,
    medallion_regime_assembler,
    medallion_regime_gold,
)
from nse_quant.research.institutional_regime_v5 import DailyValue, PriceDiagnostics
from nse_quant.research.medallion_research_readiness import (
    _institutional_regime_source_replay,
    build_research_preflight_report,
)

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


def test_institutional_regime_build_replay_compares_all_four_source_pins(monkeypatch: pytest.MonkeyPatch) -> None:
    cutoff = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
    surface_time = cutoff - timedelta(seconds=30)
    file_sha = "b" * 64
    daily_sha = "c" * 64
    rr25_rows = [
        {
            "session": (date(2026, 9, 1) + timedelta(days=index)).isoformat(),
            "surface_time": surface_time.isoformat(),
            "observation_id": f"surface-{index}",
            "sha256": f"{index + 1:064x}",
            "rr25": -0.04 + index * 0.0001,
        }
        for index in range(40)
    ]
    vix_rows = [
        {
            "trade_date": date(2026, 7, 1) + timedelta(days=index),
            "close": 0.12 + index * 0.0001,
            "source_file_sha256": file_sha,
        }
        for index in range(121)
    ]
    previous = PriceDiagnostics(date(2026, 11, 30), 18, 0.2, 65, 80, 45, 0.6, 1, 0.5, 2)
    latest = PriceDiagnostics(date(2026, 12, 2), 20, 0.25, 62, 82, 48, 0.65, 1.2, 0.6, 2.2)
    surface = {
        "sha256": "a" * 64,
        "surface_time": surface_time,
        "result": {
            "iv30": {"iv": 0.20},
            "iv90": {"iv": 0.23},
            "rr25": -0.035,
        },
    }
    rr25_history = tuple(
        DailyValue(
            date.fromisoformat(cast(str, row["session"])),
            cast(float, row["rr25"]),
            "surface_rr25",
        )
        for row in rr25_rows
    )
    expected_inputs = medallion_regime_gold._plain(
        {
            "as_of": cutoff,
            "surface_time": surface_time,
            "iv30": 0.20,
            "iv90": 0.23,
            "iv30_source": "internal_cm",
            "eod_iv_close": DailyValue(
                cast(date, vix_rows[-1]["trade_date"]),
                cast(float, vix_rows[-1]["close"]),
                "india_vix_eod",
            ),
            "eod_iv_history": tuple(
                DailyValue(
                    cast(date, row["trade_date"]),
                    cast(float, row["close"]),
                    "india_vix_eod",
                )
                for row in vix_rows[:-1]
            ),
            "rr25": -0.035,
            "rr25_source": "surface_rr25",
            "rr25_history": rr25_history,
            "previous_close": previous,
            "latest_close": latest,
        }
    )
    expected_pins = {
        "native_surface_recording": surface["sha256"],
        "india_vix_history_file": file_sha,
        "daily_candle_manifest": daily_sha,
        "rr25_history_manifest": medallion_regime_assembler._sha(rr25_rows),
    }
    monkeypatch.setattr(
        medallion_regime_gold,
        "read",
        lambda _conn, **_kwargs: {
            "payload": {"source_pins": expected_pins, "classifier_inputs": expected_inputs}
        },
    )
    monkeypatch.setattr(
        medallion_regime_gold, "replay", lambda _conn, **_kwargs: {"status": "REPLAYED"}
    )
    monkeypatch.setattr(
        medallion_regime_assembler, "_surface_records",
        lambda _conn, **_kwargs: (surface, rr25_rows),
    )
    monkeypatch.setattr(
        medallion_regime_assembler, "_daily_bars",
        lambda _conn, **_kwargs: ([object()] * 268, daily_sha),
    )
    monkeypatch.setattr(
        medallion_regime_assembler, "_price_diagnostics",
        lambda _bars: (previous, latest),
    )
    monkeypatch.setattr(
        medallion_india_vix_history, "read_eod_history",
        lambda _conn, **_kwargs: tuple(vix_rows),
    )
    verified_vix: list[str] = []
    monkeypatch.setattr(
        "nse_quant.research.medallion_research_readiness._verify_india_vix_file_source",
        lambda _conn, *, rows, file_sha256: verified_vix.append(file_sha256),
    )

    result = _institutional_regime_source_replay(
        object(),
        underlying="NIFTY",
        build_id="d" * 64,
        calendar=NSETradingCalendar(),
        vix_verified_cache=set(),
    )

    assert result["gold_replay_verified"] is True
    assert result["source_pins_verified"] is True
    assert result["rr25_history_session_count"] == 40
    assert result["india_vix_history_session_count"] == 121
    assert result["daily_bar_session_count"] == 268
    assert verified_vix == [file_sha]

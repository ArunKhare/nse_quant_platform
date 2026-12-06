"""Read-only empirical review tests for the four MTF candidate policies."""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime, timedelta

import duckdb

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_mtf_policy_review import build_mtf_policy_review


def _review_store(*, omit_session_minute: tuple[date, int] | None = None):
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.instrument_processing_registry (
            symbol VARCHAR,
            instrument_token BIGINT,
            last_seen_session_date DATE,
            last_seen_candle_ts TIMESTAMPTZ,
            last_seen_recorded_at TIMESTAMPTZ,
            active BOOLEAN
        )
        """
    )
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        """
        CREATE TABLE silver.market_candles_1m (
            source_observation_id VARCHAR,
            revision_id VARCHAR,
            payload_hash VARCHAR,
            source VARCHAR,
            origin_kind VARCHAR,
            symbol VARCHAR,
            instrument_token BIGINT,
            "interval" VARCHAR,
            candle_ts TIMESTAMPTZ,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            recorded_at TIMESTAMPTZ,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    calendar = NSETradingCalendar()
    candidate_dates = calendar.sessions_between(date(2026, 10, 20), date(2026, 12, 4))
    sessions = candidate_dates[-16:]
    assert len(sessions) == 16
    last_session = sessions[-1]
    as_of = last_session.closes_at + timedelta(seconds=1)
    rows = []
    for session_index, session in enumerate(sessions):
        for minute_index in range(375):
            if omit_session_minute == (session.session_date, minute_index):
                continue
            candle_ts = session.opens_at.astimezone(UTC) + timedelta(minutes=minute_index)
            identity = f"RELIANCE:{candle_ts.isoformat()}"
            source_id = hashlib.sha256(identity.encode()).hexdigest()
            payload_hash = hashlib.sha256((identity + ":payload").encode()).hexdigest()
            revision_id = hashlib.sha256((source_id + payload_hash).encode()).hexdigest()
            price = 100.0 + (session_index * 375 + minute_index) / 100
            rows.append(
                (
                    source_id,
                    revision_id,
                    payload_hash,
                    "kite_rest_historical",
                    "historical_import",
                    "RELIANCE",
                    738561,
                    "1m",
                    candle_ts,
                    price,
                    price + 0.5,
                    price - 0.5,
                    price + 0.1,
                    1000,
                    candle_ts + timedelta(minutes=1),
                    False,
                    False,
                )
            )
    conn.executemany(
        "INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        rows,
    )
    conn.execute(
        """
        INSERT INTO medallion_audit.instrument_processing_registry
        VALUES (?,?,?,?,?,TRUE)
        """,
        [
            "RELIANCE",
            738561,
            last_session.session_date,
            last_session.closes_at.astimezone(UTC) - timedelta(minutes=1),
            as_of,
        ],
    )
    return conn, calendar, as_of


def _table_snapshot(conn) -> list[tuple[str, str]]:
    return conn.execute(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_catalog=current_database()
        ORDER BY table_schema, table_name
        """
    ).fetchall()


def test_mtf_policy_review_reports_all_four_timeframes_without_mutation() -> None:
    conn, calendar, as_of = _review_store()
    try:
        before_tables = _table_snapshot(conn)
        before_rows = conn.execute("SELECT count(*) FROM silver.market_candles_1m").fetchone()
        settings = get_settings()
        # Warmup is accepted and configured; this review must remain read-only
        # and must not activate or mutate its runtime schedule.
        assert settings.medallion.warmup.enabled is True

        report = build_mtf_policy_review(
            conn,
            settings=settings,
            calendar=calendar,
            as_of=as_of,
        )

        assert report["review_status"] == "COMPLETED"
        assert report["review_reason"] is None
        assert report["timeframes"] == ["1m", "15m", "60m", "4h"]
        assert report["active_instrument_count"] == 1
        assert report["policy_activation_enabled"] is False
        assert report["policy_activation_changed"] is False
        assert report["checkpoint_writes"] == 0
        assert report["gold_initialization_or_publication"] is False
        assert report["runtime_schedule_changes"] is False
        assert report["decision_eligibility_asserted"] is False
        assert len(report["report_sha256"]) == 64

        instrument = report["instruments"][0]
        assert instrument["symbol"] == "RELIANCE"
        assert set(instrument["timeframes"]) == {"1m", "15m", "60m", "4h"}
        for timeframe in ("1m", "15m", "60m", "4h"):
            result = instrument["timeframes"][timeframe]
            assert result["status"] == "READY"
            assert result["completed_buckets"] >= result["required_buckets"]
            assert result["source_pin_count"] > 0
            assert result["policy_sha256"] == report["policies"][timeframe]["policy_sha256"]
            assert result["decision_eligibility_asserted"] is False
        four_hour = instrument["timeframes"]["4h"]
        assert four_hour["sessions_evaluated"] == 16
        assert four_hour["complete_sessions"] == 16
        assert four_hour["incomplete_sessions"] == 0
        assert four_hour["missing_minutes"] == 0
        assert four_hour["source_pin_count"] == 16

        assert _table_snapshot(conn) == before_tables
        assert conn.execute("SELECT count(*) FROM silver.market_candles_1m").fetchone() == before_rows
        assert not conn.execute(
            "SELECT 1 FROM information_schema.schemata WHERE schema_name='analytics_warmup'"
        ).fetchone()
    finally:
        conn.close()


def test_mtf_policy_review_surfaces_incomplete_session_as_source_quality_failure() -> None:
    calendar = NSETradingCalendar()
    sessions = calendar.sessions_between(date(2026, 10, 20), date(2026, 12, 4))
    conn, calendar, as_of = _review_store(omit_session_minute=(sessions[-2].session_date, 300))
    try:
        report = build_mtf_policy_review(
            conn,
            settings=get_settings(),
            calendar=calendar,
            as_of=as_of,
        )
        result = report["instruments"][0]["timeframes"]["4h"]
        assert result["status"] == "SOURCE_QUALITY_FAILED"
        assert result["incomplete_sessions"] == 1
        assert result["missing_minutes"] == 1
        assert result["source_pin_count"] == 16
        assert result["decision_eligibility_asserted"] is False
    finally:
        conn.close()


def test_mtf_policy_review_blocks_empty_active_instrument_scope() -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.instrument_processing_registry (
            symbol VARCHAR,
            instrument_token BIGINT,
            last_seen_session_date DATE,
            last_seen_candle_ts TIMESTAMPTZ,
            last_seen_recorded_at TIMESTAMPTZ,
            active BOOLEAN
        )
        """
    )
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        """
        CREATE TABLE silver.market_candles_1m (
            source_observation_id VARCHAR,
            revision_id VARCHAR,
            payload_hash VARCHAR,
            source VARCHAR,
            origin_kind VARCHAR,
            symbol VARCHAR,
            instrument_token BIGINT,
            "interval" VARCHAR,
            candle_ts TIMESTAMPTZ,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            recorded_at TIMESTAMPTZ,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    try:
        report = build_mtf_policy_review(
            conn,
            settings=get_settings(),
            calendar=NSETradingCalendar(),
            as_of=datetime(2026, 12, 4, 10, 0, tzinfo=IST),
        )
        assert report["review_status"] == "BLOCKED"
        assert report["review_reason"] == "NO_ACTIVE_INSTRUMENTS"
        assert report["active_instrument_count"] == 0
        assert report["decision_eligibility_asserted"] is False
    finally:
        conn.close()

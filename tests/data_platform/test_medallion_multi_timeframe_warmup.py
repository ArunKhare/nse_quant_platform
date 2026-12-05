from __future__ import annotations

import hashlib
from datetime import date, datetime, timedelta

import duckdb
import pytest

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import medallion_multi_timeframe_warmup as adapter
from nse_quant.data_platform.analytics_warmup import AnalyticsWarmupPolicy, WarmupState


def _policy() -> AnalyticsWarmupPolicy:
    return AnalyticsWarmupPolicy(
        policy_id="multi-timeframe-test",
        policy_version="1",
        analytics_family="multi_timeframe_trend",
        minimum_observations=2,
        minimum_window_seconds=0,
        maximum_age_seconds=120,
        maximum_gap_seconds=3_600,
    )


def _seed(
    conn: duckdb.DuckDBPyConnection,
    *,
    omit_minute: int | None = None,
    session_dates: tuple[date, ...] = (date(2026, 11, 30),),
) -> datetime:
    calendar = NSETradingCalendar()
    sessions = calendar.sessions_between(min(session_dates), max(session_dates))
    assert len(sessions) == len(session_dates)
    conn.execute('CREATE SCHEMA "silver"')
    conn.execute(
        'CREATE TABLE "silver"."market_candles_1m" ('
        "source_observation_id VARCHAR, revision_id VARCHAR, payload_hash VARCHAR, "
        "source VARCHAR, origin_kind VARCHAR, symbol VARCHAR, instrument_token BIGINT, "
        '"interval" VARCHAR, candle_ts TIMESTAMPTZ, open DOUBLE, high DOUBLE, low DOUBLE, '
        "close DOUBLE, volume BIGINT, recorded_at TIMESTAMPTZ, "
        "publication_asserted BOOLEAN, decision_eligibility_asserted BOOLEAN)"
    )
    rows = []
    for session_index, session in enumerate(sessions):
        for minute_index in range(375):
            if session_index == 0 and minute_index == omit_minute:
                continue
            index = session_index * 375 + minute_index
            candle_ts = session.opens_at + timedelta(minutes=minute_index)
            identity = f"RELIANCE:{candle_ts.isoformat()}"
            source_id = hashlib.sha256(identity.encode()).hexdigest()
            payload_hash = hashlib.sha256((identity + ":payload").encode()).hexdigest()
            revision_id = hashlib.sha256((source_id + payload_hash).encode()).hexdigest()
            price = 100.0 + index / 100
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
        'INSERT INTO "silver"."market_candles_1m" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        rows,
    )
    return sessions[-1].closes_at + timedelta(seconds=1)


def test_medallion_multi_timeframe_warmup_uses_exact_as_of_silver(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "TIMEFRAME_REQUIREMENTS", {"1m": 2, "15m": 2})
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(conn)
        result = adapter.evaluate_medallion_multi_timeframe_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policies={"1m": _policy(), "15m": _policy()},
        )
        assert result.all_ready
        assert result.decision_eligible is False
        assert set(result.timeframes) == {"1m", "15m"}
        for _timeframe, item in result.timeframes.items():
            assert item.warmup.state is WarmupState.READY
            assert item.completed_buckets == 2
            assert item.source_pins
            assert item.warmup.decision_eligible is False
            assert item.quality_summary["incomplete_sessions"] == 0
    finally:
        conn.close()


def test_medallion_multi_timeframe_warmup_fails_closed_on_session_gap(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "TIMEFRAME_REQUIREMENTS", {"1m": 2, "15m": 2})
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(conn, omit_minute=100)
        result = adapter.evaluate_medallion_multi_timeframe_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policies={"1m": _policy(), "15m": _policy()},
        )
        assert not result.all_ready
        for item in result.timeframes.values():
            assert item.warmup.state is WarmupState.DEGRADED
            assert item.warmup.reasons == ("SOURCE_QUALITY_GATE_FAILED",)
            assert item.warmup.decision_eligible is False
    finally:
        conn.close()


def test_medallion_multi_timeframe_warmup_rejects_unrequested_timeframe() -> None:
    conn = duckdb.connect(":memory:")
    try:
        as_of = datetime(2026, 11, 30, 15, 30, 1, tzinfo=IST)
        with pytest.raises(ValueError, match="UNSUPPORTED_TIMEFRAMES"):
            adapter.evaluate_medallion_multi_timeframe_warmup(
                conn,
                symbol="RELIANCE",
                instrument_token=738561,
                as_of=as_of,
                evaluated_at=as_of + timedelta(seconds=1),
                calendar=NSETradingCalendar(),
                policies={"1mo": _policy()},
            )
    finally:
        conn.close()


def test_multitimeframe_gap_policy_ignores_exchange_overnight_closure(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "TIMEFRAME_REQUIREMENTS", {"60m": 12})
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(
            conn,
            session_dates=(date(2026, 11, 27), date(2026, 11, 30)),
        )
        policy = AnalyticsWarmupPolicy(
            policy_id="multi-timeframe-60m-test",
            policy_version="1",
            analytics_family="multi_timeframe_trend",
            minimum_observations=12,
            minimum_window_seconds=0,
            maximum_age_seconds=3_600,
            maximum_gap_seconds=3_600,
        )
        result = adapter.evaluate_medallion_multi_timeframe_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policies={"60m": policy},
        )
        item = result.timeframes["60m"]
        assert item.warmup.state is WarmupState.READY
        assert item.completed_buckets == 12
        assert len(item.source_pins) == 2
        assert item.warmup.checkpoint.source_pins == item.source_pins
        assert item.warmup.decision_eligible is False
    finally:
        conn.close()


def test_medallion_multi_timeframe_warmup_resamples_four_hour_session_bars(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "TIMEFRAME_REQUIREMENTS", {"4h": 2})
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(
            conn,
            session_dates=(date(2026, 11, 27), date(2026, 11, 30)),
        )
        result = adapter.evaluate_medallion_multi_timeframe_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policies={
                "4h": AnalyticsWarmupPolicy(
                    policy_id="multi-timeframe-4h-test",
                    policy_version="1",
                    analytics_family="multi_timeframe_trend",
                    minimum_observations=2,
                    minimum_window_seconds=0,
                    maximum_age_seconds=10_000,
                    maximum_gap_seconds=0,
                )
            },
        )
        item = result.timeframes["4h"]
        assert result.all_ready
        assert item.required_buckets == 2
        assert item.completed_buckets == 2
        assert item.warmup.state is WarmupState.READY
        assert item.source_pins
        assert item.warmup.decision_eligible is False
    finally:
        conn.close()

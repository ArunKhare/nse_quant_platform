from __future__ import annotations

from datetime import date, datetime, time, timedelta

import duckdb

import nse_quant.data_platform.medallion_har_rv_warmup as adapter
from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.analytics_warmup import AnalyticsWarmupPolicy, WarmupState
from nse_quant.data_platform.analytics_warmup_store import initialize_analytics_warmup_store
from nse_quant.data_platform.audit import AuditLedger


def _seed_sessions(conn: duckdb.DuckDBPyConnection, *, omit_last_minute: bool = False) -> datetime:
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        """
        CREATE TABLE silver.market_candles_1m (
            source_observation_id VARCHAR,
            revision_id VARCHAR,
            payload_hash VARCHAR,
            candle_ts TIMESTAMPTZ,
            open DOUBLE,
            close DOUBLE,
            symbol VARCHAR,
            instrument_token BIGINT,
            "interval" VARCHAR,
            source VARCHAR,
            origin_kind VARCHAR,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN,
            recorded_at TIMESTAMPTZ
        )
        """
    )
    days = (date(2026, 11, 26), date(2026, 11, 27), date(2026, 11, 30))
    records = []
    for day_index, day in enumerate(days):
        start = datetime.combine(day, time(9, 15), tzinfo=IST)
        for minute in range(375):
            if omit_last_minute and day == days[-1] and minute == 374:
                continue
            at = start + timedelta(minutes=minute)
            price = 100.0 + day_index + minute * 0.001
            identity = f"{day.isoformat()}-{minute:03d}"
            records.append(
                (
                    identity,
                    "a" * 64,
                    "b" * 64,
                    at,
                    price,
                    price + 0.001,
                    "RELIANCE",
                    738561,
                    "1m",
                    "kite_rest_historical",
                    "historical_import",
                    False,
                    False,
                    datetime(2026, 11, 30, 10, 0, tzinfo=IST),
                )
            )
    conn.executemany(
        "INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        records,
    )
    return datetime(2026, 11, 30, 15, 30, 1, tzinfo=IST)


def _policy() -> AnalyticsWarmupPolicy:
    return AnalyticsWarmupPolicy(
        policy_id="har-rv-test",
        policy_version="1",
        analytics_family="realized_volatility",
        minimum_observations=2,
        minimum_window_seconds=0,
        maximum_age_seconds=60,
        maximum_gap_seconds=300_000,
    )


def test_medallion_har_warmup_uses_complete_as_of_silver_sessions(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "SESSION_COUNT", 3)
    monkeypatch.setattr(adapter, "MINIMUM_DAILY_OBSERVATIONS", 2)
    monkeypatch.setattr(
        adapter,
        "forecast_har_rv_30d",
        lambda _values: (0.2, {"diagnostic_only": True, "gate_eligible": False}),
    )
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed_sessions(conn)
        AuditLedger(conn).initialize()
        initialize_analytics_warmup_store(conn)
        result = adapter.evaluate_medallion_har_rv_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policy=_policy(),
            actor_id="test-actor",
            code_revision="test-revision",
        )
        assert result.warmup.state is WarmupState.READY
        assert len(result.observations) == 2
        assert result.expected_sessions == 3
        assert result.complete_sessions == 3
        assert len(result.source_pins) == 3
        assert result.forecast_volatility == 0.2
        assert result.warmup.decision_eligible is False
        assert result.forecast_details["gate_eligible"] is False
        assert result.checkpoint_persistence is not None
        assert result.checkpoint_persistence["status"] == "recorded_analytics_warmup_checkpoint"
        assert result.checkpoint_persistence["decision_eligible"] is False
    finally:
        conn.close()


def test_medallion_har_warmup_fails_closed_on_incomplete_session(monkeypatch) -> None:
    monkeypatch.setattr(adapter, "SESSION_COUNT", 3)
    monkeypatch.setattr(adapter, "MINIMUM_DAILY_OBSERVATIONS", 2)
    monkeypatch.setattr(
        adapter,
        "forecast_har_rv_30d",
        lambda _values: (0.2, {"diagnostic_only": True, "gate_eligible": False}),
    )
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed_sessions(conn, omit_last_minute=True)
        result = adapter.evaluate_medallion_har_rv_warmup(
            conn,
            symbol="RELIANCE",
            instrument_token=738561,
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            calendar=NSETradingCalendar(),
            policy=_policy(),
        )
        assert result.warmup.state is WarmupState.DEGRADED
        assert result.warmup.reasons == ("SOURCE_QUALITY_GATE_FAILED",)
        assert result.forecast_volatility is None
        assert result.warmup.decision_eligible is False
    finally:
        conn.close()

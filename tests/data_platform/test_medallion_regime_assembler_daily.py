from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_market_daily_candles import VERSION as DAILY_CANDLE_SILVER_VERSION
from nse_quant.data_platform.medallion_regime_assembler import (
    DAILY_BAR_COUNT,
    RegimeSourceUnavailable,
    _daily_bars,
)


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _seed_daily_source(conn, *, as_of: datetime, omit_latest: bool = False):
    calendar = NSETradingCalendar()
    local_day = as_of.astimezone(IST).date()
    today_session = calendar.session_for_date(local_day)
    end_day = (
        local_day
        if today_session is not None and today_session.closes_at.astimezone(UTC) < as_of
        else local_day - timedelta(days=1)
    )
    sessions = calendar.sessions_between(local_day - timedelta(days=900), end_day)
    chosen = sessions[-DAILY_BAR_COUNT:]
    conn.execute('CREATE SCHEMA silver')
    conn.execute(
        """
        CREATE TABLE silver.market_candles_1d (
            source_observation_id VARCHAR,
            revision_id VARCHAR,
            payload_hash VARCHAR,
            envelope_hash VARCHAR,
            symbol VARCHAR,
            instrument_token BIGINT,
            "interval" VARCHAR,
            source VARCHAR,
            origin_kind VARCHAR,
            candle_ts TIMESTAMPTZ,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume BIGINT,
            recorded_at TIMESTAMPTZ,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN,
            source_payload BLOB
        )
        """
    )
    rows = []
    for index, session in enumerate(chosen):
        if omit_latest and index == len(chosen) - 1:
            continue
        candle_ts = datetime.combine(
            session.session_date, datetime.min.time(), tzinfo=IST
        ).astimezone(UTC)
        recorded_at = datetime.combine(session.session_date, datetime.strptime("16:00", "%H:%M").time(), tzinfo=IST)
        opened = 100.0 + index
        high = opened + 3.0
        low = opened - 2.0
        close = opened + 1.0
        volume = 1000 + index
        payload = json.dumps(
            {
                "date": candle_ts.isoformat(),
                "symbol": "NIFTY",
                "instrument_token": 256265,
                "interval": "day",
                "open": opened,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "oi": 0,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        payload_hash = _sha(payload)
        source_id = _sha(
            json.dumps(
                ["kite_rest_historical", "NSE", "NIFTY", 256265, "day", candle_ts.isoformat()],
                separators=(",", ":"),
            ).encode()
        )
        revision_id = _sha(
            json.dumps(
                [DAILY_CANDLE_SILVER_VERSION, source_id, payload_hash],
                separators=(",", ":"),
            ).encode()
        )
        rows.append(
            (
                source_id,
                revision_id,
                payload_hash,
                _sha(f"envelope-{index}".encode()),
                "NIFTY",
                256265,
                "day",
                "kite_rest_historical",
                "historical_import",
                candle_ts,
                opened,
                high,
                low,
                close,
                volume,
                recorded_at,
                False,
                False,
                payload,
            )
        )
    conn.executemany("INSERT INTO silver.market_candles_1d VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    return calendar, chosen


def test_daily_regime_history_uses_kite_daily_candles_without_1m_source():
    conn = duckdb.connect(":memory:")
    as_of = datetime(2026, 12, 8, 18, 0, tzinfo=IST).astimezone(UTC)
    calendar, sessions = _seed_daily_source(conn, as_of=as_of)

    bars, manifest = _daily_bars(
        conn,
        underlying="NIFTY",
        as_of=as_of,
        calendar=calendar,
    )

    assert len(bars) == DAILY_BAR_COUNT
    assert bars[0].trade_date == sessions[-DAILY_BAR_COUNT].session_date
    assert bars[-1].trade_date == sessions[-1].session_date
    assert len(manifest) == 64
    conn.close()


def test_daily_regime_history_fails_closed_on_missing_kite_daily_session():
    conn = duckdb.connect(":memory:")
    as_of = datetime(2026, 12, 8, 18, 0, tzinfo=IST).astimezone(UTC)
    calendar, _sessions = _seed_daily_source(conn, as_of=as_of, omit_latest=True)

    with pytest.raises(RegimeSourceUnavailable, match="daily_candle_session_gap_in_history"):
        _daily_bars(
            conn,
            underlying="NIFTY",
            as_of=as_of,
            calendar=calendar,
        )
    conn.close()

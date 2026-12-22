"""Look-ahead-safe market-structure evidence from completed candles."""

from __future__ import annotations

import logging
import time as time_mod
from contextlib import nullcontext
from datetime import UTC, datetime, time, timedelta
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.market_data.candle_resampler import ResampledCandle
from nse_quant.market_data.session_candle_resampler import (
    latest_completed_session_candles,
    trading_calendar_for_store,
)
from nse_quant.research.evidence_plugins.base import (
    DecisionContext,
    EvidencePlugin,
)

logger = logging.getLogger(__name__)
_INTERVAL_MINUTES: dict[str, int] = {
    "1m": 1,
    "15m": 15,
    "60m": 60,
    "day": 1440,
}


def _to_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class MarketStructurePlugin(EvidencePlugin):
    name = "market_structure"

    def __init__(
        self,
        *,
        store: Any,
        settings: Any,
    ) -> None:
        self._store = store
        self._calendar = trading_calendar_for_store(store)
        self._settings = settings

    def build(self, context: DecisionContext) -> dict[str, Any]:
        started = time_mod.perf_counter()
        as_of = context.ts
        if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("Market structure requires timezone-aware timestamps")

        token = context.spot_instrument_token
        timeframes = tuple(self._settings.timeframes)
        intraday_timeframes = [timeframe for timeframe in timeframes if timeframe != "day"]
        include_daily = "day" in timeframes
        daily_cutoff = as_of.astimezone(IST).date()
        history_limit = self._settings.history_limit

        rows: list[tuple[Any, ...]] = []
        daily_rows: list[tuple[Any, ...]] = []
        if intraday_timeframes or include_daily:
            store_lock = getattr(self._store, "lock", None)
            with nullcontext() if store_lock is None else store_lock:
                conn = self._store.conn
                if intraday_timeframes:
                    rows = conn.execute(
                        """
                        SELECT ts, open, high, low, close, volume
                        FROM spot_candles
                        WHERE instrument_token = ?
                          AND interval = '1m'
                          AND ts + INTERVAL '1 minute' <= ?
                        ORDER BY ts DESC
                        LIMIT ?
                        """,
                        [token, as_of, history_limit],
                    ).fetchall()
                if include_daily:
                    daily_rows = conn.execute(
                        """
                        SELECT
                            CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE),
                            open,
                            high,
                            low,
                            close,
                            volume
                        FROM spot_candles
                        WHERE instrument_token = ?
                          AND interval = 'day'
                          AND CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE) < ?
                        ORDER BY ts DESC
                        LIMIT ?
                        """,
                        [token, daily_cutoff, history_limit],
                    ).fetchall()

        candles = [
            {
                "date": row[0],
                "open": row[1],
                "high": row[2],
                "low": row[3],
                "close": row[4],
                "volume": row[5],
            }
            for row in rows
        ]
        candles.reverse()

        daily_candles = [
            ResampledCandle(
                bucket_start=datetime.combine(row[0], time.min, tzinfo=IST),
                open=float(row[1]),
                high=float(row[2]),
                low=float(row[3]),
                close=float(row[4]),
                volume=float(row[5] or 0.0),
                candle_count=1,
            )
            for row in reversed(daily_rows)
        ]

        if not candles and not daily_candles:
            reason: str | None = "no_1m_history" if intraday_timeframes else "no_completed_daily_history"
            logger.debug(
                "Market structure unavailable symbol=%s reason=%s elapsed_ms=%.2f",
                context.symbol,
                reason,
                (time_mod.perf_counter() - started) * 1000.0,
            )
            return {
                "available": True,
                "complete": False,
                "as_of": as_of.isoformat(),
                "bars_used": 0,
                "timeframes": {},
                "reason": reason,
            }

        swing_lookback = self._settings.swing_lookback
        if swing_lookback < 1:
            raise ValueError("swing_lookback must be >= 1")
        required_bars = (swing_lookback * 2) + 1
        bar_limit = max(required_bars, 20)

        current_session = (
            self._calendar.session_for_date(daily_cutoff, include_special=True) if intraday_timeframes else None
        )
        session_start_utc = current_session.opens_at.astimezone(UTC) if current_session is not None else None

        timeframe_results: dict[str, Any] = {}
        for timeframe in timeframes:
            interval_minutes = self._interval_minutes(timeframe)
            if timeframe == "day":
                completed = daily_candles[-bar_limit:]
                source_quality: dict[str, object] | None = None
                source_interval = "day"
            else:
                session_result = latest_completed_session_candles(
                    candles,
                    interval_minutes=interval_minutes,
                    limit=bar_limit,
                    as_of=as_of,
                    calendar=self._calendar,
                )
                completed = list(session_result.candles)
                source_quality = session_result.quality_summary
                source_interval = "1m_resampled"

            swing_highs = self._swing_highs(completed, lookback=swing_lookback)
            swing_lows = self._swing_lows(completed, lookback=swing_lookback)
            structure = self._market_structure(swing_highs, swing_lows)
            bos = self._break_of_structure(completed, swing_highs, swing_lows)

            timeframe_results[timeframe] = {
                "source_interval": source_interval,
                "source_quality": source_quality,
                "swing_highs": swing_highs,
                "swing_lows": swing_lows,
                "market_structure": structure,
                "bos": bos,
                "choch": None,
                "opening_range": (
                    self._opening_range(
                        completed,
                        minutes=self._settings.opening_range_minutes,
                        session_start=session_start_utc,
                    )
                    if timeframe != "day"
                    else None
                ),
                "complete": structure is not None,
                "required_bars": required_bars,
                "available_bars": len(completed),
                "bar_cutoff_exclusive": daily_cutoff.isoformat() if timeframe == "day" else None,
            }

        complete = any(result["complete"] for result in timeframe_results.values())
        reason = None if complete else "insufficient_completed_history"
        bars_used = len(candles) + len(daily_candles)
        logger.debug(
            "Built market structure symbol=%s bars_used=%d complete=%s reason=%s elapsed_ms=%.2f",
            context.symbol,
            bars_used,
            complete,
            reason,
            (time_mod.perf_counter() - started) * 1000.0,
        )

        return {
            "available": True,
            "complete": complete,
            "as_of": as_of.isoformat(),
            "bars_used": bars_used,
            "timeframes": timeframe_results,
            "reason": reason,
        }

    @staticmethod
    def _interval_minutes(timeframe: str) -> int:
        if timeframe not in _INTERVAL_MINUTES:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}. Supported: {sorted(_INTERVAL_MINUTES)}")
        return _INTERVAL_MINUTES[timeframe]

    @staticmethod
    def _swing_highs(candles: list[Any], *, lookback: int) -> list[float]:
        if lookback < 1:
            raise ValueError("swing_lookback must be >= 1")
        highs: list[float] = []
        for index in range(lookback, len(candles) - lookback):
            center = candles[index].high
            if all(center > candles[i].high for i in range(index - lookback, index)) and all(
                center > candles[i].high for i in range(index + 1, index + lookback + 1)
            ):
                highs.append(center)
        return highs

    @staticmethod
    def _swing_lows(candles: list[Any], *, lookback: int) -> list[float]:
        if lookback < 1:
            raise ValueError("swing_lookback must be >= 1")
        lows: list[float] = []
        for index in range(lookback, len(candles) - lookback):
            center = candles[index].low
            if all(center < candles[i].low for i in range(index - lookback, index)) and all(
                center < candles[i].low for i in range(index + 1, index + lookback + 1)
            ):
                lows.append(center)
        return lows

    @staticmethod
    def _market_structure(
        swing_highs: list[float],
        swing_lows: list[float],
    ) -> str | None:
        if len(swing_highs) < 2 or len(swing_lows) < 2:
            return None

        higher_high = swing_highs[-1] > swing_highs[-2]
        higher_low = swing_lows[-1] > swing_lows[-2]
        lower_high = swing_highs[-1] < swing_highs[-2]
        lower_low = swing_lows[-1] < swing_lows[-2]

        if higher_high and higher_low:
            return "HH_HL"
        if lower_high and lower_low:
            return "LH_LL"
        return "RANGE"

    @staticmethod
    def _break_of_structure(
        candles: list[Any],
        swing_highs: list[float],
        swing_lows: list[float],
    ) -> str | None:
        if not candles:
            return None

        latest_close = candles[-1].close
        if swing_highs and latest_close > swing_highs[-1]:
            return "BULLISH_BOS"
        if swing_lows and latest_close < swing_lows[-1]:
            return "BEARISH_BOS"
        return None

    @staticmethod
    def _opening_range(
        candles: list[Any],
        *,
        minutes: int,
        session_start: datetime | None,
    ) -> dict[str, Any] | None:
        if not candles or session_start is None:
            return None

        start_utc = _to_utc(session_start)
        opening_end = start_utc + timedelta(minutes=minutes)
        opening_candles = []
        for candle in candles:
            bucket_utc = _to_utc(candle.bucket_start)
            if start_utc <= bucket_utc and bucket_utc + timedelta(minutes=candle.candle_count) <= opening_end:
                opening_candles.append(candle)

        if not opening_candles:
            return None

        return {
            "high": max(candle.high for candle in opening_candles),
            "low": min(candle.low for candle in opening_candles),
            "complete": sum(candle.candle_count for candle in opening_candles) == minutes,
        }

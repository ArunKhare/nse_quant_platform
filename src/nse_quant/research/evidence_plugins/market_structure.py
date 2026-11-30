"""Look-ahead-safe market-structure evidence from completed candles."""

from __future__ import annotations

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
        as_of = context.ts
        token = context.spot_instrument_token
        intraday_timeframes = [timeframe for timeframe in self._settings.timeframes if timeframe != "day"]

        candles: list[dict[str, Any]] = []
        if intraday_timeframes:
            rows = self._store.conn.execute(
                """
                SELECT ts, open, high, low, close, volume
                FROM spot_candles
                WHERE instrument_token = ?
                  AND interval = '1m'
                  AND ts + INTERVAL '1 minute' <= ?
                ORDER BY ts DESC
                LIMIT ?
                """,
                [token, as_of, self._settings.history_limit],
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
            candles.sort(key=lambda candle: candle["date"])

        daily_candles: list[ResampledCandle] = []
        daily_cutoff = as_of.astimezone(IST).date()
        if "day" in self._settings.timeframes:
            daily_rows = self._store.conn.execute(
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
                [token, daily_cutoff, self._settings.history_limit],
            ).fetchall()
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
            return {
                "available": True,
                "complete": False,
                "as_of": as_of.isoformat(),
                "bars_used": 0,
                "timeframes": {},
                "reason": "no_1m_history" if intraday_timeframes else "no_completed_daily_history",
            }

        timeframe_results: dict[str, Any] = {}

        for timeframe in self._settings.timeframes:
            interval_minutes = self._interval_minutes(timeframe)
            required_bars = (self._settings.swing_lookback * 2) + 1
            source_quality: dict[str, object] | None = None

            if timeframe == "day":
                completed = daily_candles[-max(required_bars, 20):]
                source_interval = "day"
            else:
                session_result = latest_completed_session_candles(
                    candles,
                    interval_minutes=interval_minutes,
                    limit=max(required_bars, 20),
                    as_of=as_of,
                    calendar=self._calendar,
                )
                completed = list(session_result.candles)
                source_quality = session_result.quality_summary
                source_interval = "1m_resampled"
            if timeframe == "day":
                source_quality = None

            swing_highs = self._swing_highs(
                completed,
                lookback=self._settings.swing_lookback,
            )
            swing_lows = self._swing_lows(
                completed,
                lookback=self._settings.swing_lookback,
            )

            structure = self._market_structure(
                swing_highs,
                swing_lows,
            )
            bos = self._break_of_structure(
                completed,
                swing_highs,
                swing_lows,
            )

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
                        session_start=(
                            session.opens_at.astimezone(UTC).replace(tzinfo=None)
                            if (
                                session := self._calendar.session_for_date(
                                    as_of.astimezone(IST).date(),
                                    include_special=True,
                                )
                            )
                            is not None
                            else None
                        ),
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

        return {
            "available": True,
            "complete": complete,
            "as_of": as_of.isoformat(),
            "bars_used": len(candles) + len(daily_candles),
            "timeframes": timeframe_results,
            "reason": None if complete else "insufficient_completed_history",
        }

    @staticmethod
    def _interval_minutes(timeframe: str) -> int:
        rules = {
            "1m": 1,
            "15m": 15,
            "60m": 60,
            "day": 1440,
        }

        if timeframe not in rules:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}. Supported: {sorted(rules)}")

        return rules[timeframe]

    @staticmethod
    def _swing_highs(
        candles: list[Any],
        *,
        lookback: int,
    ) -> list[float]:
        highs: list[float] = []

        for index in range(lookback, len(candles) - lookback):
            center = candles[index].high
            left = [candles[i].high for i in range(index - lookback, index)]
            right = [candles[i].high for i in range(index + 1, index + lookback + 1)]

            if center > max(left) and center > max(right):
                highs.append(center)

        return highs

    @staticmethod
    def _swing_lows(
        candles: list[Any],
        *,
        lookback: int,
    ) -> list[float]:
        lows: list[float] = []

        for index in range(lookback, len(candles) - lookback):
            center = candles[index].low
            left = [candles[i].low for i in range(index - lookback, index)]
            right = [candles[i].low for i in range(index + 1, index + lookback)]

            if center < min(left) and center < min(right):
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

        opening_end = session_start + timedelta(minutes=minutes)
        opening_candles = [
            candle
            for candle in candles
            if session_start <= candle.bucket_start
            and candle.bucket_start + timedelta(minutes=candle.candle_count) <= opening_end
        ]

        if not opening_candles:
            return None

        return {
            "high": max(candle.high for candle in opening_candles),
            "low": min(candle.low for candle in opening_candles),
            "complete": sum(candle.candle_count for candle in opening_candles) == minutes,
        }

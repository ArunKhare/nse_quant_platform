"""Point-in-time aggregation of completed one-minute spot candles from Kite ticks."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)


class SpotMinuteBarAggregator:
    """Build completed 1m OHLCV bars without emitting the active minute."""

    def __init__(self) -> None:
        self._current: dict[int, dict[str, Any]] = {}
        self._last_tick_ts: dict[int, datetime] = {}
        self._last_cumulative_volume: dict[int, int] = {}
        self._discard_initial_bucket: set[int] = set()

    def update(
        self,
        *,
        instrument_token: int,
        tick: dict[str, Any],
    ) -> list[dict[str, Any]]:
        """Ingest one normalized tick and return any newly completed candle."""
        price_value = tick.get("ltp")
        if price_value is None or isinstance(price_value, bool):
            return []
        price = float(price_value)
        if not math.isfinite(price) or price <= 0:
            logger.debug("Ignoring non-positive/non-finite ltp token=%s ltp=%r", instrument_token, price_value)
            return []

        tick_ts = self._tick_timestamp(tick)
        previous_tick_ts = self._last_tick_ts.get(instrument_token)
        first_tick_for_token = previous_tick_ts is None
        if previous_tick_ts is not None and tick_ts < previous_tick_ts:
            logger.debug(
                "Ignoring out-of-order tick token=%s tick_ts=%s previous_ts=%s",
                instrument_token,
                tick_ts.isoformat(),
                previous_tick_ts.isoformat(),
            )
            return []

        minute_ts = tick_ts.replace(second=0, microsecond=0)
        cumulative_volume = self._volume(tick.get("volume"))
        previous_volume = self._last_cumulative_volume.get(instrument_token)
        volume_delta = 0
        if cumulative_volume is not None:
            if previous_volume is not None and cumulative_volume >= previous_volume:
                volume_delta = cumulative_volume - previous_volume
            self._last_cumulative_volume[instrument_token] = cumulative_volume
        self._last_tick_ts[instrument_token] = tick_ts

        current = self._current.get(instrument_token)
        completed: list[dict[str, Any]] = []
        if current is not None and minute_ts < current["date"]:
            return []
        if current is not None and minute_ts > current["date"]:
            minute_gap = (minute_ts - current["date"]).total_seconds()
            tick_gap = (tick_ts - previous_tick_ts).total_seconds() if previous_tick_ts else float("inf")
            if minute_gap == 60 and tick_gap <= 90:
                if instrument_token in self._discard_initial_bucket:
                    self._discard_initial_bucket.remove(instrument_token)
                else:
                    completed.append(current.copy())
            else:
                logger.debug(
                    "Discarding incomplete minute bucket after gap token=%s minute_gap=%.1fs tick_gap=%.1fs",
                    instrument_token,
                    minute_gap,
                    tick_gap,
                )
                self._discard_initial_bucket.add(instrument_token)
            current = None

        if current is None:
            current = {
                "date": minute_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": volume_delta,
                "oi": tick.get("oi"),
            }
            self._current[instrument_token] = current
            if first_tick_for_token:
                self._discard_initial_bucket.add(instrument_token)
            return completed

        current["high"] = max(float(current["high"]), price)
        current["low"] = min(float(current["low"]), price)
        current["volume"] = int(current["volume"]) + volume_delta
        current["close"] = price
        if tick.get("oi") is not None:
            current["oi"] = tick["oi"]
        return completed

    def current(self, instrument_token: int) -> dict[str, Any] | None:
        """Return a defensive copy of the still-open minute for diagnostics."""
        candle = self._current.get(instrument_token)
        return candle.copy() if candle is not None else None

    @staticmethod
    def _tick_timestamp(tick: dict[str, Any]) -> datetime:
        for field in ("exchange_ts", "trade_ts", "received_at"):
            value = tick.get(field)
            if value is None:
                continue
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError(f"tick timestamp must be timezone-aware: {field}")
            return parsed.astimezone(UTC)
        raise ValueError("tick timestamp is required")

    @staticmethod
    def _volume(value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, bool):
            raise ValueError("cumulative volume cannot be boolean")
        volume = int(value)
        if volume < 0:
            raise ValueError("cumulative volume cannot be negative")
        return volume

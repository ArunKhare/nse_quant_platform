"""Aggregate live spot ticks into 1-minute OHLCV candles."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime

logger = logging.getLogger(__name__)


@dataclass
class SpotCandle:
    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    oi: int | None


def _is_valid_price(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def _normalize_volume(value: object) -> int:
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("spot_tick_volume_invalid")
    return value


class SpotCandleAggregator:
    def __init__(self) -> None:
        self._current_minute: datetime | None = None
        self._open: float | None = None
        self._high: float | None = None
        self._low: float | None = None
        self._close: float | None = None
        self._volume = 0
        self._oi: int | None = None

    def add_tick(
        self,
        *,
        ts: datetime,
        price: float | None,
        volume: int | None,
        oi: int | None = None,
    ) -> SpotCandle | None:
        if not isinstance(ts, datetime) or (ts.tzinfo is not None and ts.utcoffset() is None):
            raise ValueError("spot_tick_timestamp_invalid")
        if not _is_valid_price(price):
            return None

        tick_price = float(price)  # type: ignore[arg-type]
        tick_volume = _normalize_volume(volume)
        minute = ts.replace(second=0, microsecond=0)

        if self._current_minute is None:
            self._start_new(minute, tick_price, tick_volume, oi)
            return None

        if (minute.tzinfo is None) != (self._current_minute.tzinfo is None):
            raise ValueError("spot_tick_mixed_timezone_awareness")

        if minute < self._current_minute:
            logger.debug(
                "Dropping out-of-order spot tick minute=%s current_minute=%s",
                minute.isoformat(),
                self._current_minute.isoformat(),
            )
            return None

        if minute > self._current_minute:
            completed = self._complete()
            self._start_new(minute, tick_price, tick_volume, oi)
            return completed

        self._high = max(self._high if self._high is not None else tick_price, tick_price)
        self._low = min(self._low if self._low is not None else tick_price, tick_price)
        self._close = tick_price
        self._volume += tick_volume
        self._oi = oi if oi is not None else self._oi
        return None

    def _start_new(
        self,
        minute: datetime,
        price: float,
        volume: int,
        oi: int | None,
    ) -> None:
        self._current_minute = minute
        self._open = price
        self._high = price
        self._low = price
        self._close = price
        self._volume = volume
        self._oi = oi

    def _complete(self) -> SpotCandle:
        if (
            self._current_minute is None
            or self._open is None
            or self._high is None
            or self._low is None
            or self._close is None
        ):
            raise RuntimeError("no_active_spot_candle")

        return SpotCandle(
            ts=self._current_minute,
            open=self._open,
            high=self._high,
            low=self._low,
            close=self._close,
            volume=self._volume,
            oi=self._oi,
        )

    def flush(self) -> SpotCandle | None:
        if self._current_minute is None:
            return None
        return self._complete()

"""Canonical, versioned resampling for completed 1-minute market candles."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

CANDLE_RESAMPLER_VERSION = "utc_1m_bar_end_wall_clock_bucket_v2"


@dataclass(frozen=True)
class ResampledCandle:
    bucket_start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    candle_count: int


@dataclass(frozen=True)
class ResampledCandleFeatures:
    bucket_start: datetime
    available_ts: datetime
    trend: float | None
    atr: float | None
    range_position: float | None


def _naive_utc_wall_time(value: datetime) -> datetime:
    """Normalize timestamps to the platform's UTC wall-clock bucket domain."""
    if value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _bucket_start(ts: datetime, minutes: int) -> datetime:
    minute_of_day = ts.hour * 60 + ts.minute
    aligned_minute = (minute_of_day // minutes) * minutes
    return ts.replace(
        hour=aligned_minute // 60,
        minute=aligned_minute % 60,
        second=0,
        microsecond=0,
    )


def resample_candles(
    candles: list[dict[str, Any]],
    *,
    interval_minutes: int,
) -> list[ResampledCandle]:
    """Aggregate canonical 1m candles into wall-clock buckets."""
    if isinstance(interval_minutes, bool) or not isinstance(interval_minutes, int) or interval_minutes <= 0:
        raise ValueError("interval_minutes must be positive")

    grouped: dict[datetime, list[tuple[datetime, dict[str, Any]]]] = defaultdict(list)
    for candle in candles:
        normalized_ts = _naive_utc_wall_time(candle["date"])
        grouped[_bucket_start(normalized_ts, interval_minutes)].append((normalized_ts, candle))

    resampled: list[ResampledCandle] = []
    for bucket_start in sorted(grouped):
        rows = sorted(grouped[bucket_start], key=lambda item: item[0])
        resampled.append(
            ResampledCandle(
                bucket_start=bucket_start,
                open=float(rows[0][1]["open"]),
                high=float(max(row["high"] for _, row in rows)),
                low=float(min(row["low"] for _, row in rows)),
                close=float(rows[-1][1]["close"]),
                volume=float(sum(row.get("volume") or 0 for _, row in rows)),
                candle_count=len(rows),
            )
        )
    return resampled


def latest_completed_candles(
    candles: list[dict[str, Any]],
    *,
    interval_minutes: int,
    limit: int,
) -> list[ResampledCandle]:
    """Return full buckets closed by the end of the latest persisted 1m bar."""
    if isinstance(interval_minutes, bool) or not isinstance(interval_minutes, int) or interval_minutes <= 0:
        raise ValueError("interval_minutes must be positive")
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError("limit must not be negative")
    if not candles or limit == 0:
        return []

    latest_bar_end = max(_naive_utc_wall_time(candle["date"]) for candle in candles) + timedelta(minutes=1)
    completed = [
        candle
        for candle in resample_candles(candles, interval_minutes=interval_minutes)
        if candle.candle_count == interval_minutes
        and candle.bucket_start + timedelta(minutes=interval_minutes) <= latest_bar_end
    ]
    return completed[-limit:]


def resampled_candle_features(
    candles: list[dict[str, Any]],
    *,
    interval_minutes: int,
    atr_window: int = 14,
) -> list[ResampledCandleFeatures]:
    """Calculate as-of trend, ATR and range position on completed resampled candles."""
    if isinstance(atr_window, bool) or not isinstance(atr_window, int) or atr_window <= 0:
        raise ValueError("atr_window must be positive")
    if not candles:
        return []

    completed = latest_completed_candles(
        candles,
        interval_minutes=interval_minutes,
        limit=len(candles),
    )
    features: list[ResampledCandleFeatures] = []
    true_ranges: list[float] = []
    previous_close: float | None = None

    for candle in completed:
        if previous_close is None:
            true_range = candle.high - candle.low
            trend = None
        else:
            true_range = max(
                candle.high - candle.low,
                abs(candle.high - previous_close),
                abs(candle.low - previous_close),
            )
            trend = candle.close / previous_close - 1 if previous_close > 0 else None
        true_ranges.append(true_range)
        atr = sum(true_ranges[-atr_window:]) / atr_window if len(true_ranges) >= atr_window else None
        candle_range = candle.high - candle.low
        range_position = (candle.close - candle.low) / candle_range if candle_range > 0 else None
        features.append(
            ResampledCandleFeatures(
                bucket_start=candle.bucket_start,
                available_ts=candle.bucket_start + timedelta(minutes=interval_minutes),
                trend=trend,
                atr=atr,
                range_position=range_position,
            )
        )
        previous_close = candle.close

    return features

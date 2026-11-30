"""NSE-session-aware validation and resampling of canonical provider 1m bars.

Unlike UTC wall-clock bucketing, buckets are anchored to the exchange session
open. Missing source minutes invalidate only the affected higher-timeframe
bucket; incomplete final session buckets are never emitted.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from nse_quant.core.trading_calendar import TradingSession
from nse_quant.market_data.candle_resampler import ResampledCandle

SESSION_RESAMPLER_VERSION = "nse_session_anchored_1m_resampler@1"


@dataclass(frozen=True)
class SessionCandleQuality:
    session_date: str
    expected_count: int
    observed_count: int
    missing_timestamps: tuple[datetime, ...]
    duplicate_timestamps: tuple[datetime, ...]
    out_of_session_timestamps: tuple[datetime, ...]
    conflicting_timestamps: tuple[datetime, ...]

    @property
    def complete(self) -> bool:
        return not (
            self.missing_timestamps
            or self.duplicate_timestamps
            or self.out_of_session_timestamps
            or self.conflicting_timestamps
        )


@dataclass(frozen=True)
class SessionResampleResult:
    version: str
    interval_minutes: int
    candles: tuple[ResampledCandle, ...]
    quality: SessionCandleQuality


def expected_session_minute_timestamps(session: TradingSession) -> tuple[datetime, ...]:
    """Expected minute-start timestamps, represented as aware UTC instants."""
    start = session.opens_at
    end = session.closes_at
    if end <= start:
        raise ValueError("TRADING_SESSION_BOUNDS_INVALID")
    if start.second or start.microsecond or end.second or end.microsecond:
        raise ValueError("TRADING_SESSION_MUST_ALIGN_TO_MINUTES")
    duration_seconds = (end - start).total_seconds()
    if duration_seconds % 60:
        raise ValueError("TRADING_SESSION_DURATION_NOT_WHOLE_MINUTES")
    count = int(duration_seconds // 60)
    return tuple((start + timedelta(minutes=index)).astimezone(UTC) for index in range(count))


def validate_session_candles(
    candles: list[dict[str, object]],
    *,
    session: TradingSession,
) -> tuple[dict[datetime, dict[str, object]], SessionCandleQuality]:
    """Validate unique canonical 1m timestamps against the exchange minute grid."""
    expected = expected_session_minute_timestamps(session)
    expected_set = set(expected)
    by_timestamp: dict[datetime, dict[str, object]] = {}
    duplicate: set[datetime] = set()
    conflicting: set[datetime] = set()
    outside: set[datetime] = set()

    for candle in candles:
        value = candle.get("date")
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("SESSION_CANDLE_TIMESTAMP_MUST_BE_AWARE")
        utc_ts = value.astimezone(UTC)
        if utc_ts not in expected_set:
            outside.add(utc_ts)
            continue
        existing = by_timestamp.get(utc_ts)
        if existing is not None:
            duplicate.add(utc_ts)
            if (
                existing.get("revision_id") != candle.get("revision_id")
                or existing.get("payload_hash") != candle.get("payload_hash")
            ):
                conflicting.add(utc_ts)
            continue
        by_timestamp[utc_ts] = candle

    missing = expected_set.difference(by_timestamp)
    quality = SessionCandleQuality(
        session_date=session.session_date.isoformat(),
        expected_count=len(expected),
        observed_count=len(by_timestamp),
        missing_timestamps=tuple(sorted(missing)),
        duplicate_timestamps=tuple(sorted(duplicate)),
        out_of_session_timestamps=tuple(sorted(outside)),
        conflicting_timestamps=tuple(sorted(conflicting)),
    )
    return by_timestamp, quality


def resample_session_candles(
    candles: list[dict[str, object]],
    *,
    session: TradingSession,
    interval_minutes: int,
) -> SessionResampleResult:
    """Build only complete session-anchored buckets from validated 1m candles."""
    if type(interval_minutes) is not int or interval_minutes <= 1:
        raise ValueError("interval_minutes must be an integer greater than one")
    expected = expected_session_minute_timestamps(session)
    indexed, quality = validate_session_candles(candles, session=session)
    buckets: list[ResampledCandle] = []
    for offset in range(0, len(expected), interval_minutes):
        bucket_expected = expected[offset : offset + interval_minutes]
        if len(bucket_expected) != interval_minutes:
            continue  # Never emit a truncated final session bucket.
        rejected_timestamps = set(quality.duplicate_timestamps) | set(quality.conflicting_timestamps)
        if any(
            timestamp not in indexed or timestamp in rejected_timestamps
            for timestamp in bucket_expected
        ):
            continue
        rows = [indexed[timestamp] for timestamp in bucket_expected]
        prices: list[tuple[float, float, float, float, float]] = []
        for row in rows:
            values = tuple(row.get(field) for field in ("open", "high", "low", "close", "volume"))
            if any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in values):
                raise ValueError("SESSION_CANDLE_NUMERIC_FIELD_INVALID")
            opened, high, low, close, volume = (float(value) for value in values)
            prices.append((opened, high, low, close, volume))
        if any(
            high < max(opened, close, low) or low > min(opened, close, high) or volume < 0
            for opened, high, low, close, volume in prices
        ):
            raise ValueError("SESSION_CANDLE_OHLCV_INVALID")
        bucket_start = bucket_expected[0].replace(tzinfo=None)
        buckets.append(
            ResampledCandle(
                bucket_start=bucket_start,
                open=prices[0][0],
                high=max(item[1] for item in prices),
                low=min(item[2] for item in prices),
                close=prices[-1][3],
                volume=sum(item[4] for item in prices),
                candle_count=interval_minutes,
            )
        )
    return SessionResampleResult(
        version=SESSION_RESAMPLER_VERSION,
        interval_minutes=interval_minutes,
        candles=tuple(buckets),
        quality=quality,
    )

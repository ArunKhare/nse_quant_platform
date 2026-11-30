"""NSE-session-aware validation and resampling of canonical provider 1m bars.

Unlike UTC wall-clock bucketing, buckets are anchored to the exchange session
open. Missing source minutes invalidate only the affected higher-timeframe
bucket; incomplete final session buckets are never emitted.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from nse_quant.core.trading_calendar import TradingSession
from nse_quant.market_data.candle_resampler import ResampledCandle

SESSION_RESAMPLER_VERSION = "nse_session_anchored_1m_resampler@1"


def _number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("SESSION_CANDLE_NUMERIC_FIELD_INVALID")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("SESSION_CANDLE_NUMERIC_FIELD_INVALID")
    return number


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
    as_of: datetime | None = None
    source_pins: tuple[tuple[str, str, str], ...] = ()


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
    rejected_timestamps = set(quality.duplicate_timestamps) | set(quality.conflicting_timestamps)
    for offset in range(0, len(expected), interval_minutes):
        bucket_expected = expected[offset : offset + interval_minutes]
        if len(bucket_expected) != interval_minutes:
            continue  # Never emit a truncated final session bucket.
        if any(
            timestamp not in indexed or timestamp in rejected_timestamps
            for timestamp in bucket_expected
        ):
            continue
        rows = [indexed[timestamp] for timestamp in bucket_expected]
        prices: list[tuple[float, float, float, float, float]] = []
        for row in rows:
            values = tuple(_number(row.get(field)) for field in ("open", "high", "low", "close", "volume"))
            opened, high, low, close, volume = values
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


@dataclass(frozen=True)
class SessionHistoryResult:
    """Completed multi-session candles with per-session source quality."""

    version: str
    interval_minutes: int
    candles: tuple[ResampledCandle, ...]
    quality: tuple[SessionCandleQuality, ...]
    as_of: datetime

    @property
    def quality_summary(self) -> dict[str, object]:
        """Expose source-grid quality without conflating it with indicator readiness."""
        return {
            "resampler_version": self.version,
            "sessions_evaluated": len(self.quality),
            "complete_sessions": sum(item.complete for item in self.quality),
            "incomplete_sessions": sum(not item.complete for item in self.quality),
            "missing_minutes": sum(len(item.missing_timestamps) for item in self.quality),
            "duplicate_minutes": sum(len(item.duplicate_timestamps) for item in self.quality),
            "out_of_session_minutes": sum(
                len(item.out_of_session_timestamps) for item in self.quality
            ),
            "conflicting_minutes": sum(
                len(item.conflicting_timestamps) for item in self.quality
            ),
        }


def trading_calendar_for_store(store: Any) -> Any:
    """Resolve the store's governed trading calendar, with a test-safe default."""
    from nse_quant.core.trading_calendar import NSETradingCalendar

    settings = getattr(getattr(store, "settings", None), "trading_calendar", None)
    if settings is None:
        return NSETradingCalendar()
    return NSETradingCalendar.from_settings(settings)


def latest_completed_session_candles(
    candles: list[dict[str, object]],
    *,
    interval_minutes: int,
    limit: int,
    as_of: datetime,
    calendar: Any,
) -> SessionHistoryResult:
    """Return completed bars using governed NSE session boundaries.

    Source timestamps identify the start of each one-minute candle. A source
    candle is eligible only when its full minute ended strictly before the
    as-of clock. Sessions are validated independently, preventing overnight,
    weekend, holiday and special-session boundaries from leaking into buckets.
    """
    if type(interval_minutes) is not int or interval_minutes <= 0:
        raise ValueError("interval_minutes must be a positive integer")
    if type(limit) is not int or limit < 0:
        raise ValueError("limit must be a non-negative integer")
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("SESSION_HISTORY_AS_OF_MUST_BE_AWARE")
    if not candles or limit == 0:
        return SessionHistoryResult(
            version=SESSION_RESAMPLER_VERSION,
            interval_minutes=interval_minutes,
            candles=(),
            quality=(),
            as_of=as_of.astimezone(UTC),
        )

    eligible: list[dict[str, object]] = []
    for candle in candles:
        value = candle.get("date")
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("SESSION_CANDLE_TIMESTAMP_MUST_BE_AWARE")
        if value + timedelta(minutes=1) < as_of:
            eligible.append(candle)
    if not eligible:
        return SessionHistoryResult(
            version=SESSION_RESAMPLER_VERSION,
            interval_minutes=interval_minutes,
            candles=(),
            quality=(),
            as_of=as_of.astimezone(UTC),
        )

    from nse_quant.core.constants import IST

    local_dates = [cast(datetime, item["date"]).astimezone(IST).date() for item in eligible]
    sessions = calendar.sessions_between(
        min(local_dates),
        max(local_dates),
        include_special=True,
    )
    as_of_local = as_of.astimezone(IST)
    as_of_minute = as_of_local.time().replace(second=0, microsecond=0)
    output: list[ResampledCandle] = []
    qualities: list[SessionCandleQuality] = []
    for session in sessions:
        session_rows = [
            candle
            for candle in eligible
            if cast(datetime, candle["date"]).astimezone(IST).date() == session.session_date
        ]
        if not session_rows:
            continue
        if session.session_date < as_of_local.date():
            effective_close = session.close_time
        elif session.session_date == as_of_local.date():
            elapsed_close = as_of_local.replace(second=0, microsecond=0)
            if as_of_local.second == 0 and as_of_local.microsecond == 0:
                elapsed_close -= timedelta(minutes=1)
            effective_close = min(session.close_time, elapsed_close.time())
        else:
            continue
        if effective_close <= session.open_time:
            continue
        effective_session = TradingSession(
            session_date=session.session_date,
            open_time=session.open_time,
            close_time=effective_close,
            session_type=session.session_type,
        )
        if interval_minutes == 1:
            indexed, quality = validate_session_candles(session_rows, session=effective_session)
            rejected = set(quality.duplicate_timestamps)
            for timestamp, row in sorted(indexed.items()):
                if timestamp in rejected:
                    continue
                values = tuple(
                    _number(row.get(field))
                    for field in ("open", "high", "low", "close", "volume")
                )
                opened, high, low, close, volume = values
                if high < max(opened, close, low) or low > min(opened, close, high) or volume < 0:
                    raise ValueError("SESSION_CANDLE_OHLCV_INVALID")
                output.append(
                    ResampledCandle(
                        bucket_start=timestamp.replace(tzinfo=None),
                        open=opened,
                        high=high,
                        low=low,
                        close=close,
                        volume=volume,
                        candle_count=1,
                    )
                )
            qualities.append(quality)
            continue
        result = resample_session_candles(
            session_rows,
            session=effective_session,
            interval_minutes=interval_minutes,
        )
        output.extend(result.candles)
        qualities.append(result.quality)

    output.sort(key=lambda item: item.bucket_start)
    return SessionHistoryResult(
        version=SESSION_RESAMPLER_VERSION,
        interval_minutes=interval_minutes,
        candles=tuple(output[-limit:]),
        quality=tuple(qualities),
        as_of=as_of.astimezone(UTC),
    )


def resample_medallion_session(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    session: TradingSession,
    interval_minutes: int,
    as_of: datetime,
) -> SessionResampleResult:
    """Read exact latest-as-of Silver candle revisions and resample one session.

    The returned source_pins identify every selected source observation,
    immutable revision and payload hash. The caller must persist these pins
    alongside any downstream artifact; this function grants no eligibility.
    """
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("MEDALLION_SESSION_SYMBOL_REQUIRED")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise ValueError("MEDALLION_SESSION_INSTRUMENT_TOKEN_INVALID")
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("MEDALLION_SESSION_AS_OF_MUST_BE_AWARE")
    rows = conn.execute(
        '''
        SELECT source_observation_id, revision_id, payload_hash, candle_ts,
               open, high, low, close, volume
        FROM "silver"."market_candles_1m"
        WHERE symbol = ?
          AND instrument_token = ?
          AND "interval" = '1m'
          AND source = 'kite_rest_historical'
          AND origin_kind = 'historical_import'
          AND publication_asserted = FALSE
          AND decision_eligibility_asserted = FALSE
          AND candle_ts >= ?
          AND candle_ts < ?
          AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id
            ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts
        ''',
        [
            symbol,
            instrument_token,
            session.opens_at.astimezone(UTC),
            session.closes_at.astimezone(UTC),
            as_of.astimezone(UTC),
        ],
    ).fetchall()
    candles: list[dict[str, object]] = []
    pins: list[tuple[str, str, str]] = []
    for source_id, revision_id, payload_hash, candle_ts, opened, high, low, close, volume in rows:
        candles.append(
            {
                "date": candle_ts,
                "open": opened,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "revision_id": revision_id,
                "payload_hash": payload_hash,
            }
        )
        pins.append((source_id, revision_id, payload_hash))
    result = resample_session_candles(
        candles,
        session=session,
        interval_minutes=interval_minutes,
    )
    return SessionResampleResult(
        version=result.version,
        interval_minutes=result.interval_minutes,
        candles=result.candles,
        quality=result.quality,
        as_of=as_of.astimezone(UTC),
        source_pins=tuple(pins),
    )

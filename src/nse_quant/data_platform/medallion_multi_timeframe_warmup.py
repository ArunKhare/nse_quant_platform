"""Medallion Silver-backed, point-in-time multi-timeframe warmup.

The adapter evaluates the same NSE-session-anchored bars used by the
multi-timeframe trend evidence plugin. It reads canonical provider 1m Silver
revisions, pins the exact source lineage and never writes Gold or grants
decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.analytics_warmup import (
    AnalyticsWarmupPolicy,
    WarmupEvidence,
    WarmupResult,
    evaluate_analytics_warmup,
)
from nse_quant.data_platform.analytics_warmup_store import record_analytics_warmup_checkpoint
from nse_quant.market_data.session_candle_resampler import (
    SESSION_RESAMPLER_VERSION,
    latest_completed_session_candles,
)

VERSION = "medallion-multi-timeframe-warmup@1"
TIMEFRAME_REQUIREMENTS: dict[str, int] = {"1m": 60, "15m": 16, "60m": 61, "4h": 16}
LOOKBACK_CALENDAR_DAYS = 45
SOURCE_ROW_LIMIT = 100_000


@dataclass(frozen=True)
class MedallionTimeframeWarmupResult:
    """One timeframe's completed bars, source quality and warmup decision."""

    timeframe: str
    required_buckets: int
    completed_buckets: int
    source_pins: tuple[str, ...]
    quality_summary: dict[str, object]
    warmup: WarmupResult
    checkpoint_persistence: dict[str, object] | None


@dataclass(frozen=True)
class MedallionMultiTimeframeWarmupResult:
    """Instrument-scoped warmup results for every explicitly requested timeframe."""

    version: str
    instrument: str
    as_of: datetime
    resampler_version: str
    timeframes: dict[str, MedallionTimeframeWarmupResult]

    @property
    def all_ready(self) -> bool:
        return bool(self.timeframes) and all(item.warmup.analytics_ready for item in self.timeframes.values())

    @property
    def decision_eligible(self) -> bool:
        return False


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _session_pin(
    session_date: str,
    rows: list[tuple[str, str, str, datetime]],
) -> str:
    ordered = sorted(
        (
            source_id,
            revision_id,
            payload_hash,
            candle_ts.astimezone(UTC).isoformat(),
        )
        for source_id, revision_id, payload_hash, candle_ts in rows
    )
    return f"silver.market_candles_1m:{session_date}:sha256:{_sha256(_canonical(ordered))}"


def evaluate_medallion_multi_timeframe_warmup(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    as_of: datetime,
    evaluated_at: datetime,
    calendar: NSETradingCalendar,
    policies: Mapping[str, AnalyticsWarmupPolicy],
    actor_id: str | None = None,
    code_revision: str | None = None,
    expected_previous_checkpoint_sha256: Mapping[str, str | None] | None = None,
) -> MedallionMultiTimeframeWarmupResult:
    """Evaluate requested 1m/15m/60m/4h warmups from exact as-of Silver revisions.

    The timeframe set is explicit: no additional interval is inferred or
    introduced. A source minute is usable only when its end is strictly
    earlier than as_of. The resampler omits incomplete buckets and reports
    source-minute quality separately. Optional checkpoints are written through
    the existing Medallion-owned audited CAS store, one scope per timeframe.
    """
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("MULTI_TIMEFRAME_WARMUP_SYMBOL_REQUIRED")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise ValueError("MULTI_TIMEFRAME_WARMUP_INSTRUMENT_TOKEN_INVALID")
    for clock, field in ((as_of, "AS_OF"), (evaluated_at, "EVALUATED_AT")):
        if clock.tzinfo is None or clock.utcoffset() is None:
            raise ValueError(f"MULTI_TIMEFRAME_WARMUP_{field}_MUST_BE_AWARE")
    cutoff = as_of.astimezone(UTC)
    evaluated = evaluated_at.astimezone(UTC)
    if evaluated < cutoff:
        raise ValueError("MULTI_TIMEFRAME_WARMUP_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise ValueError("MULTI_TIMEFRAME_WARMUP_GOVERNED_CALENDAR_REQUIRED")
    if not isinstance(policies, Mapping) or not policies:
        raise ValueError("MULTI_TIMEFRAME_WARMUP_POLICIES_REQUIRED")
    requested = tuple(policies)
    unknown = set(requested) - set(TIMEFRAME_REQUIREMENTS)
    if unknown:
        raise ValueError(f"MULTI_TIMEFRAME_WARMUP_UNSUPPORTED_TIMEFRAMES:{sorted(unknown)}")
    if len(set(requested)) != len(requested):
        raise ValueError("MULTI_TIMEFRAME_WARMUP_DUPLICATE_TIMEFRAMES")
    for timeframe, policy in policies.items():
        if not isinstance(policy, AnalyticsWarmupPolicy):
            raise ValueError("MULTI_TIMEFRAME_WARMUP_POLICY_REQUIRED")
        if policy.analytics_family != "multi_timeframe_trend":
            raise ValueError("MULTI_TIMEFRAME_WARMUP_POLICY_FAMILY_MISMATCH")
        if policy.minimum_observations < TIMEFRAME_REQUIREMENTS[timeframe]:
            raise ValueError("MULTI_TIMEFRAME_WARMUP_POLICY_BELOW_HISTORY_REQUIREMENT")
    if (actor_id is None) != (code_revision is None):
        raise ValueError("MULTI_TIMEFRAME_WARMUP_CHECKPOINT_AUDIT_IDENTITY_INCOMPLETE")
    if expected_previous_checkpoint_sha256 is not None and set(expected_previous_checkpoint_sha256) - set(requested):
        raise ValueError("MULTI_TIMEFRAME_WARMUP_UNREQUESTED_CHECKPOINT_SCOPE")

    first_day = cutoff.astimezone(IST).date() - timedelta(days=LOOKBACK_CALENDAR_DAYS)
    rows = conn.execute(
        """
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
          AND candle_ts < (? - INTERVAL '1 minute')
          AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id
            ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts, source_observation_id
        LIMIT ?
        """,
        [
            symbol,
            instrument_token,
            datetime.combine(first_day, datetime.min.time(), tzinfo=IST).astimezone(UTC),
            cutoff,
            cutoff,
            SOURCE_ROW_LIMIT + 1,
        ],
    ).fetchall()
    if len(rows) > SOURCE_ROW_LIMIT:
        raise ValueError("MULTI_TIMEFRAME_WARMUP_SOURCE_ROW_BOUND_EXCEEDED")

    candles: list[dict[str, object]] = []
    lineage_by_day: dict[str, list[tuple[str, str, str, datetime]]] = {}
    for source_id, revision_id, payload_hash, candle_ts, opened, high, low, close, volume in rows:
        if (
            not isinstance(source_id, str)
            or len(source_id) != 64
            or any(char not in "0123456789abcdef" for char in source_id)
            or not isinstance(revision_id, str)
            or len(revision_id) != 64
            or any(char not in "0123456789abcdef" for char in revision_id)
            or not isinstance(payload_hash, str)
            or len(payload_hash) != 64
            or any(char not in "0123456789abcdef" for char in payload_hash)
            or not isinstance(candle_ts, datetime)
            or candle_ts.tzinfo is None
            or candle_ts.utcoffset() is None
        ):
            raise ValueError("MULTI_TIMEFRAME_WARMUP_SOURCE_LINEAGE_INVALID")
        instant = candle_ts.astimezone(UTC)
        day = instant.astimezone(IST).date().isoformat()
        candles.append(
            {
                "date": instant,
                "open": opened,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "revision_id": revision_id,
                "payload_hash": payload_hash,
            }
        )
        lineage_by_day.setdefault(day, []).append((source_id, revision_id, payload_hash, instant))

    results: dict[str, MedallionTimeframeWarmupResult] = {}
    for timeframe in requested:
        required = TIMEFRAME_REQUIREMENTS[timeframe]
        interval = {"1m": 1, "15m": 15, "60m": 60, "4h": 240}[timeframe]
        history = latest_completed_session_candles(
            candles,
            interval_minutes=interval,
            limit=required,
            as_of=cutoff,
            calendar=calendar,
        )
        selected_bars = list(history.candles)
        selected_dates = {
            bar.bucket_start.replace(tzinfo=UTC).astimezone(IST).date().isoformat() for bar in selected_bars
        }
        quality_by_date = {item.session_date: item for item in history.quality}
        expected_session_dates: set[str] = set()
        if selected_dates:
            first_selected = min(datetime.fromisoformat(day).date() for day in selected_dates)
            last_selected = max(datetime.fromisoformat(day).date() for day in selected_dates)
            expected_session_dates = {
                session.session_date.isoformat()
                for session in calendar.sessions_between(
                    first_selected, last_selected, include_special=True
                )
            }
        selected_quality = [
            quality_by_date[day]
            for day in sorted(expected_session_dates)
            if day in quality_by_date
        ]
        quality_complete = (
            len(selected_dates) > 0
            and expected_session_dates.issubset(quality_by_date)
            and len(selected_quality) == len(expected_session_dates)
            and all(item.complete for item in selected_quality)
        )
        pins = tuple(
            _session_pin(day, lineage_by_day[day])
            for day in sorted(expected_session_dates)
            if day in lineage_by_day
        )
        quality_passed = (
            quality_complete
            and len(selected_bars) >= required
            and len(pins) == len(expected_session_dates)
        )
        if selected_bars:
            starts = [bar.bucket_start.replace(tzinfo=UTC) for bar in selected_bars]
            interval_delta = timedelta(minutes=interval)
            window_start = starts[0]
            window_end = starts[-1] + interval_delta
            latest_at = window_end
            starts_by_session: dict[str, list[datetime]] = {}
            for start in starts:
                session_day = start.astimezone(IST).date().isoformat()
                starts_by_session.setdefault(session_day, []).append(start)
            maximum_gap = max(
                (
                    int((right - (left + interval_delta)).total_seconds())
                    for session_starts in starts_by_session.values()
                    for left, right in zip(session_starts, session_starts[1:], strict=False)
                ),
                default=0,
            )
        else:
            window_start = window_end = latest_at = None
            maximum_gap = 0
        evidence = WarmupEvidence(
            instrument=f"NSE:{symbol}",
            timeframe=timeframe,
            observation_count=len(selected_bars),
            valid_observation_count=len(selected_bars),
            window_start=window_start,
            window_end=window_end,
            latest_observation_at=latest_at,
            maximum_observed_gap_seconds=maximum_gap,
            source_pins=pins,
            dependency_states={},
            quality_passed=quality_passed,
        )
        warmup = evaluate_analytics_warmup(
            policy=policies[timeframe],
            evidence=evidence,
            evaluated_at=evaluated,
        )
        persistence = None
        if actor_id is not None and code_revision is not None and pins:
            persistence = record_analytics_warmup_checkpoint(
                conn,
                checkpoint=warmup.checkpoint,
                expected_previous_checkpoint_sha256=(
                    expected_previous_checkpoint_sha256.get(timeframe)
                    if expected_previous_checkpoint_sha256 is not None
                    else None
                ),
                actor_id=actor_id,
                code_revision=code_revision,
            )
        results[timeframe] = MedallionTimeframeWarmupResult(
            timeframe=timeframe,
            required_buckets=required,
            completed_buckets=len(selected_bars),
            source_pins=pins,
            quality_summary={
                "resampler_version": history.version,
                "window_start": window_start.isoformat() if window_start is not None else None,
                "window_end": window_end.isoformat() if window_end is not None else None,
                "latest_completed_bucket_at": latest_at.isoformat() if latest_at is not None else None,
                "age_seconds": (
                    (cutoff - latest_at).total_seconds() if latest_at is not None else None
                ),
                "maximum_observed_gap_seconds": maximum_gap,
                "sessions_evaluated": len(selected_quality),
                "complete_sessions": sum(item.complete for item in selected_quality),
                "incomplete_sessions": sum(not item.complete for item in selected_quality),
                "missing_minutes": sum(len(item.missing_timestamps) for item in selected_quality),
                "duplicate_minutes": sum(len(item.duplicate_timestamps) for item in selected_quality),
                "out_of_session_minutes": sum(len(item.out_of_session_timestamps) for item in selected_quality),
                "conflicting_minutes": sum(len(item.conflicting_timestamps) for item in selected_quality),
            },
            warmup=warmup,
            checkpoint_persistence=persistence,
        )
    return MedallionMultiTimeframeWarmupResult(
        version=VERSION,
        instrument=f"NSE:{symbol}",
        as_of=cutoff,
        resampler_version=SESSION_RESAMPLER_VERSION,
        timeframes=results,
    )

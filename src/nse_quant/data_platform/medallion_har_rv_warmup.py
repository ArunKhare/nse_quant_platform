"""Medallion Silver-backed, point-in-time HAR-RV warmup evidence.

Reads canonical provider-captured 1m revisions from the unified Medallion
store. It never writes Silver/Gold or grants decision eligibility. Optional
checkpoint persistence uses the existing Medallion-owned warmup store.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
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
from nse_quant.research.har_realized_volatility import (
    HAR_MONTH_DAYS,
    HAR_TRAINING_WINDOW,
    DailyRVObservation,
    build_daily_rv_observations,
    forecast_har_rv_30d,
)

VERSION = "medallion-har-rv-warmup@1"
MINIMUM_DAILY_OBSERVATIONS = HAR_TRAINING_WINDOW + HAR_MONTH_DAYS
SOURCE_ROW_LIMIT = 250_000
SESSION_COUNT = MINIMUM_DAILY_OBSERVATIONS + 1
LOOKBACK_CALENDAR_DAYS = 550


@dataclass(frozen=True)
class MedallionHARWarmupResult:
    """Warmup decision, exact source coverage and diagnostic HAR forecast."""

    version: str
    instrument: str
    as_of: datetime
    observations: tuple[DailyRVObservation, ...]
    expected_sessions: int
    complete_sessions: int
    incomplete_sessions: tuple[str, ...]
    source_pins: tuple[str, ...]
    warmup: WarmupResult
    forecast_volatility: float | None
    forecast_details: dict[str, object]
    checkpoint_persistence: dict[str, object] | None


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _session_pin(day: date, rows: list[tuple[str, str, str, datetime]]) -> str:
    """Collapse a full session's exact 1m revision lineage into one bounded pin."""
    ordered = sorted(
        (
            source_id,
            revision_id,
            payload_hash,
            candle_ts.astimezone(UTC).isoformat(),
        )
        for source_id, revision_id, payload_hash, candle_ts in rows
    )
    return f"silver.market_candles_1m:{day.isoformat()}:sha256:{_sha256(_canonical(ordered))}"


def _expected_minutes(session: Any) -> tuple[datetime, ...]:
    start = session.opens_at.astimezone(UTC)
    count = int((session.closes_at - session.opens_at).total_seconds() // 60)
    return tuple(start + timedelta(minutes=index) for index in range(count))


def evaluate_medallion_har_rv_warmup(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    as_of: datetime,
    evaluated_at: datetime,
    calendar: NSETradingCalendar,
    policy: AnalyticsWarmupPolicy,
    actor_id: str | None = None,
    code_revision: str | None = None,
    expected_previous_checkpoint_sha256: str | None = None,
) -> MedallionHARWarmupResult:
    """Evaluate and optionally persist HAR-RV warmup from canonical Silver 1m.

    The policy must target family realized_volatility and timeframe 1d.
    The last 275 regular NSE sessions are required: 275 complete source sessions
    produce 274 daily RV observations because the first session establishes the
    overnight-return predecessor. Each session pin is a SHA-256 manifest over
    all 375 source-observation/revision/payload identities, avoiding an
    unbounded per-minute pin tuple in the generic warmup checkpoint.

    A source minute is admitted only if its end timestamp is strictly earlier
    than as_of. Revisions are selected by recorded_at as of that same clock.
    """
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("HAR_RV_WARMUP_SYMBOL_REQUIRED")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise ValueError("HAR_RV_WARMUP_INSTRUMENT_TOKEN_INVALID")
    for clock, field in ((as_of, "AS_OF"), (evaluated_at, "EVALUATED_AT")):
        if clock.tzinfo is None or clock.utcoffset() is None:
            raise ValueError(f"HAR_RV_WARMUP_{field}_MUST_BE_AWARE")
    if evaluated_at.astimezone(UTC) < as_of.astimezone(UTC):
        raise ValueError("HAR_RV_WARMUP_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise ValueError("HAR_RV_WARMUP_GOVERNED_CALENDAR_REQUIRED")
    if not isinstance(policy, AnalyticsWarmupPolicy):
        raise ValueError("HAR_RV_WARMUP_POLICY_REQUIRED")
    if policy.analytics_family != "realized_volatility":
        raise ValueError("HAR_RV_WARMUP_POLICY_FAMILY_MISMATCH")
    if policy.minimum_observations < MINIMUM_DAILY_OBSERVATIONS:
        raise ValueError("HAR_RV_WARMUP_POLICY_BELOW_HAR_HISTORY_REQUIREMENT")
    if (actor_id is None) != (code_revision is None):
        raise ValueError("HAR_RV_WARMUP_CHECKPOINT_AUDIT_IDENTITY_INCOMPLETE")

    cutoff = as_of.astimezone(UTC)
    local_day = cutoff.astimezone(IST).date()
    candidates = calendar.sessions_between(
        local_day - timedelta(days=LOOKBACK_CALENDAR_DAYS),
        local_day,
        include_special=False,
    )
    completed_sessions = [
        session for session in candidates if session.closes_at.astimezone(UTC) < cutoff
    ]
    sessions = completed_sessions[-SESSION_COUNT:]
    if len(sessions) != SESSION_COUNT:
        raise ValueError("HAR_RV_WARMUP_CALENDAR_HISTORY_INSUFFICIENT")
    first_open = sessions[0].opens_at.astimezone(UTC)
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, payload_hash, candle_ts,
               open, close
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
        [symbol, instrument_token, first_open, cutoff, cutoff, SOURCE_ROW_LIMIT + 1],
    ).fetchall()
    if len(rows) > SOURCE_ROW_LIMIT:
        raise ValueError("HAR_RV_WARMUP_SOURCE_ROW_BOUND_EXCEEDED")

    by_day: dict[date, dict[datetime, tuple[float, float]]] = {}
    lineage_by_day: dict[date, list[tuple[str, str, str, datetime]]] = {}
    candle_rows: list[tuple[datetime, float, float]] = []
    for source_id, revision_id, payload_hash, candle_ts, opened, close in rows:
        if (
            not isinstance(source_id, str)
            or not isinstance(revision_id, str)
            or not isinstance(payload_hash, str)
            or len(payload_hash) != 64
            or candle_ts.tzinfo is None
            or candle_ts.utcoffset() is None
        ):
            raise ValueError("HAR_RV_WARMUP_SOURCE_LINEAGE_INVALID")
        instant = candle_ts.astimezone(UTC)
        day = instant.astimezone(IST).date()
        by_day.setdefault(day, {})[instant] = (float(opened), float(close))
        lineage_by_day.setdefault(day, []).append((source_id, revision_id, payload_hash, instant))
        candle_rows.append((instant, float(opened), float(close)))

    incomplete: list[str] = []
    pins: list[str] = []
    for session in sessions:
        day_rows = by_day.get(session.session_date, {})
        expected = _expected_minutes(session)
        if (
            len(day_rows) != len(expected)
            or len(lineage_by_day.get(session.session_date, [])) != len(expected)
            or any(ts not in day_rows for ts in expected)
        ):
            incomplete.append(session.session_date.isoformat())
            continue
        pins.append(_session_pin(session.session_date, lineage_by_day[session.session_date]))

    valid_session_dates = {
        session.session_date
        for session in sessions
        if session.session_date.isoformat() not in incomplete
    }
    complete_candle_rows = [
        row for row in candle_rows if row[0].astimezone(IST).date() in valid_session_dates
    ]
    daily = build_daily_rv_observations(
        complete_candle_rows,
        calendar=calendar,
        as_of=cutoff,
    )
    selected_dates = {session.session_date for session in sessions[1:]}
    selected_observations = tuple(
        item for item in daily if item.session_date in selected_dates
    )
    source_quality_passed = (
        not incomplete
        and len(pins) == SESSION_COUNT
        and len(selected_observations) == MINIMUM_DAILY_OBSERVATIONS
    )
    selected_observations = selected_observations[-MINIMUM_DAILY_OBSERVATIONS:]
    selected_pins = tuple(pins[-SESSION_COUNT:])
    if selected_observations:
        window_start = selected_observations[0].first_minute_ts
        window_end = selected_observations[-1].last_minute_ts + timedelta(minutes=1)
        latest_at = window_end
        maximum_gap = max(
            (
                (right.first_minute_ts - left.last_minute_ts).total_seconds()
                for left, right in zip(selected_observations, selected_observations[1:], strict=False)
            ),
            default=0,
        )
        maximum_gap_seconds = int(maximum_gap)
    else:
        window_start = window_end = latest_at = None
        maximum_gap_seconds = 0

    evidence = WarmupEvidence(
        instrument=f"NSE:{symbol}",
        timeframe="1d",
        observation_count=len(selected_observations),
        valid_observation_count=len(selected_observations),
        window_start=window_start,
        window_end=window_end,
        latest_observation_at=latest_at,
        maximum_observed_gap_seconds=maximum_gap_seconds,
        source_pins=selected_pins,
        dependency_states={},
        quality_passed=source_quality_passed,
    )
    warmup = evaluate_analytics_warmup(
        policy=policy,
        evidence=evidence,
        evaluated_at=evaluated_at,
    )
    forecast: float | None = None
    if source_quality_passed:
        forecast, forecast_details = forecast_har_rv_30d(
            [item.realized_variance for item in selected_observations]
        )
    else:
        forecast_details = {
            "method": "har_rv_5m_intraday_plus_overnight",
            "diagnostic_only": True,
            "gate_eligible": False,
            "reason": "incomplete_or_insufficient_canonical_silver_sessions",
        }

    persisted: dict[str, object] | None = None
    if actor_id is not None and code_revision is not None and selected_pins:
        persisted = record_analytics_warmup_checkpoint(
            conn,
            checkpoint=warmup.checkpoint,
            expected_previous_checkpoint_sha256=expected_previous_checkpoint_sha256,
            actor_id=actor_id,
            code_revision=code_revision,
        )
    return MedallionHARWarmupResult(
        version=VERSION,
        instrument=f"NSE:{symbol}",
        as_of=cutoff,
        observations=selected_observations,
        expected_sessions=SESSION_COUNT,
        complete_sessions=SESSION_COUNT - len(incomplete),
        incomplete_sessions=tuple(incomplete),
        source_pins=selected_pins,
        warmup=warmup,
        forecast_volatility=forecast,
        forecast_details=forecast_details,
        checkpoint_persistence=persisted,
    )

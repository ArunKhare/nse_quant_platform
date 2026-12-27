"""Read-only empirical review of Medallion MTF Silver coverage and candidate policies."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, TypedDict

from nse_quant.core.settings import Settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.analytics_warmup import AnalyticsWarmupPolicy, WarmupState
from nse_quant.data_platform.json_codec import canonical_hash_bytes
from nse_quant.data_platform.json_codec import sha256_hex as _sha256
from nse_quant.data_platform.medallion_multi_timeframe_warmup import (
    TIMEFRAME_REQUIREMENTS,
    evaluate_medallion_multi_timeframe_warmup,
)
from nse_quant.market_data.session_candle_resampler import SESSION_RESAMPLER_VERSION

VERSION = "medallion-mtf-policy-review@1"
MAX_ACTIVE_INSTRUMENTS = 10_000
EXPECTED_TIMEFRAMES = ("1m", "15m", "60m", "4h")


class _ActiveInstrument(TypedDict):
    symbol: str
    instrument_token: int
    last_seen_session_date: str
    last_seen_candle_ts: str
    last_seen_recorded_at: str


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _table_exists(conn: Any, schema: str, table: str) -> bool:
    return bool(
        conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=? AND table_name=?",
            [schema, table],
        ).fetchone()
    )


def _policies(settings: Settings) -> dict[str, AnalyticsWarmupPolicy]:
    selected = [item for item in settings.medallion.warmup.policies if item.analytics_family == "multi_timeframe_trend"]
    result: dict[str, AnalyticsWarmupPolicy] = {}
    for item in selected:
        if item.timeframe in result:
            raise ValueError("MTF_POLICY_REVIEW_DUPLICATE_TIMEFRAME_POLICY")
        result[item.timeframe] = AnalyticsWarmupPolicy(
            policy_id=item.policy_id,
            policy_version=item.policy_version,
            analytics_family=item.analytics_family,
            minimum_observations=item.minimum_observations,
            minimum_window_seconds=item.minimum_window_seconds,
            maximum_age_seconds=item.maximum_age_seconds,
            maximum_gap_seconds=item.maximum_gap_seconds,
            required_dependencies=tuple(item.required_dependencies),
        )
    if set(result) != set(EXPECTED_TIMEFRAMES):
        raise ValueError("MTF_POLICY_REVIEW_REQUIRES_EXACT_1M_15M_60M_4H_POLICY_SET")
    for timeframe, policy in result.items():
        if policy.minimum_observations < TIMEFRAME_REQUIREMENTS[timeframe]:
            raise ValueError(f"MTF_POLICY_REVIEW_POLICY_BELOW_REQUIREMENT:{timeframe}")
    return result


def _outcome(state: WarmupState, reasons: tuple[str, ...]) -> str:
    if state is WarmupState.READY:
        return "READY"
    if "SOURCE_QUALITY_GATE_FAILED" in reasons:
        return "SOURCE_QUALITY_FAILED"
    if "SOURCE_EVIDENCE_STALE" in reasons:
        return "STALE"
    if state in {WarmupState.COLD, WarmupState.WARMING} or any(
        reason in {"NO_SOURCE_OBSERVATIONS", "INSUFFICIENT_VALID_OBSERVATIONS", "INSUFFICIENT_HISTORY_WINDOW"}
        for reason in reasons
    ):
        return "INSUFFICIENT"
    return "SOURCE_QUALITY_FAILED"


def build_mtf_policy_review(
    conn: Any,
    *,
    settings: Settings,
    calendar: NSETradingCalendar,
    as_of: datetime,
) -> dict[str, object]:
    """Review all active registry instruments without initializing or mutating any table."""
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("MTF_POLICY_REVIEW_AS_OF_MUST_BE_TIMEZONE_AWARE")
    cutoff = as_of.astimezone(UTC)
    if not isinstance(calendar, NSETradingCalendar):
        raise ValueError("MTF_POLICY_REVIEW_GOVERNED_CALENDAR_REQUIRED")
    if not _table_exists(conn, "medallion_audit", "instrument_processing_registry"):
        raise ValueError("MTF_POLICY_REVIEW_ACTIVE_INSTRUMENT_REGISTRY_MISSING")
    if not _table_exists(conn, "silver", "market_candles_1m"):
        raise ValueError("MTF_POLICY_REVIEW_SILVER_1M_TABLE_MISSING")

    policies = _policies(settings)
    rows = conn.execute(
        """
        SELECT symbol,instrument_token,last_seen_session_date,last_seen_candle_ts,
               last_seen_recorded_at
        FROM medallion_audit.instrument_processing_registry
        WHERE active=TRUE
        ORDER BY symbol,instrument_token
        LIMIT ?
        """,
        [MAX_ACTIVE_INSTRUMENTS + 1],
    ).fetchall()
    if len(rows) > MAX_ACTIVE_INSTRUMENTS:
        raise ValueError("MTF_POLICY_REVIEW_ACTIVE_INSTRUMENT_BOUND_EXCEEDED")

    instruments: list[_ActiveInstrument] = []
    seen_symbols: set[str] = set()
    seen_tokens: set[int] = set()
    for symbol, token, session_date, candle_ts, recorded_at in rows:
        if (
            not isinstance(symbol, str)
            or not symbol
            or symbol != symbol.strip()
            or type(token) is not int
            or token <= 0
            or not isinstance(candle_ts, datetime)
            or candle_ts.tzinfo is None
            or not isinstance(recorded_at, datetime)
            or recorded_at.tzinfo is None
            or symbol in seen_symbols
            or token in seen_tokens
        ):
            raise ValueError("MTF_POLICY_REVIEW_ACTIVE_INSTRUMENT_IDENTITY_INVALID")
        seen_symbols.add(symbol)
        seen_tokens.add(token)
        instruments.append(
            {
                "symbol": symbol,
                "instrument_token": token,
                "last_seen_session_date": session_date.isoformat(),
                "last_seen_candle_ts": candle_ts.astimezone(UTC).isoformat(),
                "last_seen_recorded_at": recorded_at.astimezone(UTC).isoformat(),
            }
        )

    policy_documents = {
        timeframe: {
            "policy_id": policy.policy_id,
            "policy_version": policy.policy_version,
            "analytics_family": policy.analytics_family,
            "minimum_observations": policy.minimum_observations,
            "minimum_window_seconds": policy.minimum_window_seconds,
            "maximum_age_seconds": policy.maximum_age_seconds,
            "maximum_gap_seconds": policy.maximum_gap_seconds,
            "required_dependencies": list(policy.required_dependencies),
            "policy_sha256": policy.policy_sha256,
        }
        for timeframe, policy in policies.items()
    }
    results: list[dict[str, object]] = []
    for instrument in instruments:
        evaluated = evaluate_medallion_multi_timeframe_warmup(
            conn,
            symbol=str(instrument["symbol"]),
            instrument_token=instrument["instrument_token"],
            as_of=cutoff,
            evaluated_at=cutoff,
            calendar=calendar,
            policies=policies,
        )
        timeframe_results: dict[str, object] = {}
        for timeframe, item in evaluated.timeframes.items():
            quality = dict(item.quality_summary)
            timeframe_results[timeframe] = {
                "status": _outcome(item.warmup.state, item.warmup.reasons),
                "warmup_state": item.warmup.state.value,
                "reasons": list(item.warmup.reasons),
                "required_buckets": item.required_buckets,
                "completed_buckets": item.completed_buckets,
                "window_start": quality.get("window_start"),
                "window_end": quality.get("window_end"),
                "latest_completed_bucket_at": quality.get("latest_completed_bucket_at"),
                "age_seconds": quality.get("age_seconds"),
                "maximum_observed_gap_seconds": quality.get("maximum_observed_gap_seconds"),
                "sessions_evaluated": quality.get("sessions_evaluated"),
                "complete_sessions": quality.get("complete_sessions"),
                "incomplete_sessions": quality.get("incomplete_sessions"),
                "missing_minutes": quality.get("missing_minutes"),
                "duplicate_minutes": quality.get("duplicate_minutes"),
                "conflicting_minutes": quality.get("conflicting_minutes"),
                "out_of_session_minutes": quality.get("out_of_session_minutes"),
                "source_pins": list(item.source_pins),
                "source_pin_count": len(item.source_pins),
                "policy_sha256": item.warmup.policy_sha256,
                "evidence_sha256": item.warmup.evidence_sha256,
                "decision_eligibility_asserted": False,
            }
        results.append({**instrument, "timeframes": timeframe_results})

    counts: dict[str, dict[str, int]] = {
        timeframe: {status: 0 for status in ("READY", "INSUFFICIENT", "STALE", "SOURCE_QUALITY_FAILED")}
        for timeframe in EXPECTED_TIMEFRAMES
    }
    for instrument_result in results:
        timeframes = instrument_result["timeframes"]
        assert isinstance(timeframes, dict)
        for timeframe, outcome in timeframes.items():
            assert isinstance(outcome, dict)
            counts[timeframe][str(outcome["status"])] += 1

    report: dict[str, object] = {
        "report_version": VERSION,
        "review_status": "COMPLETED" if instruments else "BLOCKED",
        "review_reason": None if instruments else "NO_ACTIVE_INSTRUMENTS",
        "as_of": cutoff.isoformat(),
        "calendar": "NSETradingCalendar.from_settings",
        "resampler_version": SESSION_RESAMPLER_VERSION,
        "active_instrument_count": len(instruments),
        "timeframes": list(EXPECTED_TIMEFRAMES),
        "policies": policy_documents,
        "policy_activation_enabled": settings.medallion.warmup.enabled,
        "policy_activation_changed": False,
        "checkpoint_writes": 0,
        "gold_initialization_or_publication": False,
        "runtime_schedule_changes": False,
        "decision_eligibility_asserted": False,
        "outcome_counts": counts,
        "instruments": results,
    }
    report["report_sha256"] = _sha256(_canonical(report))
    return report

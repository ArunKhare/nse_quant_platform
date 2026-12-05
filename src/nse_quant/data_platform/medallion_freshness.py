"""Configurable, versioned freshness assessment for Medallion decision contexts."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar

FAMILIES = (
    "spot_features",
    "multi_timeframe",
    "har_rv",
    "vrp",
    "institutional_regime",
    "option_chain",
)


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"MEDALLION_FRESHNESS_{field}_INVALID") from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"MEDALLION_FRESHNESS_{field}_MUST_BE_AWARE")
    return value.astimezone(UTC)


def policy_document(policy: Any) -> dict[str, Any]:
    if hasattr(policy, "model_dump"):
        document = policy.model_dump(mode="json")
    elif isinstance(policy, dict):
        document = dict(policy)
    else:
        raise ValueError("MEDALLION_FRESHNESS_POLICY_INVALID")
    if not isinstance(document, dict):
        raise ValueError("MEDALLION_FRESHNESS_POLICY_INVALID")
    return document


def policy_sha256(policy: Any) -> str:
    return hashlib.sha256(_canonical(policy_document(policy))).hexdigest()


def _session_age(
    calendar: NSETradingCalendar,
    member_clock: datetime,
    context_clock: datetime,
) -> int:
    member_day = member_clock.astimezone(IST).date()
    context_day = context_clock.astimezone(IST).date()
    if context_day <= member_day:
        return 0
    return len(
        calendar.sessions_between(
            member_day + timedelta(days=1),
            context_day,
            include_special=True,
        )
    )


def evaluate(
    policy: Any,
    *,
    member_metadata: dict[str, dict[str, object]],
    member_pins: dict[str, str],
    invalid_families: dict[str, str] | None = None,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
    calendar: NSETradingCalendar,
    timeframes: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Assess exact six-family member clocks; this never grants eligibility."""
    document = policy_document(policy)
    policy_hash = hashlib.sha256(_canonical(document)).hexdigest()
    market = _clock(market_as_of, "CONTEXT_MARKET_AS_OF")
    knowledge = _clock(knowledge_cutoff, "CONTEXT_KNOWLEDGE_CUTOFF")
    if market > knowledge:
        raise ValueError("MEDALLION_FRESHNESS_CONTEXT_CUTOFF_ORDER_INVALID")
    invalid = invalid_families or {}
    family_results: dict[str, dict[str, Any]] = {}
    all_fresh = True
    timeframe_limits = document.get("max_age_by_timeframe_seconds", {})
    for family in FAMILIES:
        build_id = member_pins.get(family)
        metadata = member_metadata.get(family)
        result: dict[str, Any] = {
            "build_id": build_id,
            "status": "MISSING",
            "reason": "EXACT_MEMBER_UNAVAILABLE",
        }
        if family in invalid:
            result.update(status="INVALID", reason=invalid[family])
        elif build_id and isinstance(metadata, dict):
            try:
                if metadata.get("build_id") != build_id:
                    raise ValueError("EXACT_MEMBER_BUILD_ID_MISMATCH")
                member_market = _clock(metadata.get("market_as_of"), f"{family}_MARKET_AS_OF")
                member_knowledge = _clock(metadata.get("knowledge_cutoff"), f"{family}_KNOWLEDGE_CUTOFF")
                published = _clock(metadata.get("published_at"), f"{family}_PUBLISHED_AT")
                if member_market > market or member_knowledge > knowledge or published > knowledge:
                    raise ValueError("FUTURE_MEMBER_CLOCK")
                if member_market > member_knowledge or published < member_knowledge:
                    raise ValueError("INVALID_MEMBER_CLOCK_ORDER")
                market_age = (market - member_market).total_seconds()
                knowledge_age = (knowledge - member_knowledge).total_seconds()
                publication_lag = (published - member_knowledge).total_seconds()
                if publication_lag < 0:
                    raise ValueError("PUBLICATION_PRECEDES_KNOWLEDGE_CUTOFF")
                result.update(
                    market_age_seconds=market_age,
                    knowledge_age_seconds=knowledge_age,
                    publication_lag_seconds=publication_lag,
                    market_as_of=member_market.isoformat(),
                    knowledge_cutoff=member_knowledge.isoformat(),
                    published_at=published.isoformat(),
                )
                reasons: list[str] = []
                market_session_limit = document.get("max_age_sessions", {}).get(family)
                knowledge_session_limit = document.get("max_knowledge_age_sessions", {}).get(family)
                if market_session_limit is not None:
                    sessions = _session_age(calendar, member_market, market)
                    result["market_age_sessions"] = sessions
                    result["max_market_age_sessions"] = market_session_limit
                    if sessions > market_session_limit:
                        reasons.append("MARKET_SESSION_AGE_EXCEEDED")
                else:
                    market_limit = document["max_market_age_seconds"].get(family)
                    result["max_market_age_seconds"] = market_limit
                    if market_age > market_limit:
                        reasons.append("MARKET_AGE_EXCEEDED")
                if knowledge_session_limit is not None:
                    sessions = _session_age(calendar, member_knowledge, knowledge)
                    result["knowledge_age_sessions"] = sessions
                    result["max_knowledge_age_sessions"] = knowledge_session_limit
                    if sessions > knowledge_session_limit:
                        reasons.append("KNOWLEDGE_SESSION_AGE_EXCEEDED")
                else:
                    knowledge_limit = document["max_knowledge_age_seconds"].get(family)
                    result["max_knowledge_age_seconds"] = knowledge_limit
                    if knowledge_age > knowledge_limit:
                        reasons.append("KNOWLEDGE_AGE_EXCEEDED")
                publication_limit = document["max_publication_lag_seconds"].get(family)
                result["max_publication_lag_seconds"] = publication_limit
                if publication_lag > publication_limit:
                    reasons.append("PUBLICATION_LAG_EXCEEDED")
                if family == "multi_timeframe":
                    if not timeframes:
                        reasons.append("MULTI_TIMEFRAME_SCOPE_MISSING")
                    missing_timeframes = sorted(set(timeframes) - set(timeframe_limits))
                    if missing_timeframes:
                        reasons.append("MULTI_TIMEFRAME_FRESHNESS_LIMIT_MISSING")
                        result["unconfigured_timeframes"] = missing_timeframes
                    configured_limits = [timeframe_limits[item] for item in timeframes if item in timeframe_limits]
                    if configured_limits:
                        member_timeframes = metadata.get("timeframe_market_as_of", {})
                        timeframe_ages: dict[str, float] = {}
                        for timeframe in timeframes:
                            if timeframe not in timeframe_limits:
                                continue
                            timeframe_value = (
                                member_timeframes.get(timeframe)
                                if isinstance(member_timeframes, dict)
                                else None
                            )
                            if timeframe_value is None:
                                raise ValueError(f"MISSING_MULTI_TIMEFRAME_{timeframe}_BUILT_BUCKET")
                            timeframe_clock = _clock(
                                timeframe_value, f"MULTI_TIMEFRAME_{timeframe}_AS_OF"
                            )
                            if timeframe_clock > market:
                                raise ValueError("FUTURE_MULTI_TIMEFRAME_BUCKET")
                            age_seconds = (market - timeframe_clock).total_seconds()
                            timeframe_ages[timeframe] = age_seconds
                            if age_seconds > timeframe_limits[timeframe]:
                                reasons.append(f"MULTI_TIMEFRAME_{timeframe}_AGE_EXCEEDED")
                        result["timeframe_limits_seconds"] = {
                            item: timeframe_limits[item] for item in timeframes if item in timeframe_limits
                        }
                        result["timeframe_market_age_seconds"] = timeframe_ages
                session = calendar.session_for_date(
                    market.astimezone(IST).date(),
                    include_special=True,
                )
                policy_failures = {
                    "MULTI_TIMEFRAME_SCOPE_MISSING",
                    "MULTI_TIMEFRAME_FRESHNESS_LIMIT_MISSING",
                }
                has_policy_failure = any(reason in policy_failures for reason in reasons)
                before_update_boundary = (
                    family in {"spot_features", "multi_timeframe", "vrp", "option_chain"}
                    and (session is None or market.astimezone(IST) < session.opens_at)
                )
                if has_policy_failure:
                    # An incomplete or unconfigured evidence scope is a policy
                    # failure even before the exchange update boundary.
                    result.update(status="STALE", reason=",".join(reasons))
                elif before_update_boundary:
                    # Ordinary age violations are expected before the family
                    # can receive its next session update.
                    result.update(
                        status="DEFERRED",
                        reason="EXPECTED_NSE_UPDATE_BOUNDARY_NOT_REACHED",
                    )
                elif reasons:
                    result.update(status="STALE", reason=",".join(reasons))
                else:
                    result.update(status="FRESH", reason=None)
            except (TypeError, ValueError, KeyError) as exc:
                result.update(status="INVALID", reason=str(exc)[:240])
        if result["status"] != "FRESH":
            all_fresh = False
        family_results[family] = result
    mode = str(document.get("mode", "observe"))
    return {
        "policy_id": document.get("policy_id"),
        "policy_version": document.get("policy_version"),
        "policy": document,
        "policy_sha256": policy_hash,
        "mode": mode,
        "evaluated_at": knowledge.isoformat(),
        "context_market_as_of": market.isoformat(),
        "context_knowledge_cutoff": knowledge.isoformat(),
        "families": family_results,
        "all_fresh": all_fresh,
        "publication_allowed": (
            all_fresh
            or (
                mode == "observe"
                and not any(item["status"] == "DEFERRED" for item in family_results.values())
            )
        ),
        "decision_eligibility_asserted": False,
    }

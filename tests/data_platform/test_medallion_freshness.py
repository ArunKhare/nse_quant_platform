"""Tests for configurable Medallion decision-context freshness policy."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from nse_quant.core.settings import MedallionDecisionContextFreshnessSettings
from nse_quant.core.trading_calendar import NSETradingCalendar, SpecialSession
from nse_quant.data_platform import medallion_freshness


def _policy(**updates: object) -> MedallionDecisionContextFreshnessSettings:
    return MedallionDecisionContextFreshnessSettings(**updates)


def _metadata(
    market: datetime,
    knowledge: datetime,
    published: datetime,
) -> dict[str, dict[str, object]]:
    return {
        family: {
            "build_id": str(index) * 64,
            "market_as_of": market.isoformat(),
            "timeframe_market_as_of": (
                {
                    "1m": market.isoformat(),
                    "15m": market.isoformat(),
                    "60m": market.isoformat(),
                    "4h": market.isoformat(),
                }
                if family == "multi_timeframe"
                else {}
            ),
            "knowledge_cutoff": knowledge.isoformat(),
            "published_at": published.isoformat(),
        }
        for index, family in enumerate(medallion_freshness.FAMILIES, start=1)
    }


def _pins() -> dict[str, str]:
    return {family: str(index) * 64 for index, family in enumerate(medallion_freshness.FAMILIES, start=1)}


def test_policy_requires_all_family_limits_and_valid_mode() -> None:
    with pytest.raises(ValueError):
        _policy(mode="permissive")
    with pytest.raises(ValueError):
        _policy(max_market_age_seconds={"spot_features": 180})


def test_policy_hash_changes_when_configured_limits_change() -> None:
    first = _policy()
    second = _policy(
        max_market_age_seconds={
            **first.max_market_age_seconds,
            "spot_features": 240,
        }
    )
    assert medallion_freshness.policy_sha256(first) != medallion_freshness.policy_sha256(second)


def test_assessment_applies_family_and_timeframe_limits() -> None:
    now = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    members = _metadata(
        now - timedelta(seconds=200),
        now - timedelta(seconds=10),
        now - timedelta(seconds=5),
    )
    result = medallion_freshness.evaluate(
        _policy(),
        member_metadata=members,
        member_pins=_pins(),
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("1m", "15m"),
    )
    assert result["families"]["spot_features"]["status"] == "STALE"
    assert result["families"]["multi_timeframe"]["status"] == "STALE"
    assert result["families"]["vrp"]["status"] == "FRESH"
    assert result["all_fresh"] is False
    assert result["publication_allowed"] is True
    assert result["decision_eligibility_asserted"] is False


def test_multi_timeframe_uses_each_timeframes_own_completed_bucket_clock() -> None:
    now = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    metadata = _metadata(now, now, now)
    metadata["multi_timeframe"]["timeframe_market_as_of"] = {
        "1m": (now - timedelta(seconds=200)).isoformat(),
        "15m": (now - timedelta(seconds=200)).isoformat(),
    }
    result = medallion_freshness.evaluate(
        _policy(mode="enforce"),
        member_metadata=metadata,
        member_pins=_pins(),
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("1m", "15m"),
    )
    family = result["families"]["multi_timeframe"]
    assert family["status"] == "STALE"
    assert family["timeframe_market_age_seconds"]["1m"] == 200
    assert family["timeframe_market_age_seconds"]["15m"] == 200
    assert "MULTI_TIMEFRAME_1m_AGE_EXCEEDED" in family["reason"]
    assert "MULTI_TIMEFRAME_15m_AGE_EXCEEDED" not in family["reason"]


def test_daily_family_age_uses_configured_nse_sessions_and_special_sessions() -> None:
    friday = datetime(2026, 11, 27, 10, 0, tzinfo=UTC)
    monday = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    calendar = NSETradingCalendar(
        closed_dates={date(2026, 11, 30)},
        special_sessions=[
            SpecialSession(
                session_date=date(2026, 11, 28),
                open_time=datetime.strptime("09:15", "%H:%M").time(),
                close_time=datetime.strptime("15:30", "%H:%M").time(),
                session_type="SPECIAL",
            )
        ],
    )
    metadata = _metadata(friday, friday, friday)
    result = medallion_freshness.evaluate(
        _policy(),
        member_metadata=metadata,
        member_pins=_pins(),
        market_as_of=monday,
        knowledge_cutoff=monday,
        calendar=calendar,
        timeframes=("15m",),
    )
    # The configured Saturday special session is counted; Monday is closed.
    assert result["families"]["har_rv"]["market_age_sessions"] == 1
    assert result["families"]["institutional_regime"]["knowledge_age_sessions"] == 1


def test_future_and_missing_member_clocks_fail_closed() -> None:
    now = datetime.now(UTC)
    members = _metadata(now, now, now)
    members["spot_features"]["market_as_of"] = (now + timedelta(seconds=1)).isoformat()
    pins = _pins()
    pins.pop("option_chain")
    result = medallion_freshness.evaluate(
        _policy(mode="enforce"),
        member_metadata=members,
        member_pins=pins,
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("15m",),
    )
    assert result["families"]["spot_features"]["status"] == "INVALID"
    assert result["families"]["option_chain"]["status"] == "MISSING"
    assert result["publication_allowed"] is False


def test_fast_family_is_deferred_before_session_open() -> None:
    now = datetime(2026, 12, 2, 2, 0, tzinfo=UTC)
    result = medallion_freshness.evaluate(
        _policy(mode="observe"),
        member_metadata=_metadata(now - timedelta(days=1), now - timedelta(days=1), now - timedelta(days=1)),
        member_pins=_pins(),
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("15m",),
    )
    assert result["families"]["spot_features"]["status"] == "DEFERRED"
    assert result["publication_allowed"] is False


def test_unknown_configured_timeframe_is_invalid() -> None:
    now = datetime.now(UTC)
    result = medallion_freshness.evaluate(
        _policy(mode="enforce"),
        member_metadata=_metadata(now, now, now),
        member_pins=_pins(),
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("30m",),
    )
    assert result["families"]["multi_timeframe"]["status"] == "STALE"
    assert "MULTI_TIMEFRAME_FRESHNESS_LIMIT_MISSING" in result["families"]["multi_timeframe"]["reason"]


def test_four_hour_timeframe_uses_its_own_freshness_limit() -> None:
    now = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    metadata = _metadata(now, now, now)
    metadata["multi_timeframe"]["timeframe_market_as_of"] = {
        "4h": (now - timedelta(hours=48)).isoformat(),
    }
    result = medallion_freshness.evaluate(
        _policy(mode="enforce"),
        member_metadata=metadata,
        member_pins=_pins(),
        market_as_of=now,
        knowledge_cutoff=now,
        calendar=NSETradingCalendar(),
        timeframes=("4h",),
    )
    family = result["families"]["multi_timeframe"]
    assert family["status"] == "FRESH"
    assert family["timeframe_limits_seconds"]["4h"] == 259200
    assert family["timeframe_market_age_seconds"]["4h"] == 172800

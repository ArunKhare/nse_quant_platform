from datetime import UTC, datetime, timedelta

import pytest

from nse_quant.data_platform.analytics_warmup import (
    AnalyticsWarmupPolicy,
    WarmupEvidence,
    WarmupRejected,
    WarmupState,
    evaluate_analytics_warmup,
    validate_warmup_checkpoint,
)


NOW = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)


def policy(*, dependencies: tuple[str, ...] = ()) -> AnalyticsWarmupPolicy:
    return AnalyticsWarmupPolicy(
        policy_id="rv-intraday",
        policy_version="1.0.0",
        analytics_family="realized_volatility",
        minimum_observations=100,
        minimum_window_seconds=3600,
        maximum_age_seconds=60,
        maximum_gap_seconds=120,
        required_dependencies=dependencies,
    )


def evidence(**overrides: object) -> WarmupEvidence:
    values: dict[str, object] = {
        "instrument": "NSE:RELIANCE",
        "timeframe": "1m",
        "observation_count": 120,
        "valid_observation_count": 120,
        "window_start": NOW - timedelta(hours=2),
        "window_end": NOW - timedelta(seconds=5),
        "latest_observation_at": NOW - timedelta(seconds=5),
        "maximum_observed_gap_seconds": 60,
        "source_pins": ("silver:revision:abc123",),
        "dependency_states": {},
        "quality_passed": True,
        "invalidated": False,
    }
    values.update(overrides)
    return WarmupEvidence(**values)  # type: ignore[arg-type]


def test_warmup_ready_without_any_gold_reference() -> None:
    result = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(),
        evaluated_at=NOW,
    )

    assert result.state is WarmupState.READY
    assert result.analytics_ready
    assert result.observation_ready
    assert result.decision_eligible is False
    assert result.checkpoint.decision_eligible is False


def test_source_ready_but_dependency_not_ready() -> None:
    result = evaluate_analytics_warmup(
        policy=policy(dependencies=("native_iv30",)),
        evidence=evidence(dependency_states={"native_iv30": WarmupState.WARMING.value}),
        evaluated_at=NOW,
    )

    assert result.state is WarmupState.READY_OBSERVATION
    assert not result.analytics_ready
    assert "DEPENDENCY_NOT_READY:native_iv30" in result.reasons


def test_cold_and_insufficient_history_states() -> None:
    cold = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(observation_count=0, valid_observation_count=0),
        evaluated_at=NOW,
    )
    warming = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(valid_observation_count=20),
        evaluated_at=NOW,
    )

    assert cold.state is WarmupState.COLD
    assert warming.state is WarmupState.WARMING
    assert "INSUFFICIENT_VALID_OBSERVATIONS" in warming.reasons


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"quality_passed": False}, "SOURCE_QUALITY_GATE_FAILED"),
        ({"maximum_observed_gap_seconds": 121}, "SOURCE_COVERAGE_GAP_EXCEEDS_POLICY"),
        ({"latest_observation_at": NOW - timedelta(minutes=2)}, "SOURCE_EVIDENCE_STALE"),
        ({"source_pins": ()}, "EXACT_SOURCE_PINS_REQUIRED"),
    ],
)
def test_quality_freshness_coverage_and_pins_fail_closed(
    overrides: dict[str, object], reason: str
) -> None:
    result = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(**overrides),
        evaluated_at=NOW,
    )

    assert result.state is WarmupState.DEGRADED
    assert reason in result.reasons
    assert result.decision_eligible is False


def test_invalidated_source_invalidates_warmup() -> None:
    result = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(invalidated=True),
        evaluated_at=NOW,
    )

    assert result.state is WarmupState.INVALIDATED


def test_checkpoint_is_bound_to_policy_and_exact_source_pins() -> None:
    result = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(),
        evaluated_at=NOW,
    )

    validate_warmup_checkpoint(
        result.checkpoint,
        expected_policy_sha256=result.policy_sha256,
        expected_source_pins=("silver:revision:abc123",),
    )
    with pytest.raises(WarmupRejected, match="POLICY_MISMATCH"):
        validate_warmup_checkpoint(
            result.checkpoint,
            expected_policy_sha256="0" * 64,
            expected_source_pins=("silver:revision:abc123",),
        )
    with pytest.raises(WarmupRejected, match="SOURCE_PINS_MISMATCH"):
        validate_warmup_checkpoint(
            result.checkpoint,
            expected_policy_sha256=result.policy_sha256,
            expected_source_pins=("silver:revision:changed",),
        )


def test_future_source_window_is_degraded() -> None:
    result = evaluate_analytics_warmup(
        policy=policy(),
        evidence=evidence(window_end=NOW + timedelta(seconds=1)),
        evaluated_at=NOW,
    )

    assert result.state is WarmupState.DEGRADED
    assert "SOURCE_WINDOW_CLOCK_INVALID" in result.reasons

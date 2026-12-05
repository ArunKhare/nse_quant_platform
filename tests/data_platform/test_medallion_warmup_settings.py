"""Validation tests for explicit, fail-closed Medallion warmup configuration."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import (
    MedallionSettings,
    MedallionWarmupInstrumentSettings,
    MedallionWarmupPolicySettings,
    MedallionWarmupSettings,
)


def _rv_policy() -> dict[str, object]:
    return {
        "policy_id": "har-rv-nse-equity",
        "policy_version": "1.0.0",
        "analytics_family": "realized_volatility",
        "timeframe": "1d",
        "minimum_observations": 274,
        "minimum_window_seconds": 20_000_000,
        "maximum_age_seconds": 86_400,
        "maximum_gap_seconds": 172_800,
    }


def _mtf_policy(timeframe: str = "60m", minimum_observations: int = 61) -> dict[str, object]:
    return {
        "policy_id": f"mtf-{timeframe}",
        "policy_version": "1.0.0",
        "analytics_family": "multi_timeframe_trend",
        "timeframe": timeframe,
        "minimum_observations": minimum_observations,
        "minimum_window_seconds": 3_600,
        "maximum_age_seconds": 7_200,
        "maximum_gap_seconds": 0,
    }


def test_warmup_configuration_is_disabled_and_empty_by_default() -> None:
    settings = MedallionWarmupSettings()

    assert settings.enabled is False
    assert settings.instruments == []
    assert settings.policies == []


def test_enabled_warmup_requires_versioned_policies_not_a_manual_instrument_list() -> None:
    with pytest.raises(ValidationError, match="requires a non-empty versioned policy registry"):
        MedallionWarmupSettings(enabled=True)


def test_dynamic_warmup_scope_accepts_versioned_policies_without_instrument_list() -> None:
    settings = MedallionWarmupSettings(enabled=True, policies=[_rv_policy(), _mtf_policy()])

    assert settings.enabled is True
    assert settings.instruments == []
    assert {policy.timeframe for policy in settings.policies} == {"1d", "60m"}


@pytest.mark.parametrize(
    ("symbol", "token"),
    [
        (" nifty", 256265),
        ("NIFTY 50", 256265),
        ("nifty", 256265),
        ("NIFTY", 0),
    ],
)
def test_instrument_scope_rejects_noncanonical_identity(symbol: str, token: int) -> None:
    with pytest.raises(ValidationError):
        MedallionWarmupInstrumentSettings(symbol=symbol, instrument_token=token)


def test_instrument_scope_rejects_duplicate_symbols_and_tokens() -> None:
    with pytest.raises(ValidationError, match="duplicate symbols"):
        MedallionWarmupSettings(
            instruments=[
                {"symbol": "NIFTY", "instrument_token": 256265},
                {"symbol": "NIFTY", "instrument_token": 999999},
            ]
        )

    with pytest.raises(ValidationError, match="duplicate instrument tokens"):
        MedallionWarmupSettings(
            instruments=[
                {"symbol": "NIFTY", "instrument_token": 256265},
                {"symbol": "BANKNIFTY", "instrument_token": 256265},
            ]
        )


@pytest.mark.parametrize(
    "policy",
    [
        {**_rv_policy(), "timeframe": "60m"},
        {**_rv_policy(), "minimum_observations": 273},
        {**_mtf_policy("15m", 16), "minimum_observations": 15},
        {**_mtf_policy("4h", 16), "minimum_observations": 15},
        {**_mtf_policy("5m", 100)},
        {**_mtf_policy(), "analytics_family": "unknown"},
    ],
)
def test_policy_rejects_unsupported_or_insufficient_family_scope(policy: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        MedallionWarmupPolicySettings(**policy)


def test_policy_registry_rejects_duplicate_family_timeframe_and_policy_id() -> None:
    policy = _mtf_policy()
    duplicate_scope = {**policy, "policy_id": "another-id"}
    with pytest.raises(ValidationError, match="family/timeframe policy scopes"):
        MedallionWarmupSettings(policies=[policy, duplicate_scope])

    duplicate_id = {**_rv_policy(), "policy_id": policy["policy_id"]}
    with pytest.raises(ValidationError, match="policy_id values must be unique"):
        MedallionWarmupSettings(policies=[policy, duplicate_id])


def test_enabled_warmup_requires_medallion_bronze_and_silver() -> None:
    with pytest.raises(ValidationError, match="requires Medallion, Bronze, and Silver"):
        MedallionSettings(
            bronze={"enabled": False},
            warmup={
                "enabled": True,
                "policies": [_rv_policy()],
            },
        )


def test_policy_rejects_duplicate_dependencies() -> None:
    with pytest.raises(ValidationError, match="must not contain duplicates"):
        MedallionWarmupPolicySettings(**{**_mtf_policy(), "required_dependencies": ["calendar", "calendar"]})


def test_warmup_batch_limit_is_bounded_to_registry_selector_capacity() -> None:
    with pytest.raises(ValidationError):
        MedallionWarmupSettings(max_instruments_per_cycle=1001)


def test_four_hour_mtf_policy_is_accepted_with_sixteen_completed_buckets() -> None:
    policy = MedallionWarmupPolicySettings(**_mtf_policy("4h", 16))

    assert policy.timeframe == "4h"
    assert policy.minimum_observations == 16

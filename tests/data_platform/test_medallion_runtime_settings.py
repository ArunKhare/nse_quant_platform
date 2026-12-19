from pathlib import Path

import pytest

import nse_quant.data_platform.runtime_settings as runtime_settings
from nse_quant.core.settings import (
    load_settings,
)
from nse_quant.data_platform.runtime_settings import (
    execution_mode,
    expansion_underlyings,
    governance_retention_days,
    layer_root_path,
    live_execution_enabled,
    medallion_enabled,
    medallion_root_path,
)


def test_medallion_settings_load_from_yaml(monkeypatch):
    monkeypatch.delenv("TRADING_DATA_ROOT", raising=False)
    settings = load_settings()

    assert settings.medallion.enabled is True
    assert settings.medallion.root_path == Path("data/medallion")
    assert settings.medallion.bronze.root_path == Path("data/medallion/bronze")
    assert settings.medallion.silver.root_path == Path("data/medallion/silver")
    assert settings.medallion.gold.root_path == Path("data/medallion/gold")


def test_runtime_accessors_use_medallion_settings(monkeypatch):
    monkeypatch.delenv("TRADING_DATA_ROOT", raising=False)
    monkeypatch.setattr(runtime_settings, "get_settings", lambda: load_settings())

    assert medallion_enabled() is True
    assert medallion_root_path() == Path("data/medallion")
    assert layer_root_path("bronze") == Path("data/medallion/bronze")
    assert layer_root_path("silver") == Path("data/medallion/silver")
    assert layer_root_path("gold") == Path("data/medallion/gold")
    assert governance_retention_days() == 365
    assert execution_mode() == "paper"
    assert live_execution_enabled() is False
    assert expansion_underlyings() == ["NIFTY"]


@pytest.mark.parametrize(
    "execution",
    [
        {"mode": "live", "live_enabled": False},
        {"mode": "live", "live_enabled": True},
        {"mode": "paper", "live_enabled": True},
    ],
)
def test_invalid_live_medallion_execution_is_rejected(execution):
    from nse_quant.core.settings import MedallionExecutionSettings, MedallionSettings

    with pytest.raises(ValueError, match="Live Medallion execution is prohibited"):
        MedallionSettings(execution=MedallionExecutionSettings(**execution))


def test_medallion_evidence_policy_defaults_and_rejects_incomplete_roles() -> None:
    from nse_quant.core.settings import MedallionEvidencePolicySettings

    policy = load_settings().medallion.evidence_policy
    assert policy.enabled is True
    assert policy.family_roles["vrp"] == "hard_gate"
    assert policy.family_roles["har_rv"] == "observation"

    with pytest.raises(ValueError, match="must assign one supported role"):
        MedallionEvidencePolicySettings(family_roles={"spot_features": "hard_gate"})
    with pytest.raises(ValueError):
        MedallionEvidencePolicySettings(
            family_roles={
                "spot_features": ["hard_gate"],
                "multi_timeframe": "confirmation",
                "har_rv": "observation",
                "vrp": "hard_gate",
                "institutional_regime": "hard_gate",
                "option_chain": "observation",
            }
        )


def test_decision_context_relay_retention_defaults_to_disabled_and_is_configurable():
    from nse_quant.core.settings import MedallionDecisionContextRelayRetentionSettings

    settings = load_settings()
    policy = settings.medallion.decision_context_relay_retention
    assert policy.enabled is False
    assert policy.hot_retention_days == 30
    assert policy.max_events_per_cycle == 100
    assert policy.interval_seconds == 3600

    enabled = MedallionDecisionContextRelayRetentionSettings(
        enabled=True,
        hot_retention_days=45,
        max_events_per_cycle=25,
        interval_seconds=900,
    )
    assert enabled.enabled is True
    assert enabled.hot_retention_days == 45
    assert enabled.max_events_per_cycle == 25
    assert enabled.interval_seconds == 900


@pytest.mark.parametrize(
    "values",
    [
        {"hot_retention_days": 0},
        {"max_events_per_cycle": 0},
        {"max_events_per_cycle": 1001},
    ],
)
def test_invalid_decision_context_relay_retention_settings_are_rejected(values):
    from nse_quant.core.settings import MedallionDecisionContextRelayRetentionSettings

    with pytest.raises(ValueError):
        MedallionDecisionContextRelayRetentionSettings(**values)

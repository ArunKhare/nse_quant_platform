"""Governed Medallion historical/live DuckDB resource budgets."""

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import MedallionResourceSettings


def test_default_medallion_resource_budgets_match_platform_policy() -> None:
    settings = MedallionResourceSettings()

    assert settings.machine_budget_limit == "16GB"
    assert settings.historical.memory_limit == "12GB"
    assert settings.historical.source_memory_limit == "2GB"
    assert settings.historical.target_memory_limit == "10GB"
    assert settings.live.memory_limit == "4GB"
    assert settings.live.market_data_memory_limit == "2GB"
    assert settings.live.medallion_memory_limit == "2GB"


def test_medallion_resource_budgets_cannot_exceed_machine_budget() -> None:
    with pytest.raises(ValidationError, match="exceed medallion.resources.machine_budget_limit"):
        MedallionResourceSettings.model_validate(
            {
                "machine_budget_limit": "15GB",
                "historical": {"memory_limit": "12GB", "source_memory_limit": "2GB"},
                "live": {"memory_limit": "4GB"},
            }
        )


def test_historical_source_connection_must_fit_inside_historical_budget() -> None:
    with pytest.raises(ValidationError, match="smaller than the aggregate historical budget"):
        MedallionResourceSettings.model_validate(
            {
                "historical": {"memory_limit": "2GB", "source_memory_limit": "2GB"},
            }
        )


def test_memory_limits_require_explicit_positive_units() -> None:
    with pytest.raises(ValidationError, match="positive integer MB or GB"):
        MedallionResourceSettings.model_validate(
            {"live": {"memory_limit": "4096"}}
        )


def test_live_store_allocations_cannot_exceed_live_budget() -> None:
    with pytest.raises(ValidationError, match="exceed the aggregate live budget"):
        MedallionResourceSettings.model_validate(
            {
                "live": {
                    "memory_limit": "4GB",
                    "market_data_memory_limit": "3GB",
                    "medallion_memory_limit": "2GB",
                }
            }
        )

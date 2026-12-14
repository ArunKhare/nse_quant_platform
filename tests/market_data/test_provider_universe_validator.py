"""Fail-closed tests for the read-only provider-universe preflight."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from scripts import validate_provider_universe as validator


class _Provider:
    provider_id = "fixture"

    def __init__(self, resolved: dict[str, int], future_token: int) -> None:
        self._resolved = resolved
        self._future_token = future_token

    def resolve_configured_universe(self) -> dict[str, int]:
        return self._resolved

    def resolve_configured_futures(self) -> tuple[dict[str, int], dict[str, str], dict[str, str]]:
        return (
            {"NIFTY": self._future_token},
            {"BANKNIFTY": "NO_LISTED_UNEXPIRED_FUTURE", "RELIANCE": "NO_LISTED_UNEXPIRED_FUTURE"},
            {},
        )


@pytest.fixture
def configured_settings() -> Any:
    return SimpleNamespace(
        market_data=SimpleNamespace(
            index_symbols=("NIFTY", "BANKNIFTY"),
            equity=("RELIANCE",),
            default_symbol="NIFTY",
        )
    )


def _install(
    monkeypatch: pytest.MonkeyPatch,
    settings: Any,
    provider: _Provider,
) -> None:
    monkeypatch.setattr(validator, "get_settings", lambda: settings)
    monkeypatch.setattr(
        validator,
        "KiteMarketDataProvider",
        lambda _kite: provider,
    )


def test_provider_universe_preflight_passes_only_for_exact_complete_coverage(
    monkeypatch: pytest.MonkeyPatch,
    configured_settings: Any,
) -> None:
    _install(
        monkeypatch,
        configured_settings,
        _Provider({"NIFTY": 1, "BANKNIFTY": 2, "RELIANCE": 3}, 101),
    )

    result = validator.validate_universe(kite=object())

    assert result["status"] == "PASS"
    assert result["failures"] == []
    assert result["canonical_instrument_count"] == 3
    assert result["resolved_instrument_count"] == 3
    assert result["instrument_tokens_unique"] is True
    assert result["futures_resolved_count"] == 1
    assert result["futures_unsupported_count"] == 2
    assert result["futures_resolution_failures"] == {}
    checks = result["checks"]
    assert isinstance(checks, dict)
    assert checks["futures_capability_classified_for_every_symbol"] is True
    assert result["decision_eligible"] is False
    assert result["trading_authority"] is False


@pytest.mark.parametrize(
    ("resolved", "future_token", "expected_failures"),
    [
        ({"NIFTY": 1, "RELIANCE": 3}, 101, {"configured_symbols_exactly_resolved", "all_indices_resolved"}),
        ({"NIFTY": 1, "BANKNIFTY": 1, "RELIANCE": 3}, 101, {"spot_tokens_unique"}),
        ({"NIFTY": 1, "BANKNIFTY": 2, "RELIANCE": 3, "EXTRA": 4}, 101, {"configured_symbols_exactly_resolved"}),
        ({"NIFTY": 1, "BANKNIFTY": 2, "RELIANCE": 3}, 0, {"future_tokens_positive", "future_tokens_unique"}),
        ({"NIFTY": 1, "BANKNIFTY": 2, "RELIANCE": True}, 101, {"spot_tokens_positive", "spot_tokens_unique"}),
    ],
)
def test_provider_universe_preflight_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    configured_settings: Any,
    resolved: dict[str, int],
    future_token: int,
    expected_failures: set[str],
) -> None:
    _install(monkeypatch, configured_settings, _Provider(resolved, future_token))

    result = validator.validate_universe(kite=object())

    assert result["status"] == "FAIL"
    failures = result["failures"]
    assert isinstance(failures, list)
    assert expected_failures.issubset(set(failures))
    assert result["decision_eligible"] is False
    assert result["trading_authority"] is False

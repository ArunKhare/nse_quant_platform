"""Validate configured canonical instruments against the selected Kite instrument master.

This is a read-only pre-session check. It does not start subscriptions, capture data,
write Bronze, or grant decision/trading eligibility.
"""
from __future__ import annotations

import argparse
import json
from typing import Any

from nse_quant.core.settings import get_settings
from nse_quant.integrations.kite_auth import get_authenticated_kite
from nse_quant.market_data.kite_provider import KiteMarketDataProvider


def validate_universe(kite: Any | None = None) -> dict[str, object]:
    """Return PASS only when every configured spot and the required future resolve."""
    settings = get_settings()
    provider = KiteMarketDataProvider(kite or get_authenticated_kite())
    resolved = provider.resolve_configured_universe()
    future_token = provider.resolve_nearest_future_token(settings.market_data.default_symbol)

    indices = tuple(settings.market_data.index_symbols)
    equities = tuple(settings.market_data.equity)
    expected_symbols = set(indices) | set(equities)
    resolved_symbols = set(resolved)
    tokens = tuple(resolved.values())
    valid_tokens = all(type(token) is int and token > 0 for token in tokens)
    unique_tokens = valid_tokens and len(set(tokens)) == len(tokens)
    future_resolved = type(future_token) is int and future_token > 0
    checks = {
        "configured_symbols_exactly_resolved": resolved_symbols == expected_symbols,
        "all_indices_resolved": all(symbol in resolved for symbol in indices),
        "all_equities_resolved": all(symbol in resolved for symbol in equities),
        "spot_tokens_positive": valid_tokens,
        "spot_tokens_unique": unique_tokens,
        "nearest_future_resolved": future_resolved,
    }
    failures = [name for name, passed in checks.items() if not passed]

    return {
        "status": "PASS" if not failures else "FAIL",
        "provider_id": provider.provider_id,
        "canonical_index_count": len(indices),
        "resolved_index_count": sum(symbol in resolved for symbol in indices),
        "canonical_equity_count": len(equities),
        "resolved_equity_count": sum(symbol in resolved for symbol in equities),
        "canonical_instrument_count": len(expected_symbols),
        "resolved_instrument_count": len(resolved),
        "instrument_tokens_unique": unique_tokens,
        "nearest_future_token": future_token if future_resolved else None,
        "nearest_future_resolved": future_resolved,
        "checks": checks,
        "failures": failures,
        "resolved_symbols": sorted(resolved_symbols),
        "decision_eligible": False,
        "trading_authority": False,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        result = validate_universe()
    except Exception as exc:  # noqa: BLE001
        result = {
            "status": "FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
            "decision_eligible": False,
            "trading_authority": False,
        }
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

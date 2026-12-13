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
    settings = get_settings()
    provider = KiteMarketDataProvider(kite or get_authenticated_kite())
    resolved = provider.resolve_configured_universe()
    future_token = provider.resolve_nearest_future_token(settings.market_data.default_symbol)
    indices = tuple(settings.market_data.index_symbols)
    equities = tuple(settings.market_data.equity)
    return {
        "status": "PASS",
        "provider_id": provider.provider_id,
        "canonical_index_count": len(indices),
        "resolved_index_count": sum(symbol in resolved for symbol in indices),
        "canonical_equity_count": len(equities),
        "resolved_equity_count": sum(symbol in resolved for symbol in equities),
        "resolved_instrument_count": len(resolved),
        "instrument_tokens_unique": len(set(resolved.values())) == len(resolved),
        "default_underlying": settings.market_data.default_symbol,
        "nearest_future_token": future_token,
        "nearest_future_resolved": future_token > 0,
        "resolved_symbols": sorted(resolved),
        "decision_eligible": False,
        "trading_authority": False,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        result = validate_universe()
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({
            "status": "FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
            "decision_eligible": False,
            "trading_authority": False,
        }, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

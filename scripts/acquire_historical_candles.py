"""Run the bounded, resumable historical-candle acquisition pool."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.data_platform import json_codec
from nse_quant.data_platform.historical_acquisition import acquire_historical_candles
from nse_quant.integrations.kite_auth import get_authenticated_kite
from nse_quant.market_data.kite_provider import KiteMarketDataProvider
from nse_quant.market_data.provider_registry import MarketDataProviderRegistry


def _parse_exchange_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=IST) if parsed.tzinfo is None else parsed.astimezone(IST)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Acquire historical candles into Medallion Bronze journals.")
    parser.add_argument("--provider", action="append", default=["kite"], help="Registered provider ID; repeatable")
    parser.add_argument("--symbol", action="append", required=True, help="NSE symbol; repeatable")
    parser.add_argument("--intervals", default="1m", help="Comma-separated canonical intervals: 1m,day")
    parser.add_argument("--from", dest="from_dt", required=True, help="Inclusive ISO datetime")
    parser.add_argument("--to-exclusive", required=True, help="Exclusive ISO datetime")
    parser.add_argument("--checkpoint", type=Path, default=None, help="Checkpoint JSON path")
    args = parser.parse_args(argv)
    settings = get_settings()
    if not (settings.medallion.enabled and settings.medallion.bronze.enabled):
        raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_REQUIRES_MEDALLION_BRONZE_ENABLED")
    kite = get_authenticated_kite()
    registry = MarketDataProviderRegistry()
    # This branch currently ships one HistoricalCandleProvider adapter.
    registry.register(KiteMarketDataProvider(kite, underlying="NIFTY"))
    result = acquire_historical_candles(
        registry=registry,
        provider_ids=args.provider,
        symbols=args.symbol,
        intervals=[value.strip() for value in args.intervals.split(",") if value.strip()],
        start=_parse_exchange_datetime(args.from_dt),
        end=_parse_exchange_datetime(args.to_exclusive),
        checkpoint_path=args.checkpoint,
    )
    print(json_codec.dumps_pretty(result, indent=None, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

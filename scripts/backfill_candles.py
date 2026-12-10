"""Backfill explicit historical candle ranges in Kite-sized chunks.

Explicit  start-to-end datetimerange
  -> chunk into Kite limits
  -> download candles
  -> write candles to spot_candles

Aspect	            backfill_candles.py
Trigger	            Explicit requested range
Checks existing data	No
Downloads	        Entire requested range
Time window	        User-supplied start/end datetimes
Chunking	        Kite-sized multi-day chunks
Holiday handling	Downloads whatever Kite returns
Idempotency	        Uses INSERT OR REPLACE


python scripts/backfill_candles.py --symbol NIFTY --interval 1m --from 2026-10-29 --to 2026-10-31
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta

from nse_quant.core.settings import get_settings
from nse_quant.integrations.kite_session import get_cached_kite
from nse_quant.market_data.kite_provider import KiteMarketDataProvider
from nse_quant.market_data.provider_registry import (
    HistoricalCandleProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)
from nse_quant.persistence.duckdb_store import DuckDBStore


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill NSE spot candles in Kite request chunks")

    parser.add_argument("--symbol", required=True)
    parser.add_argument("--interval", required=True)
    parser.add_argument("--from", dest="from_dt", required=True)
    parser.add_argument("--to", dest="to_dt", required=True)

    return parser.parse_args()


def parse_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value)


def chunk_bounds(
    start: datetime,
    end: datetime,
    max_days: int,
) -> list[tuple[datetime, datetime]]:
    if end <= start or type(max_days) is not int or max_days <= 0:
        raise ValueError("historical backfill range and chunk size must be positive")

    chunks: list[tuple[datetime, datetime]] = []
    cursor = start
    end_exclusive = end + timedelta(microseconds=1)
    step = timedelta(days=max_days)

    while cursor < end_exclusive:
        chunk_end_exclusive = min(cursor + step, end_exclusive)
        chunks.append((cursor, chunk_end_exclusive - timedelta(microseconds=1)))
        cursor = chunk_end_exclusive

    return chunks


def main() -> int:
    args = parse_args()
    settings = get_settings()

    interval = args.interval
    if interval not in settings.market_data.candle_intervals:
        raise ValueError(f"Unsupported interval: {interval!r}")

    max_days = (
        settings.market_data.kite.historical_day_chunk_days
        if interval == "day"
        else settings.market_data.kite.historical_1m_chunk_days
    )

    start_dt = parse_datetime(args.from_dt)
    end_dt = parse_datetime(args.to_dt)

    kite = get_cached_kite(settings=settings)
    candidate = KiteMarketDataProvider(kite=kite, underlying=args.symbol)
    asset_class = "index" if args.symbol in set(settings.market_data.index_symbols) else "equity"
    registry = MarketDataProviderRegistry()
    registry.register(candidate)
    provider = select_provider_for_requests(
        registry,
        "kite",
        (ProviderRequest(asset_class, "historical_ohlcv", "historical", interval),),
    )
    if not isinstance(provider, HistoricalCandleProvider):
        raise TypeError("selected_provider_does_not_implement_historical_candle_contract")
    store = DuckDBStore()

    instrument_token = provider.resolve_spot_instrument_token(args.symbol)
    print(f"{args.symbol}: instrument_token={instrument_token}")

    try:
        for chunk_start, chunk_end in chunk_bounds(
            start_dt,
            end_dt,
            max_days,
        ):
            candles = provider.get_historical_candles(
                symbol=args.symbol,
                interval=interval,
                from_dt=chunk_start,
                to_dt=chunk_end,
            )

            rows = store.write_spot_candles(
                candles=candles,
                symbol=args.symbol,
                instrument_token=instrument_token,
                interval=interval,
            )

            print(
                f"{args.symbol} {interval} "
                f"{chunk_start.isoformat()} -> {chunk_end.isoformat()}: "
                f"fetched={len(candles)} persisted={rows}"
            )
    finally:
        store.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

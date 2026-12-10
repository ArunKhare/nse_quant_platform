"""Compatibility CLI for multi-symbol Kite candle imports into Medallion Bronze.

This command no longer writes legacy DuckDBStore tables. Each symbol/interval
is captured as an audited Bronze journal session for the Medallion owner.
"""
from __future__ import annotations

import argparse
from datetime import datetime

from nse_quant.core.settings import get_settings
from scripts.capture_historical_candles import capture_historical_candles


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Capture historical NSE spot candles into Medallion Bronze"
    )
    parser.add_argument(
        "--symbol", action="append", default=None,
        help="Underlying symbol; repeat for multiple symbols",
    )
    parser.add_argument(
        "--intervals", default="1m,day",
        help="Comma-separated provider-native intervals: 1m,day",
    )
    parser.add_argument("--from", dest="from_dt", required=True, help="Start datetime in ISO format")
    parser.add_argument("--to", dest="to_dt", required=True, help="End datetime in ISO format")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    settings = get_settings()
    symbols = args.symbol or [settings.market_data.default_symbol]
    intervals = [value.strip() for value in args.intervals.split(",") if value.strip()]
    results = capture_historical_candles(
        symbols=symbols,
        intervals=intervals,
        start=datetime.fromisoformat(args.from_dt),
        end=datetime.fromisoformat(args.to_dt),
    )
    for result in results:
        print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

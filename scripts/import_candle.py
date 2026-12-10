"""Compatibility CLI for multi-symbol Kite candle imports into Medallion Bronze.

This command no longer writes legacy DuckDBStore tables. Each symbol/interval
is captured as an audited Bronze journal session for the Medallion owner.
"""

from __future__ import annotations

import argparse
from importlib import import_module

from nse_quant.core.settings import get_settings


def _load_capture_module():
    try:
        return import_module("scripts.capture_historical_candles")
    except ModuleNotFoundError as exc:
        if exc.name not in {"scripts", "scripts.capture_historical_candles"}:
            raise
        return import_module("capture_historical_candles")


_capture_module = _load_capture_module()
_exchange_datetime = _capture_module._exchange_datetime
capture_historical_candles = _capture_module.capture_historical_candles


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Capture historical NSE spot candles into Medallion Bronze")
    parser.add_argument(
        "--symbol",
        action="append",
        default=None,
        help="Underlying symbol; repeat for multiple symbols",
    )
    parser.add_argument(
        "--intervals",
        default="1m,day",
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
        start=_exchange_datetime(args.from_dt),
        end=_exchange_datetime(args.to_dt, end_of_day=True),
    )
    for result in results:
        print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

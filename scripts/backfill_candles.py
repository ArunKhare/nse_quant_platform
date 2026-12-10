"""Compatibility CLI for explicit Kite candle backfills into Medallion Bronze.

The former direct DuckDBStore writer has been retired. New captures are journaled
under the governed Bronze root and normalized by the Medallion capture consumer.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta

from importlib import import_module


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
    parser = argparse.ArgumentParser(
        description="Capture NSE spot candles into the Medallion Bronze journal"
    )
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--interval", required=True, choices=("1m", "day"))
    parser.add_argument("--from", dest="from_dt", required=True)
    parser.add_argument("--to", dest="to_dt", required=True)
    return parser.parse_args()


def chunk_bounds(
    start: datetime,
    end: datetime,
    max_days: int,
) -> list[tuple[datetime, datetime]]:
    """Retained for callers/tests; return inclusive, adjacent, non-overlapping windows."""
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
    results = capture_historical_candles(
        symbols=[args.symbol],
        intervals=[args.interval],
        start=_exchange_datetime(args.from_dt),
        end=_exchange_datetime(args.to_dt, end_of_day=True),
    )
    for result in results:
        print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

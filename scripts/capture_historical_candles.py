"""Capture provider-native Kite 1m and daily history into the Medallion Bronze journal.

This is the supported historical backfill path. It never writes legacy spot_candles
or DuckDBStore tables; the Medallion capture consumer owns Bronze-to-Silver ingestion.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Sequence
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.data_platform import json_codec
from nse_quant.data_platform.code_revision import resolve_code_revision
from nse_quant.data_platform.historical_candle_capture import (
    ProviderCandleCaptureSession,
    iter_historical_candle_ranges,
)
from nse_quant.integrations.kite_auth import get_authenticated_kite
from nse_quant.market_data.kite_provider import KiteMarketDataProvider
from nse_quant.market_data.provider_registry import (
    HistoricalCandleProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)


def _exchange_datetime(value: str, *, end_of_day: bool = False) -> datetime:
    parsed = datetime.fromisoformat(value)
    if len(value) == 10 and end_of_day:
        parsed = parsed.replace(hour=23, minute=59, second=59, microsecond=999999)
    return parsed.replace(tzinfo=IST) if parsed.tzinfo is None else parsed.astimezone(IST)


def capture_historical_candles(
    *,
    symbols: Sequence[str],
    intervals: Sequence[str],
    start: datetime,
    end: datetime,
    kite: Any | None = None,
) -> list[dict[str, object]]:
    """Capture inclusive [start, end] history into one sealed session per symbol/interval."""
    settings = get_settings()
    if not (settings.medallion.enabled and settings.medallion.bronze.enabled):
        raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_REQUIRES_MEDALLION_BRONZE_ENABLED")
    if (
        start.tzinfo is None
        or start.utcoffset() is None
        or end.tzinfo is None
        or end.utcoffset() is None
        or end < start
    ):
        raise ValueError("HISTORICAL_CANDLE_DATE_RANGE_INVALID")
    selected_symbols = tuple(dict.fromkeys(symbol.strip().upper() for symbol in symbols))
    selected_intervals = tuple(dict.fromkeys(interval.strip() for interval in intervals))
    if not selected_symbols or any(not symbol for symbol in selected_symbols):
        raise ValueError("HISTORICAL_CANDLE_SYMBOLS_REQUIRED")
    if not selected_intervals or any(interval not in {"1m", "day"} for interval in selected_intervals):
        raise ValueError("HISTORICAL_CANDLE_INTERVALS_MUST_BE_1M_OR_DAY")

    authenticated_kite = kite or get_authenticated_kite()
    journal_root = Path(settings.medallion.bronze.root_path) / "journals"
    revision = resolve_code_revision()
    results: list[dict[str, object]] = []
    end_exclusive = end + timedelta(microseconds=1)

    for symbol in selected_symbols:
        for interval in selected_intervals:
            if interval == "day":
                local_now = datetime.now(IST)
                end_date = end.astimezone(IST).date()
                if end_date > local_now.date():
                    raise ValueError("HISTORICAL_DAILY_CANDLE_FUTURE_END_DATE")
                if end_date == local_now.date() and local_now.time() < time(16, 0):
                    raise RuntimeError("HISTORICAL_DAILY_CANDLE_CAPTURE_BEFORE_CLOSE")
            provider_candidate = KiteMarketDataProvider(authenticated_kite, underlying=symbol)
            asset_class = "index" if symbol in set(settings.market_data.index_symbols) else "equity"
            registry = MarketDataProviderRegistry()
            registry.register(provider_candidate)
            provider = select_provider_for_requests(
                registry,
                "kite",
                (ProviderRequest(asset_class, "historical_ohlcv", "historical", interval),),
            )
            if not isinstance(provider, HistoricalCandleProvider):
                raise TypeError("selected_provider_does_not_implement_historical_candle_contract")
            token = provider.resolve_spot_instrument_token(symbol)
            max_days = (
                settings.market_data.kite.historical_day_chunk_days
                if interval == "day"
                else settings.market_data.kite.historical_1m_chunk_days
            )
            session: ProviderCandleCaptureSession | None = None
            submitted = 0
            try:
                for chunk_start, chunk_end in iter_historical_candle_ranges(start, end_exclusive, max_days=max_days):
                    candles = provider.get_historical_candles(
                        symbol=symbol,
                        interval=interval,
                        from_dt=chunk_start,
                        to_dt=chunk_end - timedelta(microseconds=1),
                    )
                    if not candles:
                        continue
                    if any(
                        candle.get("symbol") != symbol
                        or candle.get("interval") != interval
                        or candle.get("instrument_token") != token
                        for candle in candles
                    ):
                        raise ValueError("HISTORICAL_CANDLE_PROVIDER_IDENTITY_MISMATCH")
                    if session is None:
                        session_id = f"historical-candles-{uuid.uuid4().hex}"
                        chunk_key = "historical_day_chunk_days" if interval == "day" else "historical_1m_chunk_days"
                        session = ProviderCandleCaptureSession(
                            journal_root=journal_root,
                            session_id=session_id,
                            actor_id="historical_candle_backfill",
                            code_revision=revision,
                            interval=interval,
                            acquisition_config={
                                "historical_request_min_interval_seconds": (
                                    settings.market_data.kite.historical_request_min_interval_seconds
                                ),
                                chunk_key: max_days,
                                "max_in_flight_requests": (settings.market_data.acquisition.max_in_flight_requests),
                            },
                        )
                    submitted += session.submit_candles(candles, symbol=symbol, instrument_token=token)
                if session is None:
                    results.append(
                        {
                            "status": "EMPTY",
                            "symbol": symbol,
                            "interval": interval,
                            "submitted": 0,
                            "durable": 0,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                if not session.close(clean=True):
                    raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_NOT_DURABLE")
                results.append(
                    {
                        "status": "CLOSED",
                        "symbol": symbol,
                        "interval": interval,
                        "session_id": session.session_id,
                        "submitted": submitted,
                        "durable": session.durable_count,
                        "audit_job_id": session.job_id,
                        "next_step": "medallion_capture_consumer",
                        "decision_eligibility_asserted": False,
                    }
                )
            except BaseException:
                if session is not None and not session._closed:
                    session.close(clean=False)
                raise
    return results


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Capture Kite 1m/daily historical candles into Medallion Bronze.")
    parser.add_argument("--symbol", action="append", required=True, help="NSE symbol; repeatable")
    parser.add_argument("--intervals", default="1m", help="Comma-separated: 1m,day")
    parser.add_argument("--from", dest="from_dt", required=True, help="Inclusive ISO datetime")
    parser.add_argument("--to", dest="to_dt", required=True, help="Inclusive ISO datetime")
    args = parser.parse_args(argv)
    intervals = [value.strip() for value in args.intervals.split(",") if value.strip()]
    results = capture_historical_candles(
        symbols=args.symbol,
        intervals=intervals,
        start=_exchange_datetime(args.from_dt),
        end=_exchange_datetime(args.to_dt, end_of_day=True),
    )
    print(json_codec.dumps_pretty(results, indent=None, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

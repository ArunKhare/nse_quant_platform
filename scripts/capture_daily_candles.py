"""Scheduled provider capture of completed NSE daily candles into Medallion Bronze.

Run after the NSE cash-market close. The Medallion capture consumer remains the
sole writer of the unified Bronze/Silver owner database.
"""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.data_platform.historical_candle_capture import (
    ProviderCandleCaptureSession,
    iter_historical_candle_ranges,
)
from nse_quant.integrations.kite_auth import get_authenticated_kite
from nse_quant.market_data.kite_provider import KiteMarketDataProvider
from nse_quant.data_platform.live_option_stream_bronze import resolve_code_revision


def _parse_date(value: str, *, field: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"{field} must use YYYY-MM-DD") from exc


def _capture_range(
    provider: KiteMarketDataProvider,
    *,
    symbol: str,
    start_date: date,
    end_date: date,
    capture: ProviderCandleCaptureSession,
    max_request_days: int = 90,
) -> int:
    """Fetch inclusive daily dates in bounded, non-overlapping REST windows."""
    start = datetime.combine(start_date, time.min, tzinfo=IST)
    end_exclusive = datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=IST)
    submitted = 0
    for chunk_start, chunk_end in iter_historical_candle_ranges(
        start, end_exclusive, max_days=max_request_days
    ):
        # Kite's daily endpoint treats both date-only bounds as inclusive.
        chunk_to = chunk_end - timedelta(seconds=1)
        candles = provider.get_historical_candles(
            symbol,
            "day",
            chunk_start,
            chunk_to,
        )
        if candles:
            token = int(candles[0]["instrument_token"])
            if any(
                candle.get("symbol") != symbol
                or candle.get("interval") != "day"
                or candle.get("instrument_token") != token
                for candle in candles
            ):
                raise ValueError("DAILY_CANDLE_PROVIDER_IDENTITY_MISMATCH")
            submitted += capture.submit_candles(
                candles,
                symbol=symbol,
                instrument_token=token,
            )
    return submitted


def capture_daily_candles(
    *,
    symbol: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    lookback_days: int = 10,
    now: datetime | None = None,
    kite: Any | None = None,
) -> dict[str, object]:
    """Capture a historical backfill or a rolling completed-day refresh."""
    settings = get_settings()
    if not (settings.medallion.enabled and settings.medallion.bronze.enabled):
        raise RuntimeError("DAILY_CANDLE_CAPTURE_REQUIRES_MEDALLION_BRONZE_ENABLED")
    if (start_date is None) != (end_date is None):
        raise ValueError("DAILY_CANDLE_DATE_RANGE_MUST_BE_COMPLETE")
    if type(lookback_days) is not int or not 1 <= lookback_days <= 2000:
        raise ValueError("DAILY_CANDLE_LOOKBACK_DAYS_OUT_OF_RANGE")

    local_now = (now or datetime.now(IST)).astimezone(IST)
    if start_date is None:
        end_date = local_now.date()
        start_date = end_date - timedelta(days=lookback_days - 1)
    assert end_date is not None
    if end_date < start_date:
        raise ValueError("DAILY_CANDLE_DATE_RANGE_INVALID")
    if end_date > local_now.date():
        raise ValueError("DAILY_CANDLE_FUTURE_END_DATE")
    if end_date == local_now.date() and local_now.time() < time(16, 0):
        raise RuntimeError("DAILY_CANDLE_CAPTURE_MUST_RUN_AFTER_16_00_IST")

    selected_symbol = symbol or settings.market_data.default_symbol
    authenticated_kite = kite or get_authenticated_kite()
    provider = KiteMarketDataProvider(
        authenticated_kite,
        underlying=selected_symbol,
    )
    code_revision = resolve_code_revision()
    session_id = f"daily-candles-{uuid.uuid4().hex}"
    capture = ProviderCandleCaptureSession(
        journal_root=Path(settings.medallion.bronze.root_path) / "journals",
        session_id=session_id,
        actor_id="daily_candle_job",
        code_revision=code_revision,
        interval="day",
    )
    clean = False
    try:
        submitted = _capture_range(
            provider,
            symbol=selected_symbol,
            start_date=start_date,
            end_date=end_date,
            capture=capture,
        )
        clean = capture.close(clean=True)
        if not clean:
            raise RuntimeError("DAILY_CANDLE_CAPTURE_NOT_DURABLE")
        return {
            "status": "CLOSED" if submitted else "EMPTY",
            "session_id": session_id if submitted else None,
            "symbol": selected_symbol,
            "interval": "day",
            "from": start_date.isoformat(),
            "to": end_date.isoformat(),
            "submitted": submitted,
            "durable": capture.durable_count,
            "audit_job_id": capture.job_id,
            "decision_eligibility_asserted": False,
            "next_step": "medallion_capture_consumer",
        }
    except BaseException:
        if not capture._closed:
            capture.close(clean=False)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Capture completed Kite daily candles into the Medallion Bronze journal."
    )
    parser.add_argument("--symbol", default=None, help="NSE symbol; defaults to market_data.default_symbol")
    parser.add_argument("--from", dest="from_date", default=None, help="Inclusive YYYY-MM-DD backfill start")
    parser.add_argument("--to", dest="to_date", default=None, help="Inclusive YYYY-MM-DD backfill end")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=10,
        help="Calendar-day overlap when --from/--to are omitted (default: 10)",
    )
    args = parser.parse_args()
    if bool(args.from_date) != bool(args.to_date):
        parser.error("--from and --to must be supplied together")
    start = _parse_date(args.from_date, field="--from") if args.from_date else None
    end = _parse_date(args.to_date, field="--to") if args.to_date else None
    result = capture_daily_candles(
        symbol=args.symbol,
        start_date=start,
        end_date=end,
        lookback_days=args.lookback_days,
    )
    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

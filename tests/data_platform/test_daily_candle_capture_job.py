from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pytest

from nse_quant.market_data.kite_stream import IST
from scripts.capture_daily_candles import _capture_range


class _Provider:
    def __init__(self) -> None:
        self.calls: list[tuple[datetime, datetime]] = []

    def get_historical_candles(
        self,
        symbol: str,
        interval: str,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        assert symbol == "NIFTY"
        assert interval == "day"
        self.calls.append((start, end))
        return [
            {
                "symbol": symbol,
                "interval": interval,
                "instrument_token": 256265,
                "date": start,
                "open": 100.0,
                "high": 105.0,
                "low": 99.0,
                "close": 104.0,
                "volume": 1000,
                "oi": 0,
            }
        ]


class _Capture:
    def __init__(self) -> None:
        self.batches: list[tuple[list[dict[str, Any]], str, int]] = []

    def submit_candles(
        self,
        candles: list[dict[str, Any]],
        *,
        symbol: str,
        instrument_token: int,
    ) -> int:
        self.batches.append((candles, symbol, instrument_token))
        return len(candles)


def test_daily_capture_splits_large_backfill_into_non_overlapping_inclusive_windows() -> None:
    provider = _Provider()
    capture = _Capture()

    count = _capture_range(
        provider,  # type: ignore[arg-type]
        symbol="NIFTY",
        start_date=date(2026, 1, 1),
        end_date=date(2026, 4, 1),
        capture=capture,  # type: ignore[arg-type]
    )

    assert count == 2
    assert len(provider.calls) == 2
    assert provider.calls[0] == (
        datetime(2026, 1, 1, tzinfo=IST),
        datetime(2026, 3, 31, 23, 59, 59, tzinfo=IST),
    )
    assert provider.calls[1] == (
        datetime(2026, 4, 1, tzinfo=IST),
        datetime(2026, 4, 1, 23, 59, 59, tzinfo=IST),
    )
    assert [batch[2] for batch in capture.batches] == [256265, 256265]


def test_daily_capture_rejects_mixed_provider_instrument_identity() -> None:
    class MixedProvider(_Provider):
        def get_historical_candles(
            self,
            symbol: str,
            interval: str,
            start: datetime,
            end: datetime,
        ) -> list[dict[str, Any]]:
            rows = super().get_historical_candles(symbol, interval, start, end)
            rows.append({**rows[0], "instrument_token": 999})
            return rows

    with pytest.raises(ValueError, match="DAILY_CANDLE_PROVIDER_IDENTITY_MISMATCH"):
        _capture_range(
            MixedProvider(),  # type: ignore[arg-type]
            symbol="NIFTY",
            start_date=date(2026, 12, 7),
            end_date=date(2026, 12, 8),
            capture=_Capture(),  # type: ignore[arg-type]
        )

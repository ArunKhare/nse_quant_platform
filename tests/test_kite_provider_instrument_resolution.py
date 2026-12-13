from datetime import UTC, datetime, timedelta

import pytest

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.market_data.kite_provider import (
    InstrumentResolutionError,
    KiteMarketDataProvider,
)


class FakeKite:
    def __init__(
        self,
        instruments: list[dict],
        candles: list[dict] | None = None,
    ) -> None:
        self._instruments = instruments
        self._candles = candles or []
        self.calls: list[dict] = []

    def instruments(self, exchange: str) -> list[dict]:
        assert exchange in {"NSE", "NFO"}
        return self._instruments

    def historical_data(self, **kwargs: object) -> list[dict]:
        self.calls.append(kwargs)
        return self._candles


@pytest.fixture
def settings():
    return get_settings()


def test_resolves_nifty_index_token(settings) -> None:
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "INDICES",
                "instrument_type": "EQ",
                "tradingsymbol": "NIFTY 50",
                "instrument_token": 256265,
            }
        ],
    )
    provider = KiteMarketDataProvider(kite)

    assert provider.resolve_spot_instrument_token("NIFTY") == 256265


def test_resolves_stock_equity_token(settings) -> None:
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "NSE",
                "instrument_type": "EQ",
                "tradingsymbol": "ETERNAL",
                "instrument_token": 738561,
            }
        ],
    )
    provider = KiteMarketDataProvider(kite)

    assert provider.resolve_spot_instrument_token("ETERNAL") == 738561


def test_rejects_ambiguous_equity(settings) -> None:
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "NSE",
                "instrument_type": "EQ",
                "tradingsymbol": "ETERNAL",
                "instrument_token": 1,
            },
            {
                "exchange": "NSE",
                "segment": "NSE",
                "instrument_type": "EQ",
                "tradingsymbol": "ETERNAL",
                "instrument_token": 2,
            },
        ],
    )
    provider = KiteMarketDataProvider(kite)

    with pytest.raises(InstrumentResolutionError):
        provider.resolve_spot_instrument_token("ETERNAL")


def test_get_historical_candles_uses_index_token(settings) -> None:
    candle = {
        "date": datetime(2026, 10, 16, 9, 15, tzinfo=UTC),
        "open": 25000.0,
        "high": 25100.0,
        "low": 24950.0,
        "close": 25050.0,
        "volume": 0,
    }
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "INDICES",
                "instrument_type": "EQ",
                "tradingsymbol": "NIFTY 50",
                "instrument_token": 256265,
            }
        ],
        candles=[candle],
    )
    provider = KiteMarketDataProvider(kite)

    candles = provider.get_historical_candles(
        symbol="NIFTY",
        interval="1m",
        from_dt=datetime(2026, 10, 16, 9, 15),
        to_dt=datetime(2026, 10, 16, 9, 16),
    )

    assert kite.calls[0]["instrument_token"] == 256265
    assert kite.calls[0]["interval"] == "minute"

    assert len(candles) == 1
    assert candles[0]["symbol"] == "NIFTY"
    assert candles[0]["interval"] == "1m"
    assert candles[0]["instrument_token"] == 256265



def test_get_historical_candles_splits_requests_at_configured_provider_limit(
    settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "INDICES",
                "instrument_type": "EQ",
                "tradingsymbol": "NIFTY 50",
                "instrument_token": 256265,
            }
        ],
    )
    provider = KiteMarketDataProvider(kite)
    monkeypatch.setattr(provider._historical_request_pacer, "wait", lambda: None)

    start = datetime(2026, 1, 1, 9, 15, tzinfo=IST)
    end = datetime(2026, 3, 3, 9, 15, tzinfo=IST)
    provider.get_historical_candles("NIFTY", "1m", start, end)

    assert len(kite.calls) == 2
    assert kite.calls[0]["from_date"] == start
    assert kite.calls[0]["to_date"] == start + timedelta(days=60) - timedelta(microseconds=1)
    assert kite.calls[1]["from_date"] == start + timedelta(days=60)
    assert kite.calls[1]["to_date"] == end


def test_get_historical_daily_candles_uses_configured_day_chunk_limit(
    settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NSE",
                "segment": "INDICES",
                "instrument_type": "EQ",
                "tradingsymbol": "NIFTY 50",
                "instrument_token": 256265,
            }
        ],
    )
    provider = KiteMarketDataProvider(kite)
    monkeypatch.setattr(provider._historical_request_pacer, "wait", lambda: None)

    start = datetime(2020, 1, 1, tzinfo=IST)
    end = start + timedelta(days=2001)
    provider.get_historical_candles("NIFTY", "day", start, end)

    assert len(kite.calls) == 2
    assert kite.calls[0]["from_date"] == "2020-01-01"
    first_chunk_end = start + timedelta(days=2000) - timedelta(microseconds=1)
    assert kite.calls[0]["to_date"] == first_chunk_end.date().isoformat()
    assert kite.calls[1]["from_date"] == (start + timedelta(days=2000)).date().isoformat()
    assert kite.calls[1]["to_date"] == end.date().isoformat()


def test_equity_spot_key_uses_provider_mapping(settings) -> None:
    provider = KiteMarketDataProvider(FakeKite(instruments=[]))
    assert provider.get_spot_key("ETERNAL") == "NSE:ETERNAL"


def test_rejects_equity_outside_configured_universe(settings) -> None:
    provider = KiteMarketDataProvider(
        FakeKite(
            instruments=[
                {
                    "exchange": "NSE",
                    "segment": "NSE",
                    "instrument_type": "EQ",
                    "tradingsymbol": "RELIANCE",
                    "instrument_token": 738561,
                }
            ]
        )
    )
    with pytest.raises(InstrumentResolutionError, match="not in the configured canonical market universe"):
        provider.resolve_spot_instrument_token("RELIANCE")


def test_resolves_entire_configured_universe_without_token_collisions(settings) -> None:
    rows = [
        {
            "exchange": "NSE",
            "segment": "INDICES",
            "instrument_type": "EQ",
            "tradingsymbol": provider_symbol,
            "instrument_token": 100_000 + index,
        }
        for index, provider_symbol in enumerate(settings.market_data.kite.instruments.index_instrument_symbols.values())
    ]
    rows.extend(
        {
            "exchange": "NSE",
            "segment": "NSE",
            "instrument_type": "EQ",
            "tradingsymbol": provider_symbol,
            "instrument_token": 200_000 + index,
        }
        for index, provider_symbol in enumerate(
            settings.market_data.kite.instruments.equity_instrument_symbols.values()
        )
    )
    provider = KiteMarketDataProvider(FakeKite(instruments=rows))
    resolved = provider.resolve_configured_universe()
    assert set(resolved) == set(settings.market_data.index_symbols) | set(settings.market_data.equity)
    assert len(resolved) == len(settings.market_data.index_symbols) + len(settings.market_data.equity)
    assert len(set(resolved.values())) == len(resolved)


def test_configured_universe_rejects_incomplete_kite_mapping(settings) -> None:
    kite = FakeKite(instruments=[])
    provider = KiteMarketDataProvider(kite)
    provider.settings = provider.settings.model_copy(deep=True)
    provider.settings.market_data.kite.instruments.equity_instrument_symbols.pop("ETERNAL")

    with pytest.raises(InstrumentResolutionError, match="Kite equity instrument mappings"):
        provider.validate_configured_universe_mappings()


def test_resolves_nearest_unexpired_underlying_future() -> None:
    today = datetime.now(IST).date()
    kite = FakeKite(
        instruments=[
            {
                "exchange": "NFO",
                "instrument_type": "FUT",
                "name": "NIFTY",
                "expiry": today + timedelta(days=30),
                "instrument_token": 900002,
            },
            {
                "exchange": "NFO",
                "instrument_type": "FUT",
                "name": "NIFTY",
                "expiry": today + timedelta(days=7),
                "instrument_token": 900001,
            },
            {
                "exchange": "NFO",
                "instrument_type": "FUT",
                "name": "NIFTY",
                "expiry": today - timedelta(days=1),
                "instrument_token": 900000,
            },
        ]
    )
    provider = KiteMarketDataProvider(kite)

    assert provider.resolve_nearest_future_token("NIFTY", as_of=today) == 900001

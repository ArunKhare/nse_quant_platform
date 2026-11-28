from datetime import UTC, datetime

from nse_quant.market_data.normalizer import normalize_tick


def test_normalize_tick_prefers_kite_volume_traded_field() -> None:
    received_at = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    quote = normalize_tick(
        {
            "instrument_token": 256265,
            "last_price": 25_000.0,
            "volume_traded": 123_456,
            "volume": 100,
        },
        received_at,
    )

    assert quote.volume == 123_456
    assert quote.received_at == received_at


def test_normalize_tick_retains_legacy_volume_field_fallback() -> None:
    quote = normalize_tick(
        {
            "instrument_token": 256265,
            "last_price": 25_000.0,
            "volume": 100,
        },
        datetime(2026, 11, 28, 10, 0, tzinfo=UTC),
    )

    assert quote.volume == 100


def test_normalize_tick_interprets_naive_kite_exchange_time_as_ist() -> None:
    quote = normalize_tick(
        {
            "instrument_token": 256265,
            "last_price": 25_000.0,
            "exchange_timestamp": datetime(2026, 11, 28, 10, 0),
        },
        datetime(2026, 11, 28, 10, 0, tzinfo=UTC),
    )

    assert quote.exchange_ts == datetime(2026, 11, 28, 4, 30, tzinfo=UTC)

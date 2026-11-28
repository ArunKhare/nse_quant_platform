from datetime import UTC, datetime, timedelta

from nse_quant.market_data.minute_bar_aggregator import SpotMinuteBarAggregator


def tick(at: datetime, price: float, volume: int, *, oi: int = 10) -> dict:
    return {
        "ltp": price,
        "volume": volume,
        "oi": oi,
        "exchange_ts": at,
    }


def test_emits_only_completed_minute_and_aggregates_ohlcv() -> None:
    aggregator = SpotMinuteBarAggregator()
    token = 256265
    start = datetime(2026, 11, 28, 4, 0, tzinfo=UTC)

    # The first observed bucket is partial after process startup and must be discarded.
    assert aggregator.update(
        instrument_token=token,
        tick=tick(start - timedelta(minutes=1), 99.0, 100),
    ) == []
    assert aggregator.update(
        instrument_token=token,
        tick=tick(start, 100.0, 100),
    ) == []
    assert aggregator.update(
        instrument_token=token,
        tick=tick(start.replace(second=20), 103.0, 125),
    ) == []
    assert aggregator.update(
        instrument_token=token,
        tick=tick(start.replace(second=40), 98.0, 140),
    ) == []

    completed = aggregator.update(
        instrument_token=token,
        tick=tick(start.replace(minute=1), 101.0, 155),
    )

    assert completed == [
        {
            "date": start,
            "open": 100.0,
            "high": 103.0,
            "low": 98.0,
            "close": 98.0,
            "volume": 40,
            "oi": 10,
        }
    ]
    assert aggregator.current(token) == {
        "date": start.replace(minute=1),
        "open": 101.0,
        "high": 101.0,
        "low": 101.0,
        "close": 101.0,
        "volume": 15,
        "oi": 10,
    }


def test_out_of_order_tick_does_not_mutate_current_bar() -> None:
    aggregator = SpotMinuteBarAggregator()
    token = 256265
    start = datetime(2026, 11, 28, 4, 0, tzinfo=UTC)
    aggregator.update(instrument_token=token, tick=tick(start - timedelta(minutes=1), 99.0, 100))
    aggregator.update(instrument_token=token, tick=tick(start, 100.0, 100))
    aggregator.update(instrument_token=token, tick=tick(start.replace(second=30), 105.0, 120))

    assert aggregator.update(
        instrument_token=token,
        tick=tick(start.replace(second=10), 90.0, 110),
    ) == []
    assert aggregator.current(token) == {
        "date": start,
        "open": 100.0,
        "high": 105.0,
        "low": 100.0,
        "close": 105.0,
        "volume": 20,
        "oi": 10,
    }


def test_volume_counter_reset_does_not_create_negative_or_spurious_volume() -> None:
    aggregator = SpotMinuteBarAggregator()
    token = 256265
    start = datetime(2026, 11, 28, 4, 0, tzinfo=UTC)
    aggregator.update(instrument_token=token, tick=tick(start, 100.0, 100))
    aggregator.update(instrument_token=token, tick=tick(start.replace(second=10), 101.0, 5))
    aggregator.update(instrument_token=token, tick=tick(start.replace(second=20), 102.0, 9))

    current = aggregator.current(token)
    assert current is not None
    assert current["volume"] == 4


def test_invalid_prices_and_missing_prices_are_ignored() -> None:
    aggregator = SpotMinuteBarAggregator()
    token = 256265
    start = datetime(2026, 11, 28, 4, 0, tzinfo=UTC)

    assert aggregator.update(
        instrument_token=token,
        tick=tick(start, 0.0, 100),
    ) == []
    assert aggregator.update(
        instrument_token=token,
        tick={"volume": 100, "exchange_ts": start},
    ) == []
    assert aggregator.current(token) is None


def test_gap_longer_than_one_minute_discards_unconfirmed_bar() -> None:
    aggregator = SpotMinuteBarAggregator()
    token = 256265
    start = datetime(2026, 11, 28, 4, 0, tzinfo=UTC)
    aggregator.update(instrument_token=token, tick=tick(start, 100.0, 100))

    completed = aggregator.update(
        instrument_token=token,
        tick=tick(start + timedelta(minutes=2), 101.0, 120),
    )

    assert completed == []
    assert aggregator.current(token) == {
        "date": start + timedelta(minutes=2),
        "open": 101.0,
        "high": 101.0,
        "low": 101.0,
        "close": 101.0,
        "volume": 20,
        "oi": 10,
    }

    assert aggregator.update(
        instrument_token=token,
        tick=tick(start + timedelta(minutes=3), 102.0, 130),
    ) == []
    completed = aggregator.update(
        instrument_token=token,
        tick=tick(start + timedelta(minutes=4), 103.0, 140),
    )
    assert len(completed) == 1
    assert completed[0]["date"] == start + timedelta(minutes=3)

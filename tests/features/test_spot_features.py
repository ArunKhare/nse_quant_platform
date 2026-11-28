import pandas as pd
import pytest

from nse_quant.features.spot_features import SpotFeatureBuilder


class FakeStore:
    def __init__(self, minute: pd.DataFrame) -> None:
        self.minute = minute
        self.intervals: list[str] = []

    def read_spot_candles(
        self,
        symbol: str,
        interval: str,
        from_ts=None,
        to_ts=None,
    ) -> pd.DataFrame:
        self.intervals.append(interval)
        assert interval == "1m"
        return self.minute.copy()


def make_minute_candles() -> pd.DataFrame:
    timestamps = pd.date_range(
        "2026-10-16 09:00:00",
        periods=121,
        freq="min",
        tz="UTC",
    )
    closes = [
        25_000.0
        if ts.hour == 9 and ts.minute < 15
        else 25_100.0 if ts.hour == 9 else 25_200.0
        for ts in timestamps
    ]
    return pd.DataFrame(
        {
            "symbol": "NIFTY",
            "interval": "1m",
            "ts": timestamps,
            "open": closes,
            "high": [close + 1 for close in closes],
            "low": [close - 1 for close in closes],
            "close": closes,
            "volume": [100] * len(timestamps),
            "oi": [None] * len(timestamps),
        }
    )


def test_higher_timeframe_features_are_resampled_from_one_minute_and_lookahead_safe() -> None:
    store = FakeStore(make_minute_candles())
    builder = SpotFeatureBuilder(store=store)

    features = builder.build("NIFTY")

    assert len(features) == 121
    assert store.intervals == ["1m"]

    # The first 15m bucket is complete at 09:15, but needs a prior bucket for trend.
    assert pd.isna(features.loc[14, "trend_15m"])
    assert pd.isna(features.loc[15, "trend_15m"])

    # The second 15m bucket becomes available at 09:30.
    assert features.loc[30, "trend_15m"] == pytest.approx(25_100.0 / 25_000.0 - 1)

    # The first 60m bucket closes at 10:00; trend needs a second completed bucket.
    assert pd.isna(features.loc[60, "trend_60m"])
    assert features.loc[120, "trend_60m"] == pytest.approx(25_200.0 / 25_100.0 - 1)

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from nse_quant.market_data.candle_resampler import (
    CANDLE_RESAMPLER_VERSION,
    latest_completed_candles,
    resample_candles,
    resampled_candle_features,
)


def _candles(start: datetime, count: int) -> list[dict[str, object]]:
    rows = []
    for index in range(count):
        close = 100.0 + index * 0.1
        rows.append(
            {
                "date": start + timedelta(minutes=index),
                "open": close - 0.05,
                "high": close + 1.0,
                "low": close - 1.0,
                "close": close,
                "volume": 10 + index,
            }
        )
    return rows


def test_resampler_version_and_complete_bucket_boundary() -> None:
    start = datetime(2026, 11, 2, 9, 0, tzinfo=UTC)
    fourteen = _candles(start, 14)

    assert CANDLE_RESAMPLER_VERSION == "utc_1m_bar_end_wall_clock_bucket_v2"
    assert latest_completed_candles(
        fourteen,
        interval_minutes=15,
        limit=10,
    ) == []

    completed = latest_completed_candles(
        _candles(start, 15),
        interval_minutes=15,
        limit=10,
    )
    assert len(completed) == 1
    assert completed[0].bucket_start == start.replace(tzinfo=None)
    assert completed[0].candle_count == 15
    assert completed[0].volume == sum(10 + index for index in range(15))


def test_resampler_normalizes_aware_timestamps_to_utc() -> None:
    start_ist = datetime(2026, 11, 2, 9, 30, tzinfo=ZoneInfo("Asia/Kolkata"))
    candles = _candles(start_ist, 60)

    completed = latest_completed_candles(
        candles,
        interval_minutes=60,
        limit=5,
    )

    assert len(completed) == 1
    assert completed[0].bucket_start == datetime(2026, 11, 2, 4, 0)


def test_resampled_features_are_point_in_time_and_share_atr_definition() -> None:
    start = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
    candles = _candles(start, 226)
    features = resampled_candle_features(
        candles,
        interval_minutes=15,
        atr_window=14,
    )

    assert len(features) == 15
    assert features[0].trend is None
    assert features[0].atr is None
    assert features[1].trend == pytest.approx(
        (100.0 + 29 * 0.1) / (100.0 + 14 * 0.1) - 1
    )
    assert features[13].atr is not None
    assert features[14].available_ts == datetime(2026, 11, 2, 3, 45)
    assert features[14].atr is not None
    # The resampled candle spans source bars 210..224, so its low comes
    # from the first source bar and its high from the last source bar.
    expected_range_position = (
        (100.0 + 224 * 0.1 - (100.0 + 210 * 0.1 - 1.0))
        / ((100.0 + 224 * 0.1 + 1.0) - (100.0 + 210 * 0.1 - 1.0))
    )
    assert features[14].range_position == pytest.approx(expected_range_position)


def test_resampler_rejects_invalid_interval_and_limit() -> None:
    with pytest.raises(ValueError, match="interval_minutes"):
        resample_candles([], interval_minutes=0)
    with pytest.raises(ValueError, match="limit"):
        latest_completed_candles(
            [],
            interval_minutes=15,
            limit=-1,
        )

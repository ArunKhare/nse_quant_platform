from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

from nse_quant.features.availability import FeatureAvailability
from nse_quant.features.availability_checker import (
    FeatureAvailabilityChecker,
)


def test_core_history_missing_blocks_evaluation() -> None:
    store = MagicMock()
    store.conn.execute.return_value.fetchone.return_value = [0]
    store.conn.execute.return_value.fetchall.return_value = []

    checker = FeatureAvailabilityChecker(store)
    report = checker.evaluate(
        symbol="NIFTY",
        instrument_token=256265,
        as_of=datetime(2026, 10, 19, tzinfo=UTC),
    )

    assert report.core_status == FeatureAvailability.UNAVAILABLE
    assert report.overall_status == FeatureAvailability.UNAVAILABLE
    assert report.can_evaluate_new_entries is False
    assert report.can_monitor_open_positions is False


def test_partial_htf_history_warms_up() -> None:
    store = MagicMock()
    store.history_limit = 6000
    start = datetime(2026, 10, 19, tzinfo=UTC)
    rows = [
        (
            start + timedelta(minutes=index),
            100.0,
            101.0,
            99.0,
            100.0,
            100,
        )
        for index in range(1201)
    ]
    store.conn.execute.return_value.fetchone.side_effect = [
        [1201],  # 1m candles
        [300],  # IV observations
        [300],  # IV trading dates
    ]
    store.conn.execute.return_value.fetchall.return_value = rows
    store.count_aligned_iv_rv_observations.return_value = 300

    checker = FeatureAvailabilityChecker(store)
    report = checker.evaluate(
        symbol="NIFTY",
        instrument_token=256265,
        as_of=start + timedelta(minutes=1201),
    )

    assert report.core_status == FeatureAvailability.READY
    assert report.htf_status == FeatureAvailability.WARMING_UP
    assert report.overall_status == FeatureAvailability.WARMING_UP
    assert report.can_evaluate_new_entries is False
    assert report.can_monitor_open_positions is True


def test_higher_timeframe_availability_uses_derived_one_minute_buckets() -> None:
    store = MagicMock()
    store.history_limit = 6000
    start = datetime(2026, 10, 19, tzinfo=UTC)
    rows = [
        (
            start + timedelta(minutes=index),
            100.0,
            101.0,
            99.0,
            100.0,
            100,
        )
        for index in range(3001)
    ]
    store.conn.execute.return_value.fetchall.return_value = rows

    checker = FeatureAvailabilityChecker(store)
    counts = checker._derived_higher_timeframe_counts(
        instrument_token=256265,
        as_of=start + timedelta(minutes=3001),
    )

    assert counts == {"15m": 200, "60m": 50}
    query, params = store.conn.execute.call_args.args
    assert "interval = '1m'" in query
    assert "15m" not in query
    assert "60m" not in query
    assert params == [256265, start + timedelta(minutes=3001), 6000]

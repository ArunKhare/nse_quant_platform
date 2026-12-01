from __future__ import annotations

from datetime import date

import pytest

from nse_quant.data_platform.medallion_spot_features_gold import (
    DailyBar,
    SpotFeaturesGoldRejected,
    VERSION,
    _derive_features,
)


def _bars(count: int = 50) -> tuple[DailyBar, ...]:
    return tuple(
        DailyBar(
            session_date=date.fromordinal(date(2026, 1, 1).toordinal() + index),
            open=100.0 + index,
            high=102.0 + index,
            low=99.0 + index,
            close=101.0 + index,
            volume=1_000 + (index * 10),
            volume_weighted_typical_price_proxy=100.5 + index,
        )
        for index in range(count)
    )


def test_native_spot_features_are_deterministic_and_versioned() -> None:
    bars = _bars()
    first = _derive_features(bars)
    second = _derive_features(bars)

    assert VERSION == "medallion-spot-features-gold@1"
    assert first == second
    assert first["close"] == 150.0
    assert first["sma_20"] == pytest.approx(140.5)
    assert first["sma_50"] == pytest.approx(125.5)
    assert first["momentum_5"] == pytest.approx(5.0 / 145.0)
    assert first["atr_14"] == pytest.approx(3.0)
    assert first["rsi_14"] == 100.0
    assert first["volume_ratio_20"] > 1.0
    assert first["volume_weighted_typical_price_proxy"] == pytest.approx(449.0 / 3.0)


def test_native_spot_features_reject_insufficient_history() -> None:
    with pytest.raises(SpotFeaturesGoldRejected, match="SPOT_FEATURE_HISTORY_INSUFFICIENT"):
        _derive_features(_bars(49))

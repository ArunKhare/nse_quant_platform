"""Backward-compatible imports for the canonical market-data candle resampler."""

from __future__ import annotations

from nse_quant.market_data.candle_resampler import (
    CANDLE_RESAMPLER_VERSION,
    ResampledCandle,
    ResampledCandleFeatures,
    latest_completed_candles,
    resample_candles,
    resampled_candle_features,
)

__all__ = [
    "CANDLE_RESAMPLER_VERSION",
    "ResampledCandle",
    "ResampledCandleFeatures",
    "latest_completed_candles",
    "resample_candles",
    "resampled_candle_features",
]

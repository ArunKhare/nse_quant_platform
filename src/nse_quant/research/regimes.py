"""Point-in-time market-regime classification."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class RegimeClassification:
    trend_regime: str
    volatility_regime: str
    iv_regime: str
    regime: str
    features: dict[str, float | None]


def classify_trend(
    close: float,
    sma: float | None,
    atr: float | None,
) -> str:
    if sma is None or atr is None or atr <= 0:
        return "UNKNOWN"

    normalized_distance = (close - sma) / atr

    if normalized_distance >= 1.0:
        return "BULL"
    if normalized_distance <= -1.0:
        return "BEAR"
    return "RANGE"


def classify_volatility(
    realized_volatility: float | None,
    rolling_percentile: float | None,
) -> str:
    if realized_volatility is None or rolling_percentile is None:
        return "UNKNOWN"

    if rolling_percentile >= 80:
        return "HIGH"
    if rolling_percentile <= 20:
        return "LOW"
    return "NORMAL"


def classify_iv(
    iv_rank: float | None,
    iv_percentile: float | None,
) -> str:
    rank = iv_percentile if iv_percentile is not None else iv_rank

    if rank is None:
        return "UNKNOWN"

    if rank >= 70:
        return "HIGH"
    if rank <= 30:
        return "LOW"
    return "NORMAL"


def combine_regime(
    trend_regime: str,
    volatility_regime: str,
    iv_regime: str,
) -> str:
    if trend_regime == "UNKNOWN":
        return "UNKNOWN"

    return f"{trend_regime}|{iv_regime}"


def classify_regime(
    *,
    close: float,
    sma: float | None,
    atr: float | None,
    realized_volatility: float | None,
    rv_percentile: float | None,
    iv_rank: float | None,
    iv_percentile: float | None,
) -> RegimeClassification:
    trend_regime = classify_trend(close, sma, atr)
    volatility_regime = classify_volatility(
        realized_volatility,
        rv_percentile,
    )
    iv_regime = classify_iv(iv_rank, iv_percentile)

    return RegimeClassification(
        trend_regime=trend_regime,
        volatility_regime=volatility_regime,
        iv_regime=iv_regime,
        regime=combine_regime(
            trend_regime,
            volatility_regime,
            iv_regime,
        ),
        features={
            "close": close,
            "sma50": sma,
            "atr14": atr,
            "normalized_trend_distance": ((close - sma) / atr if sma is not None and atr and atr > 0 else None),
            "realized_volatility": realized_volatility,
            "rv_percentile": rv_percentile,
            "iv_rank": iv_rank,
            "iv_percentile": iv_percentile,
        },
    )


def _window_percentile(values: np.ndarray) -> float:
    if values.size <= 1:
        return float("nan")
    current = values[-1]
    prior = values[:-1]
    if not np.isfinite(current):
        return float("nan")
    finite_prior = prior[np.isfinite(prior)]
    if finite_prior.size == 0:
        return float("nan")
    if np.ptp(finite_prior) == 0.0:
        return 50.0
    return float((finite_prior < current).mean() * 100.0)


def rolling_percentile(
    series: pd.Series,
    window: int = 252,
) -> pd.Series:
    """Return each value's percentile within its trailing window."""
    return series.rolling(
        window=window,
        min_periods=30,
    ).apply(
        _window_percentile,
        raw=True,
    )

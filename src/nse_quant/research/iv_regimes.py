"""Classify daily IV regimes from validated IV-surface research data."""

from __future__ import annotations

import math
from pathlib import Path

import pandas as pd

CLASSIFIER_VERSION = "iv-regime-classifier@2"
_REQUIRED_COLUMNS = {
    "trade_date",
    "underlying",
    "median_atm_iv_near",
    "median_term_structure",
    "median_put_call_skew",
}


def classify_iv_regimes(
    daily_report: pd.DataFrame,
    *,
    iv_low_percentile: float = 0.30,
    iv_high_percentile: float = 0.70,
) -> pd.DataFrame:
    """Add IV-level, term-structure, and skew labels without persisting data.

    Percentile thresholds are computed over finite near-tenor IV observations
    in the supplied report. Missing metrics are explicitly UNAVAILABLE rather
    than silently classified as normal. Thresholds and labels retain the v1
    methodology for complete observations.
    """
    if not math.isfinite(iv_low_percentile) or not math.isfinite(iv_high_percentile):
        raise ValueError("IV percentiles must be finite")
    if not 0.0 <= iv_low_percentile < iv_high_percentile <= 1.0:
        raise ValueError("IV percentiles must satisfy 0 <= low < high <= 1")
    if daily_report.empty:
        return pd.DataFrame()

    missing = _REQUIRED_COLUMNS.difference(daily_report.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    frame = daily_report.copy()
    frame["trade_date"] = pd.to_datetime(frame["trade_date"], errors="raise")
    frame = frame.sort_values(
        ["trade_date", "underlying"], kind="stable"
    ).reset_index(drop=True)

    metric_columns = (
        "median_atm_iv_near",
        "median_term_structure",
        "median_put_call_skew",
    )
    for column in metric_columns:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
        finite = frame[column].map(
            lambda value: pd.notna(value) and math.isfinite(float(value))
        )
        frame.loc[~finite, column] = float("nan")

    valid_iv = frame["median_atm_iv_near"].dropna()
    if valid_iv.empty:
        low_threshold = high_threshold = float("nan")
    else:
        low_threshold = float(valid_iv.quantile(iv_low_percentile))
        high_threshold = float(valid_iv.quantile(iv_high_percentile))

    def iv_level(value: float) -> str:
        if pd.isna(value) or not math.isfinite(float(value)):
            return "UNAVAILABLE"
        if value <= low_threshold:
            return "LOW_IV"
        if value >= high_threshold:
            return "HIGH_IV"
        return "NORMAL_IV"

    def term_structure(value: float) -> str:
        if pd.isna(value) or not math.isfinite(float(value)):
            return "UNAVAILABLE"
        if value > 0.25:
            return "CONTANGO"
        if value < -0.25:
            return "BACKWARDATION"
        return "FLAT_TERM"

    def skew_regime(value: float) -> str:
        if pd.isna(value) or not math.isfinite(float(value)):
            return "UNAVAILABLE"
        if value > 1.0:
            return "HIGH_PUT_SKEW"
        if value < -0.5:
            return "CALL_SKEW"
        return "NORMAL_SKEW"

    frame["iv_level"] = frame["median_atm_iv_near"].map(iv_level)
    frame["iv_term_regime"] = frame["median_term_structure"].map(term_structure)
    frame["iv_skew_regime"] = frame["median_put_call_skew"].map(skew_regime)
    complete = (
        frame["iv_level"].ne("UNAVAILABLE")
        & frame["iv_term_regime"].ne("UNAVAILABLE")
        & frame["iv_skew_regime"].ne("UNAVAILABLE")
    )
    frame["iv_regime"] = "UNAVAILABLE"
    frame.loc[complete, "iv_regime"] = (
        frame.loc[complete, "iv_level"]
        + "_"
        + frame.loc[complete, "iv_term_regime"]
        + "_"
        + frame.loc[complete, "iv_skew_regime"]
    )
    frame["classifier_version"] = CLASSIFIER_VERSION
    frame["iv_low_percentile"] = iv_low_percentile
    frame["iv_high_percentile"] = iv_high_percentile
    frame["iv_low_threshold"] = low_threshold
    frame["iv_high_threshold"] = high_threshold
    return frame


def save_regime_report(
    report: pd.DataFrame,
    *,
    output_dir: str | Path,
    underlying: str,
) -> Path:
    """Write a research CSV report; this function has no persistence authority."""
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    output = output_path / f"iv_regimes_{underlying}.csv"
    report.to_csv(output, index=False)
    return output

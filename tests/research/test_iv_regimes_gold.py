"""Tests for deterministic IV regime classification and report-only CLI wiring."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

import scripts.classify_iv_regimes as cli
from nse_quant.research.iv_regimes import CLASSIFIER_VERSION, classify_iv_regimes


def _daily() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": [date(2026, 1, day) for day in (1, 2, 3, 4, 5)],
            "underlying": ["NIFTY"] * 5,
            "median_atm_iv_near": [0.10, 0.15, 0.20, 0.25, 0.30],
            "median_term_structure": [0.30, 0.0, -0.30, 0.0, 0.0],
            "median_put_call_skew": [1.2, 0.0, -0.6, 0.0, 0.0],
        }
    )


def test_classification_preserves_complete_observation_labels_and_records_methodology() -> None:
    result = classify_iv_regimes(_daily())
    assert result["iv_level"].tolist() == ["LOW_IV", "LOW_IV", "NORMAL_IV", "HIGH_IV", "HIGH_IV"]
    assert result.loc[0, "iv_term_regime"] == "CONTANGO"
    assert result.loc[2, "iv_term_regime"] == "BACKWARDATION"
    assert result.loc[0, "iv_skew_regime"] == "HIGH_PUT_SKEW"
    assert result.loc[2, "iv_skew_regime"] == "CALL_SKEW"
    assert result.loc[0, "classifier_version"] == CLASSIFIER_VERSION
    assert result.loc[0, "iv_low_threshold"] == pytest.approx(0.16)


def test_missing_metrics_are_not_misclassified_as_normal() -> None:
    daily = _daily()
    daily.loc[0, "median_put_call_skew"] = float("nan")
    result = classify_iv_regimes(daily)
    assert result.loc[0, "iv_skew_regime"] == "UNAVAILABLE"
    assert result.loc[0, "iv_regime"] == "UNAVAILABLE"
    assert result.loc[1, "iv_regime"] != "UNAVAILABLE"


@pytest.mark.parametrize(
    ("low", "high"),
    [(0.3, 0.3), (-0.1, 0.7), (0.2, 1.1), (float("nan"), 0.7)],
)
def test_invalid_percentile_policy_is_rejected(low: float, high: float) -> None:
    with pytest.raises(ValueError, match="percentiles"):
        classify_iv_regimes(_daily(), iv_low_percentile=low, iv_high_percentile=high)


def test_empty_input_returns_empty_report() -> None:
    assert classify_iv_regimes(pd.DataFrame()).empty


def test_cli_requires_pinned_gold_inputs_and_has_no_legacy_persist_flag(monkeypatch) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            "classify_iv_regimes.py",
            "--gold-db",
            "gold.duckdb",
            "--artifact-id",
            "a" * 64,
            "--artifact-sha256",
            "b" * 64,
            "--as-of",
            "2026-01-03T12:00:00+00:00",
            "--from",
            "2026-01-02",
            "--to",
            "2026-01-03",
        ],
    )
    args = cli.parse_args()
    assert args.gold_db == "gold.duckdb"
    assert args.artifact_id == "a" * 64
    assert args.artifact_sha256 == "b" * 64
    assert not hasattr(args, "persist")

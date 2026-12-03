from __future__ import annotations

import math

import pytest
from dataclasses import replace
from datetime import date, timedelta

from nse_quant.research.institutional_regime_calibration import (
    CALIBRATION_REPORT_VERSION,
    CalibrationObservation,
    build_institutional_regime_calibration_report,
    render_calibration_report_markdown,
)


def observations(count: int = 486) -> list[CalibrationObservation]:
    first = date(2024, 1, 1)
    rows: list[CalibrationObservation] = []
    session = first
    for index in range(count):
        while session.weekday() >= 5:
            session += timedelta(days=1)
        rows.append(
            CalibrationObservation(
                session=session,
                ivp=float(45 + (index % 56)),
                iv30_minus_iv90=-0.01 if index % 4 else 0.001,
                rr25=-0.04 + (index % 25) * 0.001,
                adx14=35.0,
                plus_di14=30.0,
                minus_di14=5.0,
                er20=0.6,
                chop14=35.0,
                atr14=2.0,
                atr_percentile=50.0,
                bandwidth_percentile=50.0,
                range_position=0.8,
                change20=10.0,
                sma20_slope=0.5,
                realized_variance=0.0001 * (1.0 + 0.15 * math.sin(index / 7) + 0.08 * math.cos(index / 19)),
            )
        )
        session += timedelta(days=1)
    return rows


def test_walk_forward_report_keeps_thresholds_diagnostic_only() -> None:
    report = build_institutional_regime_calibration_report(
        observations(),
        source_manifest={"daily_features": "nifty_daily_v1", "rv": "nifty_5m_rv_v1"},
    )

    assert report["version"] == CALIBRATION_REPORT_VERSION
    assert report["status"] == "DIAGNOSTIC_REPORT_COMPLETE"
    assert report["mode"] == "diagnostic_only"
    assert report["thresholds_changed"] is False
    assert report["thresholds_promoted"] is False
    assert report["decision_eligibility_asserted"] is False
    assert report["paper_trading_approval_asserted"] is False
    assert report["sample"]["fold_count"] == 2
    assert report["folds"][0]["train"]["end"] < report["folds"][0]["test"]["start"]
    assert report["folds"][0]["test"]["end"] < report["folds"][1]["test"]["start"]
    assert report["folds"][0]["out_of_sample_state_distributions"]["price_action"]["counts"] == {
        "STRONG_BULL_TREND": 63
    }
    assert (
        report["folds"][0]["out_of_sample_state_distributions"]["price_action"]["confidence_quantiles"]["p50"]
        is not None
    )
    assert "absolute_annualized_variance_error" in report["folds"][0]["har_rv"]["out_of_sample_forecast"]
    assert report["folds"][0]["har_rv"]["training_error_calibration"]["gate_margin_eligible"] is False
    assert report["folds"][0]["har_rv"]["training_error_calibration"]["diagnostic_only"] is True


def test_report_markdown_states_non_promotion_governance() -> None:
    report = build_institutional_regime_calibration_report(observations())
    markdown = render_calibration_report_markdown(report)

    assert "Thresholds changed/promoted: False/False" in markdown
    assert "No result in this report grants publication" in markdown
    assert "NIFTY forward returns (outcome labels)" in markdown


def test_insufficient_history_fails_closed_without_folds() -> None:
    report = build_institutional_regime_calibration_report(observations(100))

    assert report["status"] == "INSUFFICIENT_OR_INVALID_EVIDENCE"
    assert report["reason"] == "no_complete_train_test_fold"
    assert report["folds"] == []
    assert report["decision_eligibility_asserted"] is False


def test_invalid_order_or_non_nifty_underlying_fails_closed() -> None:
    rows = observations()
    rows[1] = replace(rows[1], session=rows[0].session)
    unordered = build_institutional_regime_calibration_report(rows)
    other_underlying = build_institutional_regime_calibration_report(observations(), underlying="BANKNIFTY")

    assert unordered["reason"] == "sessions_must_be_unique_and_ordered"
    assert other_underlying["reason"] == "calibration_underlying_must_be_NIFTY"


def test_overlapping_test_windows_are_rejected() -> None:
    report = build_institutional_regime_calibration_report(
        observations(),
        step_sessions=30,
        test_sessions=63,
    )

    assert report["status"] == "INSUFFICIENT_OR_INVALID_EVIDENCE"
    assert report["reason"] == "invalid_fold_configuration"

def test_walk_forward_report_includes_nifty_forward_returns_as_oos_labels() -> None:
    rows = [
        replace(row, nifty_close=100.0 + index)
        for index, row in enumerate(observations())
    ]
    report = build_institutional_regime_calibration_report(rows)
    first_fold = report["folds"][0]
    one_day = first_fold["nifty_forward_returns"]["1"]

    assert one_day["available"] is True
    assert one_day["horizon_sessions"] == 1
    assert one_day["observations"] == 63
    assert one_day["benchmark"] == "NIFTY"
    assert one_day["label_only"] is True
    expected_mean = sum(1.0 / (460.0 + index) for index in range(63)) / 63
    assert math.isclose(one_day["mean_return"], expected_mean)
    assert first_fold["nifty_forward_returns"]["21"]["observations"] == 63


def test_nifty_forward_returns_fail_closed_for_missing_future_close() -> None:
    rows = [
        replace(row, nifty_close=None if index == 365 else 100.0 + index)
        for index, row in enumerate(observations())
    ]
    report = build_institutional_regime_calibration_report(rows)
    one_day = report["folds"][0]["nifty_forward_returns"]["1"]

    assert one_day["observations"] == 61
    assert one_day["unavailable_observations"] == 2
    assert one_day["mean_return"] is not None


def test_invalid_nifty_close_rejects_calibration_input() -> None:
    rows = observations()
    rows[10] = replace(rows[10], nifty_close=0.0)
    report = build_institutional_regime_calibration_report(rows)

    assert report["status"] == "INSUFFICIENT_OR_INVALID_EVIDENCE"
    assert report["reason"] == "invalid_nifty_close"




def test_nifty_forward_returns_use_full_session_calendar_when_feature_rows_are_missing() -> None:
    full_rows = observations()
    benchmark = [
        (row.session, 100.0 + index)
        for index, row in enumerate(full_rows)
    ]
    # A feature outage must not collapse two real NSE sessions into one
    # forward-return step.
    feature_rows = [row for index, row in enumerate(full_rows) if index != 350]
    report = build_institutional_regime_calibration_report(
        feature_rows,
        training_sessions=324,
        test_sessions=21,
        step_sessions=21,
        benchmark_closes=benchmark,
    )
    first_fold = report["folds"][0]
    test_sessions = {row.session for row in feature_rows[324:345]}
    expected_one = [
        (benchmark[index + 1][1] / benchmark[index][1]) - 1.0
        for index, (session, _close) in enumerate(benchmark[:-1])
        if session in test_sessions
    ]
    expected_21 = [
        (benchmark[index + 21][1] / benchmark[index][1]) - 1.0
        for index, (session, _close) in enumerate(benchmark[:-21])
        if session in test_sessions
    ]

    assert first_fold["nifty_forward_returns"]["1"]["observations"] == len(expected_one)
    assert first_fold["nifty_forward_returns"]["1"]["mean_return"] == pytest.approx(
        sum(expected_one) / len(expected_one)
    )
    assert first_fold["nifty_forward_returns"]["21"]["mean_return"] == pytest.approx(
        sum(expected_21) / len(expected_21)
    )


def test_invalid_nifty_benchmark_calendar_fails_closed() -> None:
    rows = observations()
    benchmark = [(row.session, 100.0 + index) for index, row in enumerate(rows)]
    benchmark[1] = benchmark[0]
    report = build_institutional_regime_calibration_report(
        rows,
        benchmark_closes=benchmark,
    )

    assert report["status"] == "INSUFFICIENT_OR_INVALID_EVIDENCE"
    assert report["reason"] == "invalid_nifty_benchmark_session_series"

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from nse_quant.research.oos_outcome_cohorts import (
    CohortInputError,
    assess_oos_fold_feasibility,
    attach_modeled_costs,
    audit_backtest_cost_schedule,
    build_oos_cohort,
    calculate_modeled_trade_costs,
    validate_backtest_session_coverage,
)

IST = ZoneInfo("Asia/Kolkata")


def _trade(proposal_id: str, opened: date, closed: date) -> dict[str, str]:
    return {
        "proposal_id": proposal_id,
        "opened_at": datetime.combine(opened, datetime.min.time(), tzinfo=IST).isoformat(),
        "closed_at": datetime.combine(closed, datetime.min.time(), tzinfo=IST).isoformat(),
        "gross_realized_pnl": "100.0",
        "strategy_version_id": "strategy-v1",
        "experiment_family_id": "family-1",
        "experiment_version_id": "experiment-v1",
        "backtest_run_id": "run-1",
    }


def test_oos_folds_use_governed_calendar_and_keep_train_before_test() -> None:
    sessions = [date(2026, 1, 1) + timedelta(days=index) for index in range(425)]
    trades = [
        _trade("train-trade", sessions[10], sessions[11]),
        _trade("training-censored", sessions[20], sessions[361]),
        _trade("test-trade", sessions[360], sessions[361]),
    ]

    rows, summary = build_oos_cohort(
        trades,
        minimum_train_sessions=360,
        test_sessions=63,
        step_sessions=63,
        session_calendar=sessions,
    )

    assert len(rows) == 1
    assert rows[0]["proposal_id"] == "test-trade"
    assert rows[0]["sample_role"] == "OUT_OF_SAMPLE_TEST"
    assert rows[0]["train_end"] < rows[0]["test_start"]
    assert summary["fold_count"] == 1
    assert summary["not_assigned_count"] == 2
    assert summary["training_period_trade_count"] == 1
    assert summary["training_censored_trade_count"] == 1
    assert summary["folds"][0]["train_trade_count"] == 1


def test_oos_fold_feasibility_counts_only_complete_segments() -> None:
    first = [date(2026, 1, 1) + timedelta(days=index) for index in range(500)]
    second = [date(2027, 7, 1) + timedelta(days=index) for index in range(422)]

    result = assess_oos_fold_feasibility(
        [first, second],
        minimum_train_sessions=360,
        test_sessions=63,
    )

    assert result["assessment"] == "assessed"
    assert result["fold_geometry_supported"] is True
    assert result["supported_fold_count"] == 2
    assert result["complete_session_segments"][0]["supported_fold_count"] == 2
    assert result["complete_session_segments"][1]["supported_fold_count"] == 0
    assert result["backtest_executed"] is False
    assert result["decision_eligibility_asserted"] is False


def test_oos_fold_feasibility_requires_explicit_train_and_test_geometry() -> None:
    result = assess_oos_fold_feasibility(
        [[date(2026, 1, 1) + timedelta(days=index) for index in range(500)]],
        minimum_train_sessions=360,
        test_sessions=None,
    )

    assert result["assessment"] == "not_assessed"
    assert result["reason"] == "test_sessions_must_be_positive_integer"


def test_cost_schedule_audit_verifies_effective_rates_against_saved_leg_fills(tmp_path: Path) -> None:
    artifact_dir = tmp_path / "run-1"
    artifact_dir.mkdir()
    trades_path = artifact_dir / "trades.csv"
    fills_path = artifact_dir / "trade_leg_fills.csv"
    rates_path = tmp_path / "rates.csv"

    with trades_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["proposal_id", "opened_at", "closed_at", "last_marked_at", "exit_mark_current"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "proposal_id": "trade-1",
                "opened_at": "2026-01-05T10:00:00+05:30",
                "closed_at": "2026-01-05T14:00:00+05:30",
                "last_marked_at": "2026-01-05T14:00:00+05:30",
                "exit_mark_current": "true",
            }
        )
    with fills_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(_fill("ENTRY")))
        writer.writeheader()
        writer.writerows([_fill("ENTRY"), _fill("EXIT")])
    rates = _rates()
    with rates_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rates[0]))
        writer.writeheader()
        writer.writerows(rates)

    result = audit_backtest_cost_schedule(artifact_dir, rates_path)

    assert result["assessment"] == "verified"
    assert result["effective_dated_schedule_verified"] is True
    assert result["instrument_applicability_verified"] is True
    assert result["trade_cost_count_verified"] == 1
    assert result["actual_net_pnl_available"] is False


def test_cost_schedule_audit_keeps_missing_rates_unavailable(tmp_path: Path) -> None:
    artifact_dir = tmp_path / "run-1"
    artifact_dir.mkdir()
    trades_path = artifact_dir / "trades.csv"
    fills_path = artifact_dir / "trade_leg_fills.csv"
    rates_path = tmp_path / "rates.csv"

    with trades_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["proposal_id", "opened_at", "closed_at", "last_marked_at", "exit_mark_current"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "proposal_id": "trade-1",
                "opened_at": "2026-01-05T10:00:00+05:30",
                "closed_at": "2026-01-05T14:00:00+05:30",
                "last_marked_at": "2026-01-05T14:00:00+05:30",
                "exit_mark_current": "true",
            }
        )
    with fills_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(_fill("ENTRY")))
        writer.writeheader()
        writer.writerows([_fill("ENTRY"), _fill("EXIT")])
    rates = [row for row in _rates() if row["charge_code"] != "STT"]
    with rates_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rates[0]))
        writer.writeheader()
        writer.writerows(rates)

    result = audit_backtest_cost_schedule(artifact_dir, rates_path)

    assert result["assessment"] == "partial"
    assert result["trade_cost_count_verified"] == 0
    assert result["trade_cost_count_unavailable"] == 1
    assert result["effective_dated_schedule_verified"] is False
    assert result["instrument_applicability_verified"] is False
    assert result["trade_assessments"][0]["assessment"] == "unavailable"
    assert result["actual_net_pnl_available"] is False


def test_oos_cohort_requires_governed_calendar_and_complete_lineage() -> None:
    session = date(2026, 1, 1)
    trades = [_trade("trade-1", session, session)]

    with pytest.raises(CohortInputError, match="governed_session_calendar_required"):
        build_oos_cohort(trades, session_calendar=[])

    trades[0]["experiment_version_id"] = ""
    sessions = [session + timedelta(days=index) for index in range(423)]
    with pytest.raises(CohortInputError, match="experiment_version_id_missing"):
        build_oos_cohort(trades, session_calendar=sessions)


def test_oos_fold_rejects_overlap_configuration() -> None:
    sessions = [date(2026, 1, 1) + timedelta(days=index) for index in range(423)]
    with pytest.raises(CohortInputError, match="fold_configuration_invalid"):
        build_oos_cohort(
            [_trade("trade-1", sessions[360], sessions[360])],
            step_sessions=30,
            session_calendar=sessions,
        )


def _fill(phase: str) -> dict[str, str]:
    entry = phase == "ENTRY"
    return {
        "proposal_id": "trade-1",
        "leg_id": "leg-1",
        "instrument_id": "NIFTY26JAN25000CE",
        "fill_phase": phase,
        "fill_at": "2026-01-05T10:00:00+05:30" if entry else "2026-01-05T14:00:00+05:30",
        "exchange": "NSE",
        "segment": "NFO",
        "instrument_type": "OPTIDX",
        "order_side": "SELL" if entry else "BUY",
        "quantity": "50",
        "price": "100" if entry else "80",
        "order_id": f"order-{phase.lower()}",
        "fill_kind": "SIMULATED_ENTRY_FILL" if entry else "EXIT_MARK_ESTIMATE",
    }


def _rates() -> list[dict[str, str]]:
    rows = []
    specs = {
        "BROKERAGE": ("TURNOVER_PERCENT_CAPPED", "0.03", ""),
        "STT": ("TURNOVER_PERCENT", "0.1", ""),
        "EXCHANGE_TRANSACTION": ("TURNOVER_PERCENT", "0.03", ""),
        "STAMP_DUTY": ("TURNOVER_PERCENT", "0.003", ""),
        "SEBI": ("TURNOVER_PER_CRORE", "10", ""),
        "GST": ("TAXABLE_BASE_PERCENT", "18", "BROKERAGE|EXCHANGE_TRANSACTION|SEBI"),
        "EXIT_SLIPPAGE": ("TURNOVER_BPS", "5", ""),
    }
    for code, (basis, rate, taxable) in specs.items():
        sides = ("BUY", "SELL") if code in ("STT", "STAMP_DUTY") else ("ANY",)
        for side in sides:
            side_rate = rate
            if code == "STT" and side == "BUY":
                side_rate = "0"
            if code == "STAMP_DUTY" and side == "SELL":
                side_rate = "0"
            rows.append(
                {
                    "charge_code": code,
                    "effective_from": "2026-01-01",
                    "effective_to": "",
                    "exchange": "NSE",
                    "segment": "NFO",
                    "instrument_type": "OPTIDX",
                    "order_side": side,
                    "calculation_basis": basis,
                    "rate": side_rate,
                    "cap_amount": "20" if code == "BROKERAGE" else "",
                    "taxable_base_codes": taxable,
                    "schedule_version": "nse-options-costs-v1",
                    "source_name": "test-source",
                    "source_url": "https://example.invalid/rates",
                    "source_published_at": "2026-01-01T00:00:00+05:30",
                }
            )
    return rows


def test_modeled_costs_require_effective_rates_and_disclose_exit_mark_estimate() -> None:
    costs = calculate_modeled_trade_costs([_fill("ENTRY"), _fill("EXIT")], _rates())

    result = costs["trade-1"]
    assert result["modeled_cost_total"] > 0
    assert result["modeled_exit_slippage"] > 0
    assert result["cost_model_status"] == "COMPLETE_ESTIMATED_EXIT_MARK_NOT_EXECUTED_FILL"
    assert result["actual_net_pnl_available"] is False


def test_missing_statutory_rate_fails_closed_not_zero() -> None:
    rates = [row for row in _rates() if row["charge_code"] != "STT"]

    with pytest.raises(CohortInputError, match="stt_rate_missing_or_ambiguous"):
        calculate_modeled_trade_costs([_fill("ENTRY"), _fill("EXIT")], rates)


def test_actual_net_pnl_is_never_claimed_from_exit_marks() -> None:
    costs = calculate_modeled_trade_costs([_fill("ENTRY"), _fill("EXIT")], _rates())
    row = {
        "proposal_id": "trade-1",
        "gross_realized_pnl": "100.0",
        "fold_id": "oos-1",
    }

    result = attach_modeled_costs([row], costs)[0]

    assert result["modeled_net_pnl"] < 100.0
    assert result["modeled_net_pnl_is_estimate"] is True
    assert result["actual_net_pnl"] is None
    assert result["actual_net_pnl_available"] is False
    assert result["decision_eligibility_asserted"] is False



def test_unavailable_costs_preserve_outcome_and_leave_net_pnl_null() -> None:
    row = {
        "proposal_id": "trade-1",
        "gross_realized_pnl": "",
        "outcome_label": "UNRESOLVED",
    }
    unavailable: dict[str, Any] = {
        "cost_model_status": "UNAVAILABLE",
        "cost_model_reason": "trade_exit_mark_not_current",
        "modeled_cost_total": None,
        "modeled_charge_totals": {},
        "modeled_exit_slippage": None,
        "fill_count": 1,
        "actual_net_pnl_available": False,
        "schedule_versions": [],
        "rate_sources": [],
    }

    result = attach_modeled_costs([row], {"trade-1": unavailable})[0]

    assert result["outcome_label"] == "UNRESOLVED"
    assert result["modeled_cost_available"] is False
    assert result["modeled_net_pnl"] is None
    assert result["actual_net_pnl_available"] is False



def test_leg_costs_reject_entry_exit_instrument_mismatch() -> None:
    entry = _fill("ENTRY")
    exit_fill = _fill("EXIT")
    exit_fill["instrument_id"] = "DIFFERENT_CONTRACT"

    with pytest.raises(CohortInputError, match="entry_exit_instrument_identity_mismatch"):
        calculate_modeled_trade_costs([entry, exit_fill], _rates())


def test_leg_costs_reject_same_side_entry_and_exit() -> None:
    entry = _fill("ENTRY")
    exit_fill = _fill("EXIT")
    exit_fill["order_side"] = "SELL"

    with pytest.raises(CohortInputError, match="entry_exit_order_side_not_opposite"):
        calculate_modeled_trade_costs([entry, exit_fill], _rates())



def test_cost_rates_published_after_trade_time_are_rejected() -> None:
    rates = _rates()
    rates[0]["source_published_at"] = "2026-01-05T12:00:00+05:30"

    with pytest.raises(CohortInputError, match="rate_not_published_at_trade_time"):
        calculate_modeled_trade_costs([_fill("ENTRY"), _fill("EXIT")], rates)


def test_oos_cohort_requires_actual_backtest_observation_for_every_calendar_session() -> None:
    sessions = [date(2026, 1, 5) + timedelta(days=index) for index in range(3)]
    decisions = [
        {"ts": datetime.combine(session, datetime.min.time(), tzinfo=IST).replace(hour=10).isoformat()}
        for session in sessions
    ]

    counts = validate_backtest_session_coverage(decisions, sessions)

    assert counts == {session.isoformat(): 1 for session in sessions}

    with pytest.raises(CohortInputError, match="backtest_session_coverage_missing"):
        validate_backtest_session_coverage(decisions[:1] + decisions[2:], sessions)


def test_oos_cohort_rejects_decision_observations_outside_governed_calendar() -> None:
    sessions = [date(2026, 1, 5)]
    decisions = [{"ts": "2026-01-06T10:00:00+05:30"}]

    with pytest.raises(CohortInputError, match="backtest_decision_session_not_in_governed_calendar"):
        validate_backtest_session_coverage(decisions, sessions)


def test_oos_cohort_rejects_sessions_below_snapshot_quality_floor() -> None:
    sessions = [date(2026, 1, 5), date(2026, 1, 6)]
    decisions = [
        {"ts": datetime.combine(session, datetime.min.time(), tzinfo=IST).replace(hour=10).isoformat()}
        for session in sessions
    ]

    with pytest.raises(CohortInputError, match="backtest_session_coverage_below_minimum"):
        validate_backtest_session_coverage(
            decisions,
            sessions,
            minimum_snapshots_per_session=2,
        )


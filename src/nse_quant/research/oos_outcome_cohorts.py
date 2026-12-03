"""Leakage-safe backtest OOS cohorts and fail-closed Indian transaction-cost modelling.

This module is research-only. It never asserts strategy eligibility or execution authority.
Rates are supplied as effective-dated, source-attributed input rows; no statutory rate is
embedded in code. Exit slippage is explicitly modelled from the supplied schedule because
the current backtest exit observations are marks, not broker fills.
"""
from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
LINEAGE_COLUMNS = (
    "strategy_version_id",
    "experiment_family_id",
    "experiment_version_id",
    "backtest_run_id",
)
FILL_COLUMNS = (
    "proposal_id",
    "leg_id",
    "instrument_id",
    "fill_phase",
    "fill_at",
    "exchange",
    "segment",
    "instrument_type",
    "order_side",
    "quantity",
    "price",
    "order_id",
    "fill_kind",
)
RATE_COLUMNS = (
    "charge_code",
    "effective_from",
    "effective_to",
    "exchange",
    "segment",
    "instrument_type",
    "order_side",
    "calculation_basis",
    "rate",
    "cap_amount",
    "taxable_base_codes",
    "schedule_version",
    "source_name",
    "source_url",
    "source_published_at",
)
FEE_ORDER = ("BROKERAGE", "STT", "EXCHANGE_TRANSACTION", "STAMP_DUTY", "SEBI", "GST", "EXIT_SLIPPAGE")


class CohortInputError(ValueError):
    """Raised when OOS cohort or cost inputs cannot be trusted."""


def _aware(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise CohortInputError(f"{field}_missing")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CohortInputError(f"{field}_invalid") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise CohortInputError(f"{field}_must_be_timezone_aware")
    return result


def _finite_positive(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise CohortInputError(f"{field}_invalid")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise CohortInputError(f"{field}_invalid") from exc
    if not math.isfinite(result) or result <= 0:
        raise CohortInputError(f"{field}_must_be_finite_and_positive")
    return result


def _digest(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(payload).hexdigest()


def validate_backtest_session_coverage(
    decisions: list[dict[str, str]],
    session_calendar: list[date],
    *,
    minimum_snapshots_per_session: int = 1,
    timezone: ZoneInfo = IST,
) -> dict[str, int]:
    """Require at least one actual backtest decision snapshot in every governed session.

    This prevents calendar sessions with no backtest observations from being
    counted toward walk-forward train/test window geometry.
    """
    if not decisions:
        raise CohortInputError("backtest_decisions_empty")
    if minimum_snapshots_per_session < 1:
        raise CohortInputError("minimum_snapshots_per_session_must_be_positive")
    if not session_calendar or session_calendar != sorted(set(session_calendar)):
        raise CohortInputError("governed_session_calendar_not_unique_and_chronological")

    expected_sessions = set(session_calendar)
    counts: dict[date, int] = defaultdict(int)
    for row_number, row in enumerate(decisions, start=2):
        stamp = _aware(row.get("ts"), "decision_ts")
        session = stamp.astimezone(timezone).date()
        if session not in expected_sessions:
            raise CohortInputError(f"backtest_decision_session_not_in_governed_calendar_row_{row_number}")
        counts[session] += 1

    missing = [session.isoformat() for session in session_calendar if counts[session] == 0]
    if missing:
        raise CohortInputError("backtest_session_coverage_missing:" + ",".join(missing))
    below_minimum = [
        f"{session.isoformat()}={counts[session]}"
        for session in session_calendar
        if counts[session] < minimum_snapshots_per_session
    ]
    if below_minimum:
        raise CohortInputError(
            "backtest_session_coverage_below_minimum:"
            + ",".join(below_minimum)
        )
    return {session.isoformat(): counts[session] for session in session_calendar}


def build_oos_cohort(
    trades: list[dict[str, str]],
    *,
    minimum_train_sessions: int = 360,
    test_sessions: int = 63,
    step_sessions: int = 63,
    session_calendar: list[date] | None = None,
    timezone: ZoneInfo = IST,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Assign completed trades to non-overlapping chronological OOS test windows.

    Each fold trains only on sessions strictly preceding its test window.
    The governed NSE session calendar is mandatory; trade dates are never used
    to compress gaps or infer missing sessions.
    """
    if minimum_train_sessions < 1 or test_sessions < 1 or step_sessions != test_sessions:
        raise CohortInputError("fold_configuration_invalid_non_overlapping_step_required")
    if not session_calendar:
        raise CohortInputError("governed_session_calendar_required")
    if session_calendar != sorted(set(session_calendar)):
        raise CohortInputError("governed_session_calendar_not_unique_and_chronological")
    if not trades:
        raise CohortInputError("trades_empty")

    seen: set[str] = set()
    parsed: list[tuple[dict[str, str], date]] = []
    lineage_values: dict[str, set[str]] = {key: set() for key in LINEAGE_COLUMNS}
    for index, row in enumerate(trades, start=2):
        proposal_id = row.get("proposal_id", "").strip()
        if not proposal_id or proposal_id in seen:
            raise CohortInputError(f"proposal_id_missing_or_duplicate_row_{index}")
        seen.add(proposal_id)
        opened = _aware(row.get("opened_at"), "opened_at")
        closed = _aware(row.get("closed_at"), "closed_at")
        if closed < opened:
            raise CohortInputError(f"trade_closed_before_opened_row_{index}")
        for key in LINEAGE_COLUMNS:
            value = row.get(key, "").strip()
            if not value:
                raise CohortInputError(f"{key}_missing_row_{index}")
            lineage_values[key].add(value)
        opened_session = opened.astimezone(timezone).date()
        closed_session = closed.astimezone(timezone).date()
        if opened_session not in session_calendar or closed_session not in session_calendar:
            raise CohortInputError(f"trade_date_not_in_governed_session_calendar_row_{index}")
        parsed.append((row, opened_session))

    for key, values in lineage_values.items():
        if len(values) != 1:
            raise CohortInputError(f"{key}_mixed_within_backtest_run")

    sessions = session_calendar
    if len(sessions) < minimum_train_sessions + test_sessions:
        raise CohortInputError("insufficient_unique_sessions_for_first_oos_fold")

    folds: list[dict[str, Any]] = []
    assignments: list[dict[str, Any]] = []
    fold_index = 0
    test_start_index = minimum_train_sessions
    while test_start_index + test_sessions <= len(sessions):
        train = sessions[:test_start_index]
        test = sessions[test_start_index : test_start_index + test_sessions]
        fold_id = "oos-" + _digest(
            {
                "train_start": train[0].isoformat(),
                "train_end": train[-1].isoformat(),
                "test_start": test[0].isoformat(),
                "test_end": test[-1].isoformat(),
                "minimum_train_sessions": minimum_train_sessions,
                "test_sessions": test_sessions,
                "step_sessions": step_sessions,
            }
        )[:16]
        train_end = train[-1]
        train_trade_count = sum(
            1
            for row, opened_session in parsed
            if opened_session <= train_end
            and _aware(row["closed_at"], "closed_at").astimezone(timezone).date() <= train_end
        )
        train_censored_trade_count = sum(
            1
            for row, opened_session in parsed
            if opened_session <= train_end
            and _aware(row["closed_at"], "closed_at").astimezone(timezone).date() > train_end
        )
        fold = {
            "fold_id": fold_id,
            "fold_index": fold_index,
            "train_session_count": len(train),
            "train_trade_count": train_trade_count,
            "train_censored_trade_count": train_censored_trade_count,
            "train_start": train[0].isoformat(),
            "train_end": train[-1].isoformat(),
            "test_session_count": len(test),
            "test_start": test[0].isoformat(),
            "test_end": test[-1].isoformat(),
            "train_precedes_test": train[-1] < test[0],
        }
        if not fold["train_precedes_test"]:
            raise CohortInputError("temporal_leakage_detected")
        folds.append(fold)
        test_set = set(test)
        next_test_start = (
            sessions[test_start_index + test_sessions]
            if test_start_index + test_sessions < len(sessions)
            else None
        )
        for row, session in parsed:
            if session in test_set:
                closed_session = _aware(row["closed_at"], "closed_at").astimezone(timezone).date()
                if closed_session > test[-1]:
                    continue
                if next_test_start is not None and closed_session >= next_test_start:
                    continue
                assignments.append(
                    {
                        **row,
                        "session": session.isoformat(),
                        "fold_id": fold_id,
                        "fold_index": fold_index,
                        "train_start": fold["train_start"],
                        "train_end": fold["train_end"],
                        "test_start": fold["test_start"],
                        "test_end": fold["test_end"],
                        "sample_role": "OUT_OF_SAMPLE_TEST",
                    }
                )
        fold_index += 1
        test_start_index += step_sessions

    if not folds:
        raise CohortInputError("no_complete_oos_fold")
    assigned_ids = [row["proposal_id"] for row in assignments]
    if len(assigned_ids) != len(set(assigned_ids)):
        raise CohortInputError("trade_assigned_to_multiple_oos_folds")
    first_test_start = date.fromisoformat(folds[0]["test_start"])
    last_test_end = date.fromisoformat(folds[-1]["test_end"])
    test_candidates = [row for row, session in parsed if first_test_start <= session <= last_test_end]
    assigned_set = set(assigned_ids)
    first_train_end = date.fromisoformat(folds[0]["train_end"])
    training_trade_count = sum(
        1
        for row, session in parsed
        if session <= first_train_end
        and _aware(row["closed_at"], "closed_at").astimezone(timezone).date() <= first_train_end
    )
    training_censored_trade_count = sum(
        1
        for row, session in parsed
        if session <= first_train_end
        and _aware(row["closed_at"], "closed_at").astimezone(timezone).date() > first_train_end
    )
    trailing_trade_count = sum(1 for _, session in parsed if session > last_test_end)
    assigned_test_ids = assigned_set.intersection(
        candidate["proposal_id"] for candidate in test_candidates
    )
    censored_test_trade_count = len(test_candidates) - len(assigned_test_ids)
    summary = {
        "method": "EXPANDING_WINDOW_CHRONOLOGICAL_WALK_FORWARD",
        "method_version": "backtest-oos-cohort@1",
        "minimum_train_sessions": minimum_train_sessions,
        "test_sessions": test_sessions,
        "step_sessions": step_sessions,
        "session_basis": "caller-supplied governed NSE session calendar",
        "fold_count": len(folds),
        "input_trade_count": len(trades),
        "oos_trade_count": len(assignments),
        "not_assigned_count": len(trades) - len(assignments),
        "training_period_trade_count": training_trade_count,
        "training_censored_trade_count": training_censored_trade_count,
        "censored_test_trade_count": censored_test_trade_count,
        "trailing_partial_window_trade_count": trailing_trade_count,
        "folds": folds,
        "lineage": {key: next(iter(values)) for key, values in lineage_values.items()},
    }
    return assignments, summary


def _rate_for(
    rates: list[dict[str, str]],
    *,
    code: str,
    fill: dict[str, str],
    fill_at: datetime,
) -> dict[str, str]:
    matches = []
    fill_date = fill_at.astimezone(IST).date()
    for row in rates:
        if row["charge_code"].strip().upper() != code:
            continue
        if row["exchange"] not in ("*", fill["exchange"]):
            continue
        if row["segment"] not in ("*", fill["segment"]):
            continue
        if row["instrument_type"] not in ("*", fill["instrument_type"]):
            continue
        if code in ("STT", "STAMP_DUTY") and row["order_side"] in ("ANY", "*"):
            continue
        if row["order_side"] not in ("ANY", "*", fill["order_side"]):
            continue
        start = date.fromisoformat(row["effective_from"])
        effective_to = row.get("effective_to", "").strip()
        end = date.fromisoformat(effective_to) if effective_to else date.max
        if start <= fill_date <= end:
            matches.append(row)
    if len(matches) != 1:
        raise CohortInputError(f"{code.lower()}_rate_missing_or_ambiguous_for_{fill['proposal_id']}")
    row = matches[0]
    for key in ("schedule_version", "source_name", "source_url", "source_published_at"):
        if not row[key].strip():
            raise CohortInputError(f"{code.lower()}_rate_{key}_missing")
    if _aware(row["source_published_at"], "rate_source_published_at") > fill_at:
        raise CohortInputError(f"{code.lower()}_rate_not_published_at_trade_time")
    return row


def calculate_modeled_trade_costs(
    fills: list[dict[str, str]],
    rates: list[dict[str, str]],
) -> dict[str, dict[str, Any]]:
    """Calculate cost estimates from leg/order-level fills and effective-dated rates.

    One row represents one leg/order fill. Entry prices must already include the
    backtest's entry-slippage adjustment. Exit rows must be marked as
    EXIT_MARK_ESTIMATE; their slippage is modelled, not an actual broker fill.
    """
    for row_number, row in enumerate(fills, start=2):
        missing = [key for key in FILL_COLUMNS if not row.get(key, "").strip()]
        if missing:
            raise CohortInputError(f"fill_columns_missing_row_{row_number}:{','.join(missing)}")
        if row["fill_phase"] not in ("ENTRY", "EXIT"):
            raise CohortInputError(f"fill_phase_invalid_row_{row_number}")
        expected_kind = "SIMULATED_ENTRY_FILL" if row["fill_phase"] == "ENTRY" else "EXIT_MARK_ESTIMATE"
        if row["fill_kind"] != expected_kind:
            raise CohortInputError(f"fill_kind_mismatch_row_{row_number}")
        if row["order_side"] not in ("BUY", "SELL"):
            raise CohortInputError(f"order_side_invalid_row_{row_number}")
        quantity = _finite_positive(row["quantity"], "fill_quantity")
        if not quantity.is_integer():
            raise CohortInputError(f"fill_quantity_must_be_integer_row_{row_number}")
        _finite_positive(row["price"], "fill_price")
        if not row["order_id"].strip():
            raise CohortInputError(f"order_id_missing_row_{row_number}")

    for row_number, row in enumerate(rates, start=2):
        optional = {"effective_to", "cap_amount", "taxable_base_codes"}
        missing = [key for key in RATE_COLUMNS if key not in optional and not row.get(key, "").strip()]
        if missing:
            raise CohortInputError(f"rate_columns_missing_row_{row_number}:{','.join(missing)}")
        try:
            rate = float(row["rate"])
            effective_from = date.fromisoformat(row["effective_from"])
            effective_to_value = row.get("effective_to", "").strip()
            effective_to = date.fromisoformat(effective_to_value) if effective_to_value else date.max
            if effective_to < effective_from:
                raise CohortInputError(f"rate_effective_window_invalid_row_{row_number}")
            _aware(row["source_published_at"], "rate_source_published_at")
        except ValueError as exc:
            raise CohortInputError(f"rate_row_invalid_{row_number}") from exc
        if not math.isfinite(rate) or rate < 0:
            raise CohortInputError(f"rate_value_invalid_row_{row_number}")
        if row["calculation_basis"] == "TURNOVER_PERCENT_CAPPED":
            try:
                cap_amount = float(row.get("cap_amount", ""))
            except ValueError as exc:
                raise CohortInputError(f"rate_cap_amount_invalid_row_{row_number}") from exc
            if not math.isfinite(cap_amount) or cap_amount <= 0:
                raise CohortInputError(f"rate_cap_amount_invalid_row_{row_number}")
        if row["calculation_basis"] not in (
            "TURNOVER_PERCENT",
            "TURNOVER_PERCENT_CAPPED",
            "FLAT_PER_ORDER",
            "TAXABLE_BASE_PERCENT",
            "TURNOVER_BPS",
            "TURNOVER_PER_CRORE",
        ):
            raise CohortInputError(f"rate_basis_invalid_row_{row_number}")

    seen_orders: set[tuple[str, str, str]] = set()
    by_trade: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "total_cost": 0.0,
            "charge_totals": defaultdict(float),
            "fill_count": 0,
            "schedule_versions": set(),
            "sources": set(),
            "exit_slippage_estimate": 0.0,
        }
    )
    by_leg_phase: set[tuple[str, str, str]] = set()
    leg_observations: dict[tuple[str, str], dict[str, dict[str, Any]]] = defaultdict(dict)
    for fill in fills:
        trade_id = fill["proposal_id"]
        phase = fill["fill_phase"]
        leg_id = fill["leg_id"]
        leg_phase = (trade_id, leg_id, phase)
        if leg_phase in by_leg_phase:
            raise CohortInputError("duplicate_leg_phase_fill_requires_partial_fill_reconciliation")
        by_leg_phase.add(leg_phase)
        stamp = _aware(fill["fill_at"], "fill_at")
        leg_observations[(trade_id, leg_id)][phase] = {
            "stamp": stamp,
            "side": fill["order_side"],
            "instrument_id": fill["instrument_id"],
            "exchange": fill["exchange"],
            "segment": fill["segment"],
            "instrument_type": fill["instrument_type"],
        }
        order_key = (trade_id, phase, fill["order_id"])
        if order_key in seen_orders:
            raise CohortInputError("duplicate_order_id_fill_requires_partial_fill_reconciliation")
        seen_orders.add(order_key)
        turnover = _finite_positive(fill["quantity"], "fill_quantity") * _finite_positive(
            fill["price"], "fill_price"
        )
        record = by_trade[trade_id]
        record["fill_count"] += 1
        calculated: dict[str, float] = {}
        for code in FEE_ORDER:
            if code == "EXIT_SLIPPAGE" and phase != "EXIT":
                continue
            rate_row = _rate_for(rates, code=code, fill=fill, fill_at=stamp)
            rate = float(rate_row["rate"])
            basis = rate_row["calculation_basis"]
            if code == "EXIT_SLIPPAGE":
                if basis != "TURNOVER_BPS":
                    raise CohortInputError("exit_slippage_rate_must_use_turnover_bps")
                amount = turnover * rate / 10_000
                record["exit_slippage_estimate"] += amount
            elif basis == "TURNOVER_PERCENT":
                amount = turnover * rate / 100
            elif basis == "TURNOVER_PERCENT_CAPPED":
                cap_amount = float(rate_row["cap_amount"])
                amount = min(turnover * rate / 100, cap_amount)
            elif basis == "FLAT_PER_ORDER":
                amount = rate
            elif basis == "TURNOVER_BPS":
                amount = turnover * rate / 10_000
            elif basis == "TURNOVER_PER_CRORE":
                amount = turnover * rate / 10_000_000
            elif basis == "TAXABLE_BASE_PERCENT":
                bases = [item for item in rate_row.get("taxable_base_codes", "").split("|") if item]
                if not bases:
                    raise CohortInputError("taxable_base_codes_missing")
                absent = [item for item in bases if item not in calculated]
                if absent:
                    raise CohortInputError("taxable_base_charge_not_calculated")
                amount = sum(calculated[item] for item in bases) * rate / 100
            else:
                raise CohortInputError("unsupported_cost_calculation_basis")
            if not math.isfinite(amount) or amount < 0:
                raise CohortInputError("calculated_cost_invalid")
            calculated[code] = amount
            record["charge_totals"][code] += amount
            record["total_cost"] += amount
            record["schedule_versions"].add(rate_row["schedule_version"])
            record["sources"].add(
                (rate_row["source_name"], rate_row["source_url"], rate_row["source_published_at"])
            )

    for (trade_id, leg_id), phases in leg_observations.items():
        if set(phases) != {"ENTRY", "EXIT"}:
            raise CohortInputError(f"entry_exit_leg_coverage_mismatch_for_{trade_id}")
        entry = phases["ENTRY"]
        exit_fill = phases["EXIT"]
        if exit_fill["stamp"] <= entry["stamp"]:
            raise CohortInputError(f"exit_fill_not_after_entry_for_{trade_id}")
        if exit_fill["side"] == entry["side"]:
            raise CohortInputError(f"entry_exit_order_side_not_opposite_for_{trade_id}")
        for key in ("instrument_id", "exchange", "segment", "instrument_type"):
            if exit_fill[key] != entry[key]:
                raise CohortInputError(f"entry_exit_instrument_identity_mismatch_for_{trade_id}")

    results: dict[str, dict[str, Any]] = {}
    for trade_id, record in by_trade.items():
        if not any(key[0] == trade_id and key[2] == "ENTRY" for key in by_leg_phase):
            raise CohortInputError(f"entry_fills_missing_for_{trade_id}")
        if not any(key[0] == trade_id and key[2] == "EXIT" for key in by_leg_phase):
            raise CohortInputError(f"exit_fills_missing_for_{trade_id}")
        entry_legs = {key[1] for key in by_leg_phase if key[0] == trade_id and key[2] == "ENTRY"}
        exit_legs = {key[1] for key in by_leg_phase if key[0] == trade_id and key[2] == "EXIT"}
        if entry_legs != exit_legs:
            raise CohortInputError(f"entry_exit_leg_coverage_mismatch_for_{trade_id}")
        results[trade_id] = {
            "modeled_cost_total": round(record["total_cost"], 8),
            "modeled_charge_totals": {key: round(value, 8) for key, value in sorted(record["charge_totals"].items())},
            "modeled_exit_slippage": round(record["exit_slippage_estimate"], 8),
            "fill_count": record["fill_count"],
            "cost_model_status": "COMPLETE_ESTIMATED_EXIT_MARK_NOT_EXECUTED_FILL",
            "actual_net_pnl_available": False,
            "schedule_versions": sorted(record["schedule_versions"]),
            "rate_sources": [
                {"source_name": name, "source_url": url, "source_published_at": published}
                for name, url, published in sorted(record["sources"])
            ],
        }
    return results


def attach_modeled_costs(
    assignments: list[dict[str, Any]],
    costs: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach modeled costs without dropping unresolved outcomes or inventing net P&L."""
    output: list[dict[str, Any]] = []
    for row in assignments:
        trade_id = str(row["proposal_id"])
        if trade_id not in costs:
            raise CohortInputError(f"modeled_cost_assessment_missing_for_{trade_id}")
        cost = costs[trade_id]
        if cost.get("cost_model_status") != "COMPLETE_ESTIMATED_EXIT_MARK_NOT_EXECUTED_FILL":
            output.append(
                {
                    **row,
                    **cost,
                    "modeled_cost_available": False,
                    "modeled_net_pnl": None,
                    "modeled_net_pnl_is_estimate": False,
                    "actual_net_pnl": None,
                    "actual_net_pnl_available": False,
                    "decision_eligibility_asserted": False,
                    "execution_authorized": False,
                }
            )
            continue
        try:
            gross = float(row["gross_realized_pnl"])
        except (KeyError, TypeError, ValueError) as exc:
            raise CohortInputError(f"gross_realized_pnl_missing_for_{trade_id}") from exc
        if not math.isfinite(gross):
            raise CohortInputError(f"gross_realized_pnl_invalid_for_{trade_id}")
        output.append(
            {
                **row,
                **cost,
                "modeled_cost_available": True,
                "modeled_net_pnl": round(gross - float(cost["modeled_cost_total"]), 8),
                "modeled_net_pnl_is_estimate": True,
                "actual_net_pnl": None,
                "actual_net_pnl_available": False,
                "decision_eligibility_asserted": False,
                "execution_authorized": False,
            }
        )
    return output

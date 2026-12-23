"""Outcome labels from the exact sequential backtest exit lifecycle.

These labels consume closed BacktestTrade records. They do not infer option
spread exits from underlying OHLC bars and do not change strategy execution.
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass
from typing import Any

from nse_quant.core.models import ExitReason

OUTCOME_LABELS = frozenset({"TARGET_FIRST", "STOP_FIRST", "TIME_EXIT", "AMBIGUOUS", "UNRESOLVED"})


@dataclass(frozen=True)
class BacktestOutcome:
    proposal_id: str
    opened_at: Any
    closed_at: Any | None
    label: str
    exit_reason: str | None
    gross_realized_pnl: float | None
    target_triggered_at_exit: bool
    stop_triggered_at_exit: bool
    exit_mark_current: bool
    cost_model_status: str = "ENTRY_SLIPPAGE_ONLY_FEES_AND_EXIT_SLIPPAGE_NOT_MODELED"


def classify_backtest_trade(trade: Any) -> BacktestOutcome:
    """Classify one completed backtest trade using portfolio exit semantics."""
    proposal = getattr(trade, "proposal", None)
    proposal_id = str(getattr(trade, "proposal_id", "") or "")
    opened_at = getattr(trade, "opened_at", None)
    closed_at = getattr(trade, "closed_at", None)
    exit_reason_value = getattr(trade, "exit_reason", None)
    exit_reason = (
        exit_reason_value.value
        if isinstance(exit_reason_value, ExitReason)
        else str(exit_reason_value)
        if exit_reason_value is not None
        else None
    )
    pnl_value = getattr(trade, "realized_pnl", None)
    mark_time = getattr(trade, "last_marked_at", None)
    mark_current = mark_time is not None and closed_at is not None and mark_time == closed_at
    pnl = (
        float(pnl_value)
        if mark_current
        and isinstance(pnl_value, (int, float))
        and not isinstance(pnl_value, bool)
        and math.isfinite(float(pnl_value))
        else None
    )

    target_triggered = False
    stop_triggered = False
    if proposal is not None and mark_current and closed_at is not None:
        raw_entry_credit = getattr(trade, "entry_credit", 0.0)
        raw_exit_value = getattr(trade, "exit_debit", 0.0)
        if raw_entry_credit is not None and raw_exit_value is not None:
            entry_credit = float(raw_entry_credit)
            exit_value = float(raw_exit_value)
        target = getattr(proposal, "target_price", None)
        stop = getattr(proposal, "stop_loss_price", None)
        if all(math.isfinite(value) for value in (entry_credit, exit_value)):
            if entry_credit > 0:
                target_triggered = target is not None and exit_value <= float(target)
                stop_triggered = stop is not None and exit_value >= float(stop)
            elif entry_credit < 0:
                current_pnl = -exit_value - (-entry_credit)
                target_triggered = target is not None and current_pnl >= float(target)
                stop_triggered = stop is not None and current_pnl <= -float(stop)

    if closed_at is None or exit_reason is None:
        label = "UNRESOLVED"
    elif target_triggered and stop_triggered:
        # A malformed/overlapping target-stop contract cannot be assigned an
        # ordered outcome from a single observed exit mark.
        label = "AMBIGUOUS"
    elif exit_reason == ExitReason.TARGET_PROFIT.value and target_triggered and mark_current:
        label = "TARGET_FIRST"
    elif exit_reason == ExitReason.STOP_LOSS.value and stop_triggered and mark_current:
        label = "STOP_FIRST"
    elif exit_reason in {
        ExitReason.EXPIRY_FORCE_CLOSE.value,
        ExitReason.EOD_FORCE_CLOSE.value,
    }:
        label = "TIME_EXIT"
    else:
        # IV collapse, expected-move exits, manual/risk exits, or a mismatch
        # between persisted exit reason and threshold mark are not target/stop
        # outcomes and must not be silently relabelled.
        label = "UNRESOLVED"

    return BacktestOutcome(
        proposal_id=proposal_id,
        opened_at=opened_at,
        closed_at=closed_at,
        label=label,
        exit_reason=exit_reason,
        gross_realized_pnl=pnl,
        target_triggered_at_exit=bool(target_triggered),
        stop_triggered_at_exit=bool(stop_triggered),
        exit_mark_current=bool(mark_current),
    )


def summarize_backtest_outcomes(outcomes: list[BacktestOutcome]) -> dict[str, Any]:
    """Summarize labels and gross P&L without claiming a complete cost model."""
    counts = Counter(item.label for item in outcomes)
    pnl_values = [
        item.gross_realized_pnl
        for item in outcomes
        if item.gross_realized_pnl is not None and math.isfinite(item.gross_realized_pnl)
    ]
    return {
        "trade_count": len(outcomes),
        "label_counts": {label: counts.get(label, 0) for label in sorted(OUTCOME_LABELS)},
        "resolved_target_stop_count": counts.get("TARGET_FIRST", 0) + counts.get("STOP_FIRST", 0),
        "gross_realized_pnl": sum(pnl_values),
        "gross_pnl_observations": len(pnl_values),
        "net_pnl_available": False,
        "cost_model_status": "ENTRY_SLIPPAGE_ONLY_FEES_AND_EXIT_SLIPPAGE_NOT_MODELED",
        "diagnostic_only": True,
        "decision_eligibility_asserted": False,
    }

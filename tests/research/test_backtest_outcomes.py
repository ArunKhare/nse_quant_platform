from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from nse_quant.core.models import ExitReason
from nse_quant.research.backtest_outcomes import (
    classify_backtest_trade,
    summarize_backtest_outcomes,
)


def _trade(
    *,
    exit_reason: ExitReason,
    entry_credit: float = 100.0,
    exit_debit: float = 50.0,
    target: float = 50.0,
    stop: float = 200.0,
) -> SimpleNamespace:
    return SimpleNamespace(
        proposal_id="proposal-1",
        proposal=SimpleNamespace(target_price=target, stop_loss_price=stop),
        opened_at=datetime(2026, 1, 1, tzinfo=UTC),
        closed_at=datetime(2026, 1, 1, 10, tzinfo=UTC),
        last_marked_at=datetime(2026, 1, 1, 10, tzinfo=UTC),
        entry_credit=entry_credit,
        exit_debit=exit_debit,
        realized_pnl=entry_credit-exit_debit,
        exit_reason=exit_reason,
    )


def test_target_first_uses_actual_backtest_target_exit_mark() -> None:
    result = classify_backtest_trade(
        _trade(exit_reason=ExitReason.TARGET_PROFIT, exit_debit=50.0)
    )

    assert result.label == "TARGET_FIRST"
    assert result.target_triggered_at_exit is True
    assert result.stop_triggered_at_exit is False


def test_stop_first_uses_actual_backtest_stop_exit_mark() -> None:
    result = classify_backtest_trade(
        _trade(exit_reason=ExitReason.STOP_LOSS, exit_debit=200.0)
    )

    assert result.label == "STOP_FIRST"
    assert result.target_triggered_at_exit is False
    assert result.stop_triggered_at_exit is True


def test_overlapping_target_stop_contract_is_ambiguous() -> None:
    result = classify_backtest_trade(
        _trade(
            exit_reason=ExitReason.TARGET_PROFIT,
            exit_debit=100.0,
            target=150.0,
            stop=90.0,
        )
    )

    assert result.label == "AMBIGUOUS"
    assert result.target_triggered_at_exit is True
    assert result.stop_triggered_at_exit is True


def test_time_exit_and_non_target_stop_exits_are_not_mislabelled() -> None:
    time_exit = classify_backtest_trade(
        _trade(exit_reason=ExitReason.EOD_FORCE_CLOSE, exit_debit=80.0)
    )
    other_exit = classify_backtest_trade(
        _trade(exit_reason=ExitReason.IV_COLLAPSE, exit_debit=80.0)
    )

    assert time_exit.label == "TIME_EXIT"
    assert other_exit.label == "UNRESOLVED"


def test_summary_discloses_incomplete_cost_model() -> None:
    outcomes = [
        classify_backtest_trade(_trade(exit_reason=ExitReason.TARGET_PROFIT)),
        classify_backtest_trade(_trade(exit_reason=ExitReason.STOP_LOSS, exit_debit=200.0)),
    ]
    summary = summarize_backtest_outcomes(outcomes)

    assert summary["trade_count"] == 2
    assert summary["label_counts"]["TARGET_FIRST"] == 1
    assert summary["label_counts"]["STOP_FIRST"] == 1
    assert summary["net_pnl_available"] is False
    assert summary["decision_eligibility_asserted"] is False



def test_stale_exit_mark_cannot_become_target_stop_label_or_pnl() -> None:
    trade = _trade(exit_reason=ExitReason.TARGET_PROFIT, exit_debit=50.0)
    trade.last_marked_at = datetime(2026, 1, 1, 9, 59, tzinfo=UTC)

    result = classify_backtest_trade(trade)

    assert result.label == "UNRESOLVED"
    assert result.exit_mark_current is False
    assert result.gross_realized_pnl is None

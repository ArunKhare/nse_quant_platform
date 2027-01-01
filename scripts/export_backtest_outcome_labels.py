"""Export target/stop/time labels from a completed BacktestEngine trades.csv."""

from __future__ import annotations

import argparse
import csv
import hashlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from nse_quant.data_platform import json_codec
from nse_quant.research.backtest_outcomes import (
    classify_backtest_trade,
    summarize_backtest_outcomes,
)

REQUIRED_COLUMNS = {
    "proposal_id",
    "opened_at",
    "closed_at",
    "last_marked_at",
    "entry_credit",
    "exit_debit",
    "realized_pnl",
    "exit_reason",
    "proposal_target_price",
    "proposal_stop_loss_price",
}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", required=True, type=Path, help="BacktestEngine trades.csv")
    parser.add_argument("--output", required=True, type=Path, help="Outcome label CSV")
    parser.add_argument("--manifest", required=True, type=Path, help="Outcome manifest JSON")
    return parser


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _optional_float(row: dict[str, str], key: str) -> float | None:
    value = row.get(key, "").strip()
    return float(value) if value else None


def export(args: argparse.Namespace) -> dict[str, Any]:
    if not args.trades.is_file():
        raise FileNotFoundError(args.trades)
    paths = {args.trades.resolve(), args.output.resolve(), args.manifest.resolve()}
    if len(paths) != 3:
        raise ValueError("outcome_input_and_output_paths_must_be_distinct")

    output_rows: list[dict[str, Any]] = []
    outcomes = []
    with args.trades.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = sorted(REQUIRED_COLUMNS - set(reader.fieldnames or ()))
        if missing:
            raise ValueError(f"backtest_trades_missing_columns:{','.join(missing)}")
        for line_number, row in enumerate(reader, start=2):
            try:
                proposal = SimpleNamespace(
                    target_price=_optional_float(row, "proposal_target_price"),
                    stop_loss_price=_optional_float(row, "proposal_stop_loss_price"),
                )
                trade = SimpleNamespace(
                    proposal_id=row["proposal_id"],
                    proposal=proposal,
                    opened_at=row["opened_at"],
                    closed_at=row["closed_at"] or None,
                    last_marked_at=row["last_marked_at"] or None,
                    entry_credit=float(row["entry_credit"]),
                    exit_debit=float(row["exit_debit"]),
                    realized_pnl=float(row["realized_pnl"]),
                    exit_reason=row["exit_reason"] or None,
                )
                outcome = classify_backtest_trade(trade)
                outcomes.append(outcome)
                output_rows.append(
                    {
                        "proposal_id": outcome.proposal_id,
                        "backtest_run_id": row.get("backtest_run_id", ""),
                        "strategy_version_id": row.get("strategy_version_id", ""),
                        "experiment_family_id": row.get("experiment_family_id", ""),
                        "experiment_version_id": row.get("experiment_version_id", ""),
                        "backtest_start_date": row.get("backtest_start_date", ""),
                        "backtest_end_date": row.get("backtest_end_date", ""),
                        "opened_at": outcome.opened_at,
                        "closed_at": outcome.closed_at,
                        "last_marked_at": trade.last_marked_at,
                        "exit_reason": outcome.exit_reason,
                        "outcome_label": outcome.label,
                        "entry_credit": trade.entry_credit,
                        "exit_debit": trade.exit_debit,
                        "gross_realized_pnl": outcome.gross_realized_pnl,
                        "target_triggered_at_exit": outcome.target_triggered_at_exit,
                        "stop_triggered_at_exit": outcome.stop_triggered_at_exit,
                        "exit_mark_current": outcome.exit_mark_current,
                        "cost_model_status": outcome.cost_model_status,
                    }
                )
            except (TypeError, ValueError, KeyError) as exc:
                raise ValueError(f"invalid_backtest_trade_row:{line_number}") from exc

    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    columns = [
        "proposal_id",
        "backtest_run_id",
        "strategy_version_id",
        "experiment_family_id",
        "experiment_version_id",
        "backtest_start_date",
        "backtest_end_date",
        "opened_at",
        "closed_at",
        "last_marked_at",
        "exit_reason",
        "outcome_label",
        "entry_credit",
        "exit_debit",
        "gross_realized_pnl",
        "target_triggered_at_exit",
        "stop_triggered_at_exit",
        "exit_mark_current",
        "cost_model_status",
    ]
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="raise")
        writer.writeheader()
        writer.writerows(output_rows)
    temporary.replace(args.output)

    summary = summarize_backtest_outcomes(outcomes)
    manifest = {
        "version": "backtest_outcome_labels@1",
        "input_trades_csv": {"path": str(args.trades), "sha256": _sha(args.trades)},
        "output_csv": {"path": str(args.output), "sha256": _sha(args.output), "rows": len(output_rows)},
        "summary": summary,
        "mode": "diagnostic_only",
        "walk_forward_split_performed": False,
        "label_resolution": "first qualifying exit condition at the BacktestEngine snapshot \
            evaluation cadence; no intrabar path reconstruction",
        "decision_eligibility_asserted": False,
        "paper_trading_approval_asserted": False,
        "live_execution_authorized": False,
    }
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.write_text(json_codec.dumps_pretty(manifest) + "\n", encoding="utf-8")
    return manifest


def main() -> int:
    args = _parser().parse_args()
    manifest = export(args)
    print(f"trades={manifest['summary']['trade_count']}")
    print(f"labels={args.output}")
    print(f"manifest={args.manifest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

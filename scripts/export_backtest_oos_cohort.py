"""Export leakage-safe walk-forward OOS backtest cohorts with governed modeled costs."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform import json_codec
from nse_quant.research.oos_outcome_cohorts import (
    FILL_COLUMNS,
    LINEAGE_COLUMNS,
    RATE_COLUMNS,
    CohortInputError,
    attach_modeled_costs,
    build_oos_cohort,
    calculate_modeled_trade_costs,
    validate_backtest_session_coverage,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--trades",
        required=True,
        type=Path,
        help="Outcome-label CSV exported from export_backtest_outcome_labels.py",
    )
    parser.add_argument("--fills", required=True, type=Path, help="Leg/order-level entry and exit observations CSV")
    parser.add_argument(
        "--decisions",
        required=True,
        type=Path,
        help="BacktestEngine decisions.csv; verifies actual session coverage",
    )
    parser.add_argument(
        "--rates",
        required=True,
        type=Path,
        help="Effective-dated, source-attributed charge schedule CSV",
    )
    parser.add_argument(
        "--sessions",
        required=True,
        type=Path,
        help="Governed NSE session calendar CSV with a session column",
    )
    parser.add_argument(
        "--lineage",
        required=True,
        type=Path,
        help="JSON with strategy_version_id, experiment_family_id, experiment_version_id and backtest_run_id",
    )
    parser.add_argument("--output", required=True, type=Path, help="OOS cohort CSV")
    parser.add_argument("--manifest", required=True, type=Path, help="Cohort manifest JSON")
    parser.add_argument("--train-sessions", type=int, default=360)
    parser.add_argument("--test-sessions", type=int, default=63)
    parser.add_argument("--minimum-snapshots-per-session", type=int, default=100)
    return parser


def _read_csv(path: Path, required_columns: tuple[str, ...] = ()) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = sorted(set(required_columns) - set(reader.fieldnames or ()))
        if missing:
            raise CohortInputError(f"csv_columns_missing:{path.name}:{','.join(missing)}")
        return list(reader)


def _aware(value: str, field: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CohortInputError(f"{field}_invalid") from exc
    if stamp.tzinfo is None or stamp.utcoffset() is None:
        raise CohortInputError(f"{field}_must_be_timezone_aware")
    return stamp


def _sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        raise CohortInputError("oos_cohort_has_no_test_trades")
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = list(dict.fromkeys(key for row in rows for key in row))
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="raise")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    key: json_codec.dumps_pretty(value, indent=None) if isinstance(value, (dict, list)) else value
                    for key, value in row.items()
                }
            )
    temporary.replace(path)


def export(args: argparse.Namespace) -> dict[str, Any]:
    paths = (args.trades, args.fills, args.rates, args.sessions, args.lineage, args.decisions)
    for path in paths:
        if not path.is_file():
            raise FileNotFoundError(path)
    outputs = {args.output.resolve(), args.manifest.resolve()}
    if len(outputs) != 2 or outputs.intersection(path.resolve() for path in paths):
        raise CohortInputError("input_and_output_paths_must_be_distinct")

    trades = _read_csv(
        args.trades,
        (
            "proposal_id",
            "backtest_run_id",
            "opened_at",
            "closed_at",
            "last_marked_at",
            "exit_mark_current",
            "gross_realized_pnl",
            "backtest_start_date",
            "backtest_end_date",
            *LINEAGE_COLUMNS,
        ),
    )
    fills = _read_csv(args.fills, FILL_COLUMNS)
    rates = _read_csv(args.rates, RATE_COLUMNS)
    session_rows = _read_csv(args.sessions, ("session",))
    decisions = _read_csv(args.decisions, ("ts",))
    if not session_rows:
        raise CohortInputError("session_calendar_empty")
    session_calendar = [date.fromisoformat(row["session"]) for row in session_rows]
    start_dates = {date.fromisoformat(row["backtest_start_date"]) for row in trades}
    end_dates = {date.fromisoformat(row["backtest_end_date"]) for row in trades}
    if len(start_dates) != 1 or len(end_dates) != 1:
        raise CohortInputError("backtest_date_range_mixed_within_run")
    backtest_start = next(iter(start_dates))
    backtest_end = next(iter(end_dates))
    if backtest_end < backtest_start:
        raise CohortInputError("backtest_date_range_invalid")
    sessions = [session for session in session_calendar if backtest_start <= session <= backtest_end]
    if not sessions:
        raise CohortInputError("nse_calendar_does_not_overlap_backtest_date_range")
    session_snapshot_counts = validate_backtest_session_coverage(
        decisions,
        sessions,
        minimum_snapshots_per_session=args.minimum_snapshots_per_session,
    )
    lineage = json.loads(args.lineage.read_text(encoding="utf-8"))
    lineage_fields = LINEAGE_COLUMNS
    if not isinstance(lineage, dict) or any(
        not isinstance(lineage.get(key), str) or not lineage[key].strip() for key in lineage_fields
    ):
        raise CohortInputError("lineage_manifest_missing_required_identity")
    for row in trades:
        if row.get("backtest_run_id", "").strip() != lineage["backtest_run_id"]:
            raise CohortInputError("backtest_run_id_does_not_match_lineage_manifest")
        for key in lineage_fields:
            if row.get(key, "").strip() != lineage[key]:
                raise CohortInputError(f"trade_lineage_conflicts_with_manifest:{key}")
    fills_by_trade: dict[str, list[dict[str, str]]] = {}
    for fill in fills:
        fills_by_trade.setdefault(fill.get("proposal_id", ""), []).append(fill)
    trade_ids = {row["proposal_id"] for row in trades}
    if set(fills_by_trade) - trade_ids:
        raise CohortInputError("leg_fills_contain_unknown_backtest_trade")
    costs: dict[str, dict[str, Any]] = {}
    for trade in trades:
        trade_id = trade.get("proposal_id", "")
        trade_fills = fills_by_trade.get(trade_id, [])
        unavailable_reason: str | None = None
        if trade.get("exit_mark_current", "").strip().lower() != "true":
            unavailable_reason = "trade_exit_mark_not_current"
        elif not trade.get("gross_realized_pnl", "").strip():
            unavailable_reason = "gross_realized_pnl_unavailable"
        else:
            try:
                opened = _aware(trade.get("opened_at", ""), "opened_at")
                closed = _aware(trade.get("closed_at", ""), "closed_at")
                last_marked = _aware(trade.get("last_marked_at", ""), "last_marked_at")
                if last_marked != closed:
                    unavailable_reason = "trade_exit_mark_timestamp_not_equal_close"
                else:
                    entry_times = {
                        _aware(fill["fill_at"], "entry_fill_at")
                        for fill in trade_fills
                        if fill.get("fill_phase") == "ENTRY"
                    }
                    exit_times = {
                        _aware(fill["fill_at"], "exit_fill_at")
                        for fill in trade_fills
                        if fill.get("fill_phase") == "EXIT"
                    }
                    if entry_times != {opened} or exit_times != {closed}:
                        unavailable_reason = "leg_fill_timestamps_do_not_match_trade_lifecycle"
            except (KeyError, CohortInputError) as exc:
                unavailable_reason = str(exc)
        if unavailable_reason is None:
            try:
                trade_cost = calculate_modeled_trade_costs(trade_fills, rates)
                if trade_id not in trade_cost:
                    unavailable_reason = "leg_fill_cost_result_missing"
                else:
                    costs[trade_id] = trade_cost[trade_id]
            except CohortInputError as exc:
                unavailable_reason = str(exc)
        if unavailable_reason is not None:
            costs[trade_id] = {
                "cost_model_status": "UNAVAILABLE",
                "cost_model_reason": unavailable_reason,
                "modeled_cost_total": None,
                "modeled_charge_totals": {},
                "modeled_exit_slippage": None,
                "fill_count": len(trade_fills),
                "actual_net_pnl_available": False,
                "schedule_versions": [],
                "rate_sources": [],
            }
    assignments, cohort_summary = build_oos_cohort(
        trades,
        minimum_train_sessions=args.train_sessions,
        test_sessions=args.test_sessions,
        step_sessions=args.test_sessions,
        session_calendar=sessions,
    )
    rows = attach_modeled_costs(assignments, costs)
    cost_available_count = sum(1 for row in rows if row["modeled_cost_available"])
    cost_unavailable_count = len(rows) - cost_available_count
    _write_csv(args.output, rows)

    manifest = {
        "version": "backtest-oos-outcome-cohort@1",
        "mode": "diagnostic_only",
        "method": cohort_summary["method"],
        "method_version": cohort_summary["method_version"],
        "fold_configuration": {
            "minimum_train_sessions": args.train_sessions,
            "test_sessions": args.test_sessions,
            "step_sessions": args.test_sessions,
        },
        "cohort_summary": cohort_summary,
        "backtest_date_range": {
            "start_date": backtest_start.isoformat(),
            "end_date": backtest_end.isoformat(),
        },
        "inputs": {
            "trades_csv": {"path": str(args.trades), "sha256": _sha(args.trades), "rows": len(trades)},
            "leg_fills_csv": {"path": str(args.fills), "sha256": _sha(args.fills), "rows": len(fills)},
            "decisions_csv": {"path": str(args.decisions), "sha256": _sha(args.decisions), "rows": len(decisions)},
            "backtest_session_coverage": {
                "observed_session_count": len(session_snapshot_counts),
                "required_snapshots_per_session": args.minimum_snapshots_per_session,
                "minimum_observed_snapshots_per_session": min(session_snapshot_counts.values()),
                "maximum_snapshots_per_session": max(session_snapshot_counts.values()),
                "snapshot_counts": session_snapshot_counts,
            },
            "effective_dated_rates_csv": {"path": str(args.rates), "sha256": _sha(args.rates), "rows": len(rates)},
            "nse_sessions_csv": {"path": str(args.sessions), "sha256": _sha(args.sessions), "rows": len(sessions)},
            "lineage_json": {"path": str(args.lineage), "sha256": _sha(args.lineage)},
        },
        "output": {"path": str(args.output), "sha256": _sha(args.output), "rows": len(rows)},
        "cost_model": {
            "method_version": "india-options-cost-schedule@1",
            "required_charge_codes": [
                "BROKERAGE",
                "STT",
                "EXCHANGE_TRANSACTION",
                "STAMP_DUTY",
                "SEBI",
                "GST",
                "EXIT_SLIPPAGE",
            ],
            "order_model": (
                "synthetic one order per leg per phase; brokerage is modeled per leg/order "
                "and is not a broker execution record"
            ),
            "entry_slippage": "already reflected in the backtest entry prices; not charged again",
            "exit_slippage": "estimated from the effective-dated schedule against exit marks, not executed fills",
            "actual_net_pnl_available": False,
            "modeled_net_pnl_is_estimate": True,
            "missing_rates_or_fills": "mark affected trade net P&L unavailable; never assume zero",
            "oos_modeled_cost_available_count": cost_available_count,
            "oos_modeled_cost_unavailable_count": cost_unavailable_count,
        },
        "decision_eligibility_asserted": False,
        "paper_trading_approval_asserted": False,
        "execution_authorized": False,
        "live_execution_authorized": False,
    }
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.manifest.with_suffix(args.manifest.suffix + ".tmp")
    temporary.write_text(json_codec.dumps_pretty(manifest) + "\n", encoding="utf-8")
    temporary.replace(args.manifest)
    return manifest


def main() -> int:
    args = _parser().parse_args()
    manifest = export(args)
    summary = manifest["cohort_summary"]
    print(f"folds={summary['fold_count']} oos_trades={summary['oos_trade_count']}")
    print(f"cohort={args.output}")
    print(f"manifest={args.manifest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

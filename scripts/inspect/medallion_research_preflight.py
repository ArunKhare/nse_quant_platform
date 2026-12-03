"""Emit a read-only Medallion research-readiness preflight JSON report."""
from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.research.medallion_research_readiness import build_research_preflight_report


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--medallion-db", required=True, type=Path)
    parser.add_argument("--strategy-id", required=True)
    parser.add_argument("--underlying", required=True)
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    parser.add_argument("--instrument-token", type=int)
    parser.add_argument("--settings", type=Path)
    parser.add_argument(
        "--decisions-db", type=Path,
        help="Existing decisions.duckdb, opened read-only",
    )
    parser.add_argument(
        "--backtest-artifact-dir", type=Path,
        help="Existing BacktestEngine.save run directory",
    )
    parser.add_argument("--output", type=Path)
    return parser


def main() -> int:
    args = _parser().parse_args()
    database = args.medallion_db.expanduser()
    if database.is_symlink() or not database.is_file():
        raise FileNotFoundError("Medallion database must be an existing non-symlink file")
    if args.output is not None and args.output.resolve() == database.resolve():
        raise ValueError("Preflight report output must not overwrite the Medallion database")

    decisions_conn = None
    if args.decisions_db is not None:
        decisions_path = args.decisions_db.expanduser()
        if decisions_path.is_symlink() or not decisions_path.is_file():
            raise FileNotFoundError("Decisions database must be an existing non-symlink file")
        decisions_conn = duckdb.connect(str(decisions_path), read_only=True)

    try:
        settings = get_settings(args.settings)
        with duckdb.connect(str(database), read_only=True) as conn:
            report = build_research_preflight_report(
                conn,
                settings=settings,
                strategy_id=args.strategy_id,
                underlying=args.underlying,
                start_date=args.start_date,
                end_date=args.end_date,
                instrument_token=args.instrument_token,
                as_of=datetime.now(UTC),
                decision_conn=decisions_conn,
                backtest_artifact_dir=args.backtest_artifact_dir,
            )
    finally:
        if decisions_conn is not None:
            decisions_conn.close()

    rendered = json.dumps(report, indent=2, sort_keys=True, allow_nan=False)
    if args.output is None:
        print(rendered)
    else:
        output = args.output.expanduser()
        if output.is_symlink():
            raise ValueError("Preflight output path must not be a symlink")
        output.parent.mkdir(parents=True, exist_ok=True)
        temporary = output.with_suffix(output.suffix + ".tmp")
        temporary.write_text(rendered + "\n", encoding="utf-8")
        temporary.replace(output)
        print(json.dumps({"report_path": str(output), "research_execution_permitted": False}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

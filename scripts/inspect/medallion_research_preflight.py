"""Emit a read-only Medallion research-readiness preflight JSON report."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.data_platform import json_codec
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
        "--decisions-db",
        type=Path,
        help="Existing decisions.duckdb, opened read-only",
    )
    parser.add_argument(
        "--backtest-artifact-dir",
        type=Path,
        help="Existing BacktestEngine.save run directory",
    )
    parser.add_argument(
        "--experiment-definition-json",
        type=Path,
        help=(
            "Optional immutable experiment artifact JSON object with experiment_id, strategy_version_id and definition"
        ),
    )
    parser.add_argument(
        "--cost-schedule-csv",
        type=Path,
        help="Optional effective-dated, source-attributed rates for read-only audit against saved leg fills",
    )
    parser.add_argument("--output", type=Path)
    return parser


def main() -> int:
    args = _parser().parse_args()
    database = args.medallion_db.expanduser()
    if database.is_symlink() or not database.is_file():
        raise FileNotFoundError("Medallion database must be an existing non-symlink file")
    if args.output is not None:
        output_path = args.output.expanduser().resolve()
        protected_inputs = [
            database.resolve(),
            *(
                item.expanduser().resolve()
                for item in (
                    args.decisions_db,
                    args.experiment_definition_json,
                    args.cost_schedule_csv,
                )
                if item is not None
            ),
        ]
        if output_path in protected_inputs:
            raise ValueError("Preflight report output must not overwrite an input artifact or database")
        if args.backtest_artifact_dir is not None and output_path.is_relative_to(
            args.backtest_artifact_dir.expanduser().resolve()
        ):
            raise ValueError("Preflight report output must not be written inside the backtest artifact directory")

    experiment_artifact = None
    if args.experiment_definition_json is not None:
        experiment_path = args.experiment_definition_json.expanduser()
        if experiment_path.is_symlink() or not experiment_path.is_file():
            raise FileNotFoundError("Experiment definition must be an existing non-symlink file")
        loaded_experiment = json.loads(experiment_path.read_text(encoding="utf-8"))
        if not isinstance(loaded_experiment, dict):
            raise ValueError("Experiment definition JSON must contain an object")
        experiment_artifact = loaded_experiment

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
                experiment_artifact=experiment_artifact,
                cost_schedule_path=args.cost_schedule_csv,
            )
    finally:
        if decisions_conn is not None:
            decisions_conn.close()

    rendered = json_codec.dumps_pretty(report, allow_nan=False)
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
        print(
            json_codec.dumps_pretty(
                {"report_path": str(output), "research_execution_permitted": False},
                sort_keys=False,
                indent=None,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

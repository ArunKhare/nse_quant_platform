"""Run a read-only empirical MTF policy review against the unified Medallion store."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_mtf_policy_review import build_mtf_policy_review


def _aware_clock(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("as-of must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("as-of must include a UTC offset")
    return parsed.astimezone(UTC)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--medallion-db", required=True, type=Path)
    parser.add_argument("--settings", type=Path)
    parser.add_argument(
        "--as-of",
        type=_aware_clock,
        default=None,
        help="Pinned timezone-aware ISO-8601 cutoff; defaults to current UTC",
    )
    parser.add_argument("--output", type=Path, help="Optional JSON report path outside the database")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    database = args.medallion_db.expanduser()
    if database.is_symlink() or not database.is_file():
        raise FileNotFoundError("Medallion database must be an existing non-symlink file")
    settings = get_settings(args.settings)
    configured_database = (settings.medallion.root_path / "medallion.duckdb").expanduser()
    if database.resolve() != configured_database.resolve():
        raise ValueError(
            "MTF_POLICY_REVIEW_DATABASE_MISMATCH: "
            f"review path {database.resolve()} differs from owner-configured path "
            f"{configured_database.resolve()}"
        )
    output = args.output.expanduser() if args.output is not None else None
    if output is not None:
        if output.resolve() == database.resolve():
            raise ValueError("MTF policy review output must not overwrite the Medallion database")
        if output.is_symlink():
            raise ValueError("MTF policy review output must not be a symlink")

    calendar = NSETradingCalendar.from_settings(settings.trading_calendar)
    with duckdb.connect(str(database), read_only=True) as conn:
        report = build_mtf_policy_review(
            conn,
            settings=settings,
            calendar=calendar,
            as_of=args.as_of or datetime.now(UTC),
        )

    rendered = json.dumps(report, indent=2, sort_keys=True, allow_nan=False)
    if output is None:
        print(rendered)
    else:
        output.parent.mkdir(parents=True, exist_ok=True)
        temporary = output.with_suffix(output.suffix + ".tmp")
        if temporary.is_symlink():
            raise ValueError("MTF policy review temporary output must not be a symlink")
        temporary.write_text(rendered + "\n", encoding="utf-8")
        temporary.replace(output)
        print(json.dumps({"report_path": str(output), "report_sha256": report["report_sha256"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

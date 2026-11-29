"""Build multi-expiry IV-surface reports from an exact Research Gold artifact.

No legacy option_stream or Parquet fallback is permitted. The selected Gold
artifact is pinned by ID and SHA-256 and retrieved as of an explicit timestamp.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime
from pathlib import Path

import duckdb

from nse_quant.data_platform.research_gold_option_chain import (
    retrieve_research_gold_option_chain,
)
from nse_quant.data_platform.research_gold_iv_surface import (
    build_research_gold_iv_surface_frame,
)
from nse_quant.research.iv_surface import (
    build_daily_iv_summary,
    build_iv_surface_report,
    save_reports,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build IV surface research reports from a pinned Research Gold artifact"
    )
    parser.add_argument("--gold-db", required=True, help="File-backed Research Gold DuckDB path")
    parser.add_argument("--artifact-id", required=True, help="Exact Research Gold artifact ID")
    parser.add_argument("--artifact-sha256", required=True, help="Expected immutable artifact SHA-256")
    parser.add_argument(
        "--as-of",
        required=True,
        help="Point-in-time retrieval cutoff, ISO-8601 with timezone",
    )
    parser.add_argument("--underlying", default="NIFTY")
    parser.add_argument("--from", dest="from_date", required=True, help="Start date, YYYY-MM-DD")
    parser.add_argument("--to", dest="to_date", required=True, help="End date, YYYY-MM-DD")
    parser.add_argument("--output-dir", default="data/research")
    return parser.parse_args()


def _aware_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("--as-of must include an explicit timezone offset")
    return parsed


def main() -> int:
    args = parse_args()
    start_date = date.fromisoformat(args.from_date)
    end_date = date.fromisoformat(args.to_date)
    as_of = _aware_datetime(args.as_of)
    if end_date < start_date:
        raise ValueError("--to must be on or after --from")

    gold = duckdb.connect(str(Path(args.gold_db)), read_only=True)
    try:
        receipt = retrieve_research_gold_option_chain(
            gold,
            artifact_id=args.artifact_id,
            expected_sha256=args.artifact_sha256,
            as_of=as_of,
        )
    finally:
        gold.close()

    frame = build_research_gold_iv_surface_frame(
        receipt,
        underlying=args.underlying,
        start_date=start_date,
        end_date=end_date,
    )
    if frame.empty:
        print("No Research Gold observations found for the requested underlying/date range.")
        return 1

    snapshot_report = build_iv_surface_report(frame, underlying=args.underlying)
    if snapshot_report.empty:
        print("Not enough multi-expiry snapshots to build an IV surface report.")
        return 1

    daily_report = build_daily_iv_summary(snapshot_report)
    snapshot_path, daily_path = save_reports(
        snapshot_report=snapshot_report,
        daily_report=daily_report,
        output_dir=args.output_dir,
        underlying=args.underlying,
    )
    print(
        {
            "source_contract": receipt["artifact"]["version"],
            "source_artifact_id": receipt["artifact"]["artifact_id"],
            "source_artifact_sha256": receipt["artifact_sha256"],
            "decision_eligibility_asserted": False,
            "observations": len(frame),
            "snapshots": len(snapshot_report),
            "days": len(daily_report),
            "snapshot_report": str(snapshot_path),
            "daily_report": str(daily_path),
        }
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

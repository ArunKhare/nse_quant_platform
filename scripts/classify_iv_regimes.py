"""Classify IV regimes from an exact, hash-pinned Research Gold artifact.

This command is a read-only research consumer. It writes a CSV report only;
governed publication is a separate Medallion operation and is not exposed here.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from pathlib import Path

import duckdb
import pandas as pd

from nse_quant.data_platform import json_codec
from nse_quant.data_platform.research_gold_iv_surface import (
    build_research_gold_iv_surface_frame,
)
from nse_quant.data_platform.research_gold_option_chain import (
    retrieve_research_gold_option_chain,
)
from nse_quant.research.iv_regimes import classify_iv_regimes, save_regime_report
from nse_quant.research.iv_surface import build_daily_iv_summary, build_iv_surface_report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Classify IV regimes from an exact Research Gold option-chain artifact"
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
    parser.add_argument("--iv-low-percentile", type=float, default=0.30)
    parser.add_argument("--iv-high-percentile", type=float, default=0.70)
    return parser.parse_args()


def _aware_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("--as-of must include an explicit timezone offset")
    return parsed


def _attach_lineage(
    snapshot_report: pd.DataFrame,
    frame: pd.DataFrame,
    *,
    artifact_id: str,
    artifact_sha256: str,
) -> pd.DataFrame:
    """Attach the exact artifact and contributing Silver revisions to each snapshot."""
    result = snapshot_report.copy()
    result["source_artifact_id"] = artifact_id
    result["source_artifact_sha256"] = artifact_sha256
    revisions_by_ts = (
        frame.assign(ts=pd.to_datetime(frame["ts"], utc=True))
        .groupby("ts", sort=True)["silver_revision_id"]
        .agg(
            lambda values: json_codec.dumps_pretty(
                sorted(set(str(value) for value in values)), sort_keys=False, indent=None
            )
        )
    )
    result["silver_revision_ids"] = result["ts"].map(lambda value: revisions_by_ts.get(pd.Timestamp(value), "[]"))
    return result


def _attach_daily_lineage(daily_report: pd.DataFrame, snapshot_report: pd.DataFrame) -> pd.DataFrame:
    result = daily_report.copy()
    lineage = snapshot_report.copy()
    lineage["trade_date"] = pd.to_datetime(lineage["trade_date"]).dt.date
    records = []
    for trade_date, rows in lineage.groupby("trade_date", sort=True):
        revisions = sorted({revision for encoded in rows["silver_revision_ids"] for revision in json.loads(encoded)})
        records.append(
            {
                "trade_date": trade_date,
                "source_artifact_id": rows["source_artifact_id"].iloc[0],
                "source_artifact_sha256": rows["source_artifact_sha256"].iloc[0],
                "silver_revision_ids": json_codec.dumps_pretty(revisions, sort_keys=False, indent=None),
            }
        )
    if not records:
        return result
    return result.merge(pd.DataFrame(records), on="trade_date", how="left", validate="one_to_one")


def main() -> int:
    args = parse_args()
    start_date = date.fromisoformat(args.from_date)
    end_date = date.fromisoformat(args.to_date)
    as_of = _aware_datetime(args.as_of)
    if end_date < start_date:
        raise ValueError("--to must be on or after --from")
    if not args.underlying.strip():
        raise ValueError("--underlying must not be blank")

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
        print("Not enough multi-expiry snapshots to classify IV regimes.")
        return 1
    snapshot_report = _attach_lineage(
        snapshot_report,
        frame,
        artifact_id=receipt["artifact"]["artifact_id"],
        artifact_sha256=receipt["artifact_sha256"],
    )
    daily_report = build_daily_iv_summary(snapshot_report)
    daily_report = _attach_daily_lineage(daily_report, snapshot_report)
    regime_report = classify_iv_regimes(
        daily_report,
        iv_low_percentile=args.iv_low_percentile,
        iv_high_percentile=args.iv_high_percentile,
    )
    output_path = save_regime_report(
        regime_report,
        output_dir=args.output_dir,
        underlying=args.underlying,
    )
    print(
        {
            "source_contract": receipt["artifact"]["version"],
            "source_artifact_id": receipt["artifact"]["artifact_id"],
            "source_artifact_sha256": receipt["artifact_sha256"],
            "decision_eligibility_asserted": False,
            "report_kind": "RETROSPECTIVE_RESEARCH",
            "observations": len(frame),
            "snapshots": len(snapshot_report),
            "days": len(regime_report),
            "unavailable_days": int(regime_report["iv_regime"].eq("UNAVAILABLE").sum()),
            "classifier_version": regime_report["classifier_version"].iloc[0],
            "report": str(output_path),
        }
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

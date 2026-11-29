"""Research-frame projection from an exact immutable Research Gold option-chain receipt.

The Gold artifact remains the authority. This module performs no storage access,
selection of a latest artifact, imputation, or derivation of option Greeks.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd

from nse_quant.data_platform.research_gold_option_chain import VERSION
from nse_quant.data_platform.research_gold_quack import validate_research_gold_receipt

IV_SURFACE_COLUMNS = (
    "ts",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "ltp",
    "spot",
    "iv",
    "delta",
)
LINEAGE_COLUMNS = (
    "source_artifact_id",
    "source_artifact_sha256",
    "silver_revision_id",
    "source_ordinal",
)


class ResearchGoldIVSurfaceRejected(ValueError):
    """The supplied Research Gold receipt cannot support an IV-surface frame."""


def build_research_gold_iv_surface_frame(
    receipt: object,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    """Project a validated, explicitly pinned Gold receipt into IV-surface rows.

    Callers must retrieve the receipt with retrieve_research_gold_option_chain
    using an exact artifact ID, digest, and point-in-time as_of before calling.
    Receipt validation is repeated here so an unverified mapping is rejected.
    """
    if not isinstance(receipt, dict):
        raise ResearchGoldIVSurfaceRejected("RESEARCH_GOLD_RECEIPT_INVALID")
    if not isinstance(underlying, str) or not underlying.strip():
        raise ResearchGoldIVSurfaceRejected("UNDERLYING_REQUIRED")
    if not isinstance(start_date, date) or not isinstance(end_date, date):
        raise ResearchGoldIVSurfaceRejected("DATE_RANGE_REQUIRED")
    if end_date < start_date:
        raise ResearchGoldIVSurfaceRejected("DATE_RANGE_INVALID")

    try:
        artifact, _raw = validate_research_gold_receipt(receipt)
    except (TypeError, ValueError, KeyError) as exc:
        raise ResearchGoldIVSurfaceRejected("RESEARCH_GOLD_RECEIPT_INVALID") from exc

    if artifact.get("version") != VERSION:
        raise ResearchGoldIVSurfaceRejected("RESEARCH_GOLD_CONTRACT_VERSION_UNSUPPORTED")
    if artifact.get("underlying") != underlying:
        raise ResearchGoldIVSurfaceRejected("RESEARCH_GOLD_UNDERLYING_MISMATCH")
    try:
        artifact_start = date.fromisoformat(artifact["start_date"])
        artifact_end = date.fromisoformat(artifact["end_date"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ResearchGoldIVSurfaceRejected("RESEARCH_GOLD_DATE_RANGE_INVALID") from exc
    if start_date < artifact_start or end_date > artifact_end:
        raise ResearchGoldIVSurfaceRejected("REQUEST_OUTSIDE_GOLD_ARTIFACT_RANGE")

    rows: list[dict[str, Any]] = []
    for observation in artifact["observations"]:
        observed_at = pd.Timestamp(observation["ts"])
        if observed_at.tzinfo is None:
            raise ResearchGoldIVSurfaceRejected("OBSERVATION_TIMESTAMP_MUST_BE_AWARE")
        if not start_date <= observed_at.tz_convert("UTC").date() <= end_date:
            continue
        rows.append(
            {
                "ts": observed_at,
                "underlying": observation["underlying"],
                "expiry": observation["expiry"],
                "strike": observation["strike"],
                "option_type": observation["option_type"],
                "ltp": observation["ltp"],
                "spot": observation["spot"],
                "iv": observation["iv"],
                "delta": observation["delta"],
                "source_artifact_id": artifact["artifact_id"],
                "source_artifact_sha256": receipt["artifact_sha256"],
                "silver_revision_id": observation["revision_id"],
                "source_ordinal": observation["source_ordinal"],
            }
        )

    columns = [*IV_SURFACE_COLUMNS, *LINEAGE_COLUMNS]
    if not rows:
        return pd.DataFrame(columns=columns)
    frame = pd.DataFrame.from_records(rows, columns=columns)
    frame["ts"] = pd.to_datetime(frame["ts"], utc=True)
    frame["expiry"] = pd.to_datetime(frame["expiry"], errors="coerce").dt.date
    return frame.sort_values(
        ["ts", "expiry", "strike", "option_type", "source_ordinal"],
        kind="stable",
        na_position="last",
    ).reset_index(drop=True)

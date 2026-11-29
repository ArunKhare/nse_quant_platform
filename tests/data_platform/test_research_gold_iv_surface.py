"""Tests for the immutable Research Gold IV-surface projection."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest

from nse_quant.data_platform import research_gold_iv_surface as adapter


def _receipt() -> dict:
    return {
        "status": "AVAILABLE",
        "artifact_sha256": "a" * 64,
        "decision_eligibility_asserted": False,
        "artifact": {
            "version": "research_option_chain_observations@1",
            "underlying": "NIFTY",
            "start_date": "2026-01-02",
            "end_date": "2026-01-03",
            "silver_revision_ids": ["b" * 64],
            "artifact_id": "c" * 64,
            "available_at": "2026-01-03T12:00:00+00:00",
            "decision_eligibility_asserted": False,
            "source_revisions": [],
            "quality": {
                "valid_observation_count": 2,
                "quarantined_observation_count": 0,
                "quarantined_rows_included": False,
                "imputation_performed": False,
            },
            "observations": [
                {
                    "ts": "2026-01-02T04:00:00+00:00",
                    "underlying": "NIFTY",
                    "expiry": "2026-01-08",
                    "strike": 22000.0,
                    "option_type": "CE",
                    "ltp": 120.0,
                    "spot": 22010.0,
                    "iv": 0.18,
                    "delta": 0.52,
                    "revision_id": "b" * 64,
                    "source_ordinal": 0,
                },
                {
                    "ts": "2026-01-03T04:00:00+00:00",
                    "underlying": "NIFTY",
                    "expiry": "2026-01-15",
                    "strike": 22100.0,
                    "option_type": "PE",
                    "ltp": 95.0,
                    "spot": 22050.0,
                    "iv": 0.2,
                    "delta": -0.25,
                    "revision_id": "b" * 64,
                    "source_ordinal": 1,
                },
            ],
        },
    }


def test_projection_preserves_observations_and_lineage() -> None:
    receipt = _receipt()
    with patch.object(
        adapter,
        "validate_research_gold_receipt",
        return_value=(receipt["artifact"], b"canonical"),
    ):
        frame = adapter.build_research_gold_iv_surface_frame(
            receipt,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 3),
        )

    assert len(frame) == 2
    assert list(frame["ts"]) == [
        pd.Timestamp("2026-01-02T04:00:00Z"),
        pd.Timestamp("2026-01-03T04:00:00Z"),
    ]
    assert frame.loc[0, "iv"] == 0.18
    assert frame.loc[1, "delta"] == -0.25
    assert frame.loc[0, "source_artifact_id"] == "c" * 64
    assert frame.loc[1, "source_artifact_sha256"] == "a" * 64
    assert frame.loc[0, "silver_revision_id"] == "b" * 64


def test_projection_rejects_unvalidated_receipt() -> None:
    with (
        patch.object(
            adapter,
            "validate_research_gold_receipt",
            side_effect=ValueError("bad receipt"),
        ),
        pytest.raises(adapter.ResearchGoldIVSurfaceRejected, match="RESEARCH_GOLD_RECEIPT_INVALID"),
    ):
        adapter.build_research_gold_iv_surface_frame(
            _receipt(),
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 3),
        )


def test_projection_rejects_underlying_and_range_mismatch() -> None:
    receipt = _receipt()
    with patch.object(
        adapter,
        "validate_research_gold_receipt",
        return_value=(receipt["artifact"], b"canonical"),
    ):
        with pytest.raises(adapter.ResearchGoldIVSurfaceRejected, match="UNDERLYING_MISMATCH"):
            adapter.build_research_gold_iv_surface_frame(
                receipt,
                underlying="BANKNIFTY",
                start_date=date(2026, 1, 2),
                end_date=date(2026, 1, 3),
            )
        with pytest.raises(adapter.ResearchGoldIVSurfaceRejected, match="OUTSIDE_GOLD_ARTIFACT_RANGE"):
            adapter.build_research_gold_iv_surface_frame(
                receipt,
                underlying="NIFTY",
                start_date=date(2026, 1, 1),
                end_date=date(2026, 1, 3),
            )

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from nse_quant.data_platform.medallion_option_chain_cohort import (
    COHORT_VERSION,
    OptionChainCohortRejected,
    assemble_option_chain_cohort,
)


def _revision(expiry: str, *, build: str, token_start: int) -> dict[str, Any]:
    ts = "2026-12-02T08:00:00+00:00"
    marks = []
    for offset, (strike, side) in enumerate(((24000, "CE"), (24000, "PE"))):
        marks.append(
            {
                "ts": ts,
                "underlying": "NIFTY",
                "expiry": expiry,
                "strike": strike,
                "option_type": side,
                "tradingsymbol": f"NIFTY{expiry}{strike}{side}",
                "instrument_token": token_start + offset,
                "lot_size": 25,
                "spot": 24010.0,
                "ltp": 100.0,
                "bid": 99.0,
                "ask": 101.0,
                "volume": 1000,
                "oi": 5000,
                "iv": 0.18,
                "delta": 0.5,
                "gamma": 0.01,
                "vega": 0.1,
                "theta": -0.02,
                "quote_status": "OK",
                "quality_status": "VALID",
            }
        )
    return {
        "build_id": build * 64,
        "version": "option_chain_features@2",
        "payload_sha256": "a" * 64,
        "source_manifest_sha256": "b" * 64,
        "job_id": f"job-{expiry}",
        "market_as_of": ts,
        "knowledge_cutoff": ts,
        "decision_eligibility_asserted": False,
        "payload": {
            "version": "option_chain_features@2",
            "silver_audit_verified": True,
            "silver_revision_id": ("c" if build == "1" else "d") * 64,
            "silver_context_sha256": "e" * 64,
            "bronze_pins": {
                "recording_fingerprint": "f" * 64,
                "snapshot_id": f"snapshot-{expiry}",
            },
            "feature": {
                "version": "option_chain_features@2",
                "underlying": "NIFTY",
                "expiry": expiry,
                "ts": ts,
                "spot": 24010.0,
                "atm_strike": 24000.0,
                "atm_iv": 0.18,
                "pcr": 0.95,
                "call_oi": 10000,
                "put_oi": 9500,
                "total_volume": 2000,
                "straddle": 200.0,
                "expected_move": 0.008,
                "observation_count": len(marks),
                "quote_marks": marks,
                "quote_marks_complete": True,
                "quality_status": "VALID",
                "decision_eligibility_asserted": False,
            },
        },
    }


def _assemble(revisions: list[dict[str, Any]]) -> dict[str, Any]:
    return assemble_option_chain_cohort(
        revisions,
        underlying="NIFTY",
        market_as_of=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
        knowledge_cutoff=datetime(2026, 12, 2, 8, 1, tzinfo=UTC),
    )


def test_cohort_preserves_exact_source_pins_and_orders_expiries() -> None:
    near = _revision("2026-12-10", build="1", token_start=100)
    far = _revision("2026-12-31", build="2", token_start=200)

    result = _assemble([far, near])

    payload = result["payload"]
    assert payload["version"] == COHORT_VERSION
    assert payload["expiry_count"] == 2
    assert payload["quote_mark_count"] == 4
    assert payload["quote_marks_complete"] is True
    assert [item["expiry"] for item in payload["expiries"]] == [
        "2026-12-10",
        "2026-12-31",
    ]
    assert payload["expiries"][0]["source"]["build_id"] == "1" * 64
    assert payload["expiries"][1]["source"]["bronze_pins"]["snapshot_id"] == "snapshot-2026-12-31"
    assert payload["decision_eligibility_asserted"] is False


def test_cohort_id_is_deterministic_for_same_exact_revisions() -> None:
    revisions = [
        _revision("2026-12-10", build="1", token_start=100),
        _revision("2026-12-31", build="2", token_start=200),
    ]

    assert _assemble(revisions)["cohort_id"] == _assemble(revisions)["cohort_id"]


def test_cohort_rejects_duplicate_expiry_and_duplicate_tokens() -> None:
    first = _revision("2026-12-10", build="1", token_start=100)
    duplicate_expiry = _revision("2026-12-10", build="2", token_start=200)
    with pytest.raises(OptionChainCohortRejected, match="DUPLICATE_EXPIRY"):
        _assemble([first, duplicate_expiry])

    second = _revision("2026-12-31", build="2", token_start=100)
    with pytest.raises(OptionChainCohortRejected, match="MARK_COHERENCE"):
        _assemble([first, second])


def test_cohort_rejects_incomplete_or_unverified_source() -> None:
    incomplete = _revision("2026-12-10", build="1", token_start=100)
    incomplete["payload"]["feature"]["quote_marks_complete"] = False
    with pytest.raises(OptionChainCohortRejected, match="QUOTE_MARKS_INCOMPLETE"):
        _assemble([incomplete])

    unverified = _revision("2026-12-10", build="1", token_start=100)
    unverified["payload"]["silver_audit_verified"] = False
    with pytest.raises(OptionChainCohortRejected, match="SILVER_AUDIT_UNVERIFIED"):
        _assemble([unverified])


def test_cohort_rejects_member_after_point_in_time_cutoff() -> None:
    future = _revision("2026-12-10", build="1", token_start=100)
    future["knowledge_cutoff"] = "2026-12-02T08:02:00+00:00"
    with pytest.raises(OptionChainCohortRejected, match="MEMBER_OUTSIDE_CUTOFF"):
        _assemble([future])

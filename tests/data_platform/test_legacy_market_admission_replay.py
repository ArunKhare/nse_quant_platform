"""Archived legacy admission receipts remain replayable without the retired writer."""

import builtins
import importlib

import pytest

from nse_quant.data_platform import legacy_market_publication_admission as policy
from nse_quant.data_platform import legacy_publication_replay as replay
from nse_quant.data_platform.publication_admission import (
    ARCHIVED_RESEARCH,
    AdmissionRequest,
    _request_dict,
)


def _frozen_input() -> str:
    gold_build_id = "a" * 64
    bundle_id = "b" * 64
    source = {
        "publication_id": replay.publication_id(gold_build_id, bundle_id),
        "recording_fingerprint": "c" * 64,
        "bundle_id": bundle_id,
        "gold_build_id": gold_build_id,
        "row_count": 12,
        "purpose": replay.PURPOSE,
        "clock_semantics": replay.CLOCK,
        "publication_recorded_at": "2026-01-01T10:00:00+00:00",
        "origin_audit_success_recorded_at": "2026-01-01T10:00:01+00:00",
        "research_publication_verified": True,
        "current_source_checked": False,
        "decision_eligibility_asserted": False,
        "availability_verified": False,
        "economic_validity_verified": False,
        "canonical_contract_id": None,
    }
    return replay._canonical(
        {
            "definition": replay._hash(policy.DEFINITION),
            "request": _request_dict(AdmissionRequest(ARCHIVED_RESEARCH)),
            "source": source,
        }
    )


def test_market_capture_and_revalidation_modules_import_without_legacy_writer(monkeypatch):
    original = builtins.__import__

    def guarded(name, *args, **kwargs):
        fromlist = kwargs.get("fromlist", args[2] if len(args) > 2 else ())
        if name.endswith(".legacy_market_publication") or any(
            str(item) == "legacy_market_publication" for item in (fromlist or ())
        ):
            raise AssertionError("archived admission import reached retired publisher")
        return original(name, *args, **kwargs)

    with monkeypatch.context() as local:
        local.setattr(builtins, "__import__", guarded)
        from nse_quant.data_platform import legacy_market_admission_capture as capture
        from nse_quant.data_platform import legacy_market_admission_revalidation as revalidation

        importlib.reload(policy)
        importlib.reload(capture)
        importlib.reload(revalidation)

    assert capture.policy is policy
    assert revalidation.policy is policy


def test_archived_admission_receipt_replays_without_source_writer():
    frozen = _frozen_input()
    receipt = policy._evaluate(frozen)
    raw = policy.encode_legacy_admission(receipt)
    replayed = policy.replay_legacy_admission(raw, expected_receipt_id=replay.sha_bytes(raw))
    assert replayed == receipt
    assert replayed.status == "ACCEPTED_RESEARCH_ONLY"
    assert replayed.research_analysis_permitted
    assert not replayed.decision_eligibility_asserted
    assert not replayed.replay_authenticity_asserted


@pytest.mark.parametrize(
    "clock",
    ["2026-01-01T15:30:00+05:30", "2026-01-01T10:00:00"],
    ids=["non-utc-offset", "naive"],
)
def test_archived_admission_rejects_noncanonical_publication_clocks(clock):
    import json

    document = json.loads(_frozen_input())
    document["source"]["publication_recorded_at"] = clock
    frozen = replay._canonical(document)
    with pytest.raises(ValueError):
        policy._evaluate(frozen)


def test_fresh_assessment_fails_closed_when_legacy_publication_writer_is_unavailable():
    with pytest.raises(ValueError, match="LEGACY_RESEARCH_PUBLICATION_SOURCE_UNAVAILABLE"):
        policy.assess_legacy_publication_use(
            None,
            publication_id="a" * 64,
            expected_recording_fingerprint="b" * 64,
            request=AdmissionRequest(ARCHIVED_RESEARCH),
        )

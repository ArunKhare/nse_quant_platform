"""Isolated v2 refusal codec over frozen native Gold observations."""

import json
from datetime import UTC, datetime

import pytest

from nse_quant.data_platform import native_refusal_decision as common
from nse_quant.data_platform import native_window_refusal_v2 as kernel


def request(**changes):
    values = dict(
        attempt_id="v2-synthetic",
        publication_id="a" * 64,
        expected_publication_evidence_fingerprint="b" * 64,
        knowledge_cutoff=datetime(2026, 1, 1, tzinfo=UTC),
        economic_at=datetime(2026, 1, 1, tzinfo=UTC),
        reviewed_code_revision="c" * 40,
        kill_switch="INACTIVE",
    )
    values.update(changes)
    return common.RefusalRequest(**values)


class ForbiddenObservation:
    def __getattribute__(self, _name):
        raise AssertionError("early gate must not inspect native observation")


def test_early_kill_switch_precedes_observation_and_replays():
    raw = kernel.make_window_refusal_v2_entry(
        request(kill_switch="UNKNOWN")
    )
    value = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )
    result = value["result"]
    assert result["failed_stage"] == "kill_switch"
    assert result["reason_codes"] == ["KILL_SWITCH_STATE_UNKNOWN"]
    assert result["native_gold_observation_recordings_count"] == 0
    assert result["stage_trace"][0]["status"] == "BLOCKED"
    assert all(stage["status"] == "NOT_RUN" for stage in result["stage_trace"][1:])
    assert result["decision_eligibility_asserted"] is False
    assert result["execution_attempted"] is False


def test_no_observation_is_explicit_refusal_not_fabricated_evidence():
    raw = kernel.make_window_refusal_v2_entry(request())
    result = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )["result"]
    assert result["failed_stage"] == "native_gold_observation"
    assert result["reason_codes"] == ["NATIVE_GOLD_OBSERVATION_NOT_OBSERVED"]
    assert result["native_gold_observation_recordings_count"] == 0


def test_two_complete_observations_match_and_replay_exactly(monkeypatch):
    values = {
        b"first": ({"build_id": "a" * 64, "observation_sha256": "b" * 64}, b"complete"),
        b"second": ({"build_id": "a" * 64, "observation_sha256": "b" * 64}, b"complete"),
    }
    monkeypatch.setattr(kernel, "_validated_observation", lambda raw: values[raw])
    raw = kernel.make_window_refusal_v2_entry(
        request(), observation_recordings=(b"first", b"second")
    )
    replayed = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )
    result = replayed["result"]
    assert result["failed_stage"] == "native_gold_observation"
    assert result["reason_codes"] == ["NATIVE_GOLD_OBSERVATION_NOT_DECISION_ELIGIBLE"]
    assert result["native_gold_observation_sha256"] == "b" * 64
    assert result["native_gold_observation_recordings_count"] == 2
    assert result["native_gold_observation_observed"] is True
    assert result["decision_eligibility_asserted"] is False
    assert result["strategy_evaluated"] is False


def test_full_observation_drift_refuses(monkeypatch):
    values = {
        b"first": ({"build_id": "a" * 64, "observation_sha256": "b" * 64}, b"complete-1"),
        b"second": ({"build_id": "a" * 64, "observation_sha256": "b" * 64}, b"complete-2"),
    }
    monkeypatch.setattr(kernel, "_validated_observation", lambda raw: values[raw])
    raw = kernel.make_window_refusal_v2_entry(
        request(), observation_recordings=(b"first", b"second")
    )
    result = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )["result"]
    assert result["reason_codes"] == ["NATIVE_GOLD_FULL_OBSERVATION_DRIFT"]


def test_early_gate_rejects_observation_components():
    with pytest.raises(ValueError, match="EARLY_GATE"):
        kernel.make_window_refusal_v2_entry(
            request(kill_switch="ACTIVE"), observation_recordings=(b"one", b"two")
        )


@pytest.mark.parametrize("parts", [(b"one",), (b"one", b"two", b"three")])
def test_partial_or_extra_observation_pair_rejected(parts):
    with pytest.raises(ValueError, match="EXACT_TWO"):
        kernel.make_window_refusal_v2_entry(request(), observation_recordings=parts)


def test_rehashed_decision_promotion_is_rejected():
    raw = kernel.make_window_refusal_v2_entry(request())
    value = json.loads(raw)
    value["result"]["decision_eligibility_asserted"] = True
    promoted = kernel.canonical(value)
    with pytest.raises(ValueError, match="COMPLETE_REPLAY_MISMATCH"):
        kernel.replay_window_refusal_v2_entry(
            promoted, expected_decision_id=kernel.sha(promoted)
        )


def test_entry_byte_bound_precedes_parse():
    with pytest.raises(ValueError, match="ENTRY_BYTE_BOUND"):
        kernel.replay_window_refusal_v2_entry(
            b"x" * (kernel.MAX_BYTES + 1),
            expected_decision_id="d" * 64,
        )

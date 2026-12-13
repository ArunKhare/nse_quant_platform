"""Native Gold observation service ordering for refusal evidence v2."""

from datetime import UTC, datetime

import pytest

from nse_quant.data_platform import native_refusal_decision as common
from nse_quant.data_platform import native_window_refusal_v2 as kernel
from nse_quant.data_platform import native_window_refusal_v2_service as service


def request(**changes):
    values = dict(
        attempt_id="v2-service",
        publication_id="a" * 64,
        expected_publication_evidence_fingerprint="b" * 64,
        knowledge_cutoff=datetime(2026, 1, 1, tzinfo=UTC),
        economic_at=datetime(2026, 1, 1, tzinfo=UTC),
        reviewed_code_revision="c" * 40,
        kill_switch="INACTIVE",
    )
    values.update(changes)
    return common.RefusalRequest(**values)


class ForbiddenGold:
    def __getattribute__(self, _name):
        raise AssertionError("early gate must not inspect Gold connection")


def test_early_safety_refusal_never_observes_gold():
    raw = service.evaluate_window_refusal_v2(
        ForbiddenGold(),
        request=request(kill_switch="UNKNOWN"),
        actor_id="test",
    )
    result = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )["result"]
    assert result["failed_stage"] == "kill_switch"
    assert result["native_gold_observation_recordings_count"] == 0


def test_missing_gold_is_explicit_not_observed_refusal():
    raw = service.evaluate_window_refusal_v2(
        None, request=request(), actor_id="test"
    )
    result = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )["result"]
    assert result["failed_stage"] == "native_gold_observation"
    assert result["reason_codes"] == ["NATIVE_GOLD_OBSERVATION_NOT_OBSERVED"]


def test_service_takes_two_sequential_observations_and_replays(monkeypatch):
    calls = []

    def observe(gold, *, build_id, actor_id, code_revision):
        calls.append((gold, build_id, actor_id, code_revision))
        return b"observation-recording-" + str(len(calls)).encode()

    complete = b"identical-complete-observation"
    values = {
        b"observation-recording-1": (
            {"build_id": "a" * 64, "observation_sha256": "b" * 64},
            complete,
        ),
        b"observation-recording-2": (
            {"build_id": "a" * 64, "observation_sha256": "b" * 64},
            complete,
        ),
    }
    monkeypatch.setattr(service, "observe_return_windows_gold", observe)
    monkeypatch.setattr(kernel, "_validated_observation", lambda raw: values[raw])
    gold = object()
    raw = service.evaluate_window_refusal_v2(
        gold, request=request(), actor_id="operator"
    )
    assert calls == [
        (gold, "a" * 64, "operator", "c" * 40),
        (gold, "a" * 64, "operator", "c" * 40),
    ]
    result = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=kernel.sha(raw)
    )["result"]
    assert result["native_gold_observation_recordings_count"] == 2
    assert result["native_gold_observation_observed"] is True
    assert result["reason_codes"] == ["NATIVE_GOLD_OBSERVATION_NOT_DECISION_ELIGIBLE"]


def test_observation_failure_propagates_without_synthetic_refusal(monkeypatch):
    def fail(*_args, **_kwargs):
        raise RuntimeError("Gold read failed")

    monkeypatch.setattr(service, "observe_return_windows_gold", fail)
    with pytest.raises(RuntimeError, match="Gold read failed"):
        service.evaluate_window_refusal_v2(
            object(), request=request(), actor_id="operator"
        )


def test_invalid_actor_rejected_before_gold_read(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("actor validation must precede observation")

    monkeypatch.setattr(service, "observe_return_windows_gold", forbidden)
    with pytest.raises(ValueError, match="ACTOR_REQUIRED"):
        service.evaluate_window_refusal_v2(
            object(), request=request(), actor_id="  "
        )

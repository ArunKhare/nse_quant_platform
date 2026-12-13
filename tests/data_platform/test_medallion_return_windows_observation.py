from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from nse_quant.data_platform import medallion_return_windows_observation as observation


def _value(**changes):
    source_pins = [["a" * 64, "b" * 64, "c" * 64, "d" * 64, "e" * 64,
                    "capture-001", "record-001", "provider", "2026-12-10T09:59:00+00:00",
                    "2026-12-10T09:59:02+00:00", "2026-12-10T09:59:03+00:00", "source-job"]]
    source_manifest = observation._sha(observation._canonical(source_pins))
    value = {
        "build_id": "a" * 64,
        "version": "medallion-return-windows-gold@1",
        "symbol": "RELIANCE",
        "instrument_token": 738561,
        "policy": {"window_returns": 3, "cadence_microseconds": 60_000_000},
        "as_of": datetime(2026, 12, 10, 10, 0, tzinfo=UTC),
        "evaluated_at": datetime(2026, 12, 10, 10, 0, 1, tzinfo=UTC),
        "knowledge_cutoff": datetime(2026, 12, 10, 9, 59, tzinfo=UTC),
        "source_manifest_sha256": source_manifest,
        "source_row_count": 1,
        "source_pins": source_pins,
        "payload": {
            "version": "medallion-return-windows-gold@1",
            "source_manifest_sha256": source_manifest,
            "publication_asserted": False,
            "decision_eligibility_asserted": False,
            "observations": [{"source_ordinal": 0, "status": "UNAVAILABLE"}],
        },
        "payload_sha256": "c" * 64,
        "job_id": "job-001",
        "published_at": datetime(2026, 12, 10, 10, 0, 2, tzinfo=UTC),
        "decision_eligibility_asserted": False,
    }
    value.update(changes)
    value["payload_sha256"] = observation._sha(observation._canonical(value["payload"]))
    return value


def _record(monkeypatch, values):
    calls = []

    def reader(_conn, *, build_id):
        calls.append(build_id)
        return values[len(calls) - 1]

    monkeypatch.setattr(observation, "read_return_windows_gold", reader)
    raw = observation.observe_return_windows_gold(
        object(),
        build_id="a" * 64,
        actor_id="qa",
        code_revision="d" * 40,
    )
    return raw, calls


def test_native_gold_observation_records_two_independent_full_reads(monkeypatch):
    raw, calls = _record(monkeypatch, [_value(), _value()])
    assert calls == ["a" * 64, "a" * 64]
    doc = observation.replay_return_windows_gold_observation(
        raw, expected_recording_id=json.loads(raw)["recording_id"]
    )
    assert doc["first_read"]["observation_sha256"] == doc["second_read"]["observation_sha256"]
    assert doc["observation_sha256"] == doc["first_read"]["observation_sha256"]
    assert doc["actor_id"] == "qa"
    assert doc["code_revision"] == "d" * 40
    assert doc["publication_asserted"] is False
    assert doc["decision_eligibility_asserted"] is False
    assert doc["source_authenticity_asserted"] is False
    assert doc["availability_verified"] is False
    assert doc["economic_validity_verified"] is False
    assert doc["authoritative_market_coverage_verified"] is False
    frozen_observation = json.loads(bytes.fromhex(doc["observation_bytes_hex"]))
    assert frozen_observation["source_pins"]
    assert len(frozen_observation["source_pins"]) == frozen_observation["source_row_count"]
    first_end = datetime.fromisoformat(doc["first_read"]["completed_at"])
    second_start = datetime.fromisoformat(doc["second_read"]["started_at"])
    assert first_end <= second_start


def test_native_gold_observation_rejects_drift_in_recording_metadata(monkeypatch):
    changed = _value(job_id="different-audit-job")
    with pytest.raises(observation.ReturnWindowsObservationRejected, match="FULL_READ_DRIFT"):
        _record_drifting(monkeypatch, [_value(), changed])


def _record_drifting(monkeypatch, values):
    calls = []

    def reader(_conn, *, build_id):
        calls.append(build_id)
        return values[len(calls) - 1]

    monkeypatch.setattr(observation, "read_return_windows_gold", reader)
    return observation.observe_return_windows_gold(
        object(), build_id="a" * 64, actor_id="qa", code_revision="d" * 40
    )


def test_native_gold_observation_rejects_incomplete_reader_result(monkeypatch):
    incomplete = _value()
    incomplete.pop("job_id")
    with pytest.raises(observation.ReturnWindowsObservationRejected, match="COMPLETE_READER_RESULT"):
        _record(monkeypatch, [incomplete, incomplete])


def test_native_gold_observation_replay_rejects_recording_tampering(monkeypatch):
    raw, _ = _record(monkeypatch, [_value(), _value()])
    doc = json.loads(raw)
    doc["second_read"]["observation_sha256"] = "e" * 64
    tampered = observation._canonical(doc)
    with pytest.raises(observation.ReturnWindowsObservationRejected, match="RECORDING_ID_MISMATCH"):
        observation.replay_return_windows_gold_observation(
            tampered, expected_recording_id=json.loads(raw)["recording_id"]
        )


def test_native_gold_observation_replay_rejects_rehashed_claim_promotion(monkeypatch):
    raw, _ = _record(monkeypatch, [_value(), _value()])
    doc = json.loads(raw)
    doc["decision_eligibility_asserted"] = True
    doc.pop("recording_id")
    doc["recording_id"] = observation._sha(observation._canonical(doc))
    promoted = observation._canonical(doc)
    with pytest.raises(observation.ReturnWindowsObservationRejected, match="METADATA_INVALID"):
        observation.replay_return_windows_gold_observation(
            promoted, expected_recording_id=doc["recording_id"]
        )

"""Tests for exact, read-only Quack serving of Research Gold option-chain data."""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import UTC, datetime

import duckdb
import pytest

from nse_quant.data_platform import research_gold_quack
from nse_quant.data_platform.research_gold_quack import (
    ResearchGoldSnapshotPublisher,
    read_research_gold_option_chain_snapshot,
    validate_research_gold_receipt,
)
from nse_quant.market_data.quack_snapshot_boundary import RESEARCH_GOLD_READ_SQL


def _canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _receipt():
    recorded_at = datetime(2026, 1, 2, 10, tzinfo=UTC).isoformat()
    revision = {
        "revision_id": "a" * 64,
        "bronze_snapshot_id": "b" * 64,
        "bronze_capture_event_id": "c" * 64,
        "bronze_envelope_hash": "d" * 64,
        "bronze_recording_fingerprint": "e" * 64,
        "bronze_source_label": "historical_import",
        "silver_context_sha256": "f" * 64,
        "observation_count": 1,
        "quarantined_count": 0,
        "recorded_at": recorded_at,
    }
    observation = {
        "revision_id": "a" * 64,
        "source_ordinal": 0,
        "bronze_snapshot_id": "b" * 64,
        "bronze_capture_event_id": "c" * 64,
        "bronze_envelope_hash": "d" * 64,
        "bronze_recording_fingerprint": "e" * 64,
        "bronze_source_label": "historical_import",
        "ts": "2026-01-02T09:30:00+00:00",
        "underlying": "NIFTY",
        "expiry": "2026-01-08",
        "strike": 22000.0,
        "option_type": "CE",
        "tradingsymbol": "NIFTY26JAN22000CE",
        "instrument_token": 12345,
        "lot_size": 25,
        "spot": 22010.0,
        "ltp": 120.5,
        "bid": 120.0,
        "ask": 121.0,
        "volume": 1000,
        "oi": 2500,
        "iv": 0.18,
        "delta": 0.52,
        "gamma": 0.01,
        "vega": 0.12,
        "theta": -0.03,
        "quote_status": "VALID",
        "payload_json": None,
        "quality_status": "VALID",
        "quality_reason": None,
        "recorded_at": recorded_at,
    }
    scope = {
        "version": "research_option_chain_observations@1",
        "underlying": "NIFTY",
        "start_date": "2026-01-02",
        "end_date": "2026-01-02",
        "silver_revision_ids": ["a" * 64],
    }
    artifact = {
        **scope,
        "artifact_id": hashlib.sha256(_canonical(scope)).hexdigest(),
        "available_at": recorded_at,
        "decision_eligibility_asserted": False,
        "source_revisions": [revision],
        "quality": {
            "valid_observation_count": 1,
            "quarantined_observation_count": 0,
            "quarantined_rows_included": False,
            "imputation_performed": False,
        },
        "observations": [observation],
    }
    return {
        "status": "AVAILABLE",
        "artifact": artifact,
        "artifact_sha256": hashlib.sha256(_canonical(artifact)).hexdigest(),
        "decision_eligibility_asserted": False,
        "decision_eligibility_asserted": False,
    }


def test_validate_publish_and_read_exact_research_gold_receipt():
    connection = duckdb.connect(":memory:")
    publisher = ResearchGoldSnapshotPublisher(connection)
    publisher.initialize()
    receipt = _receipt()
    artifact, raw = validate_research_gold_receipt(receipt)
    assert artifact["observations"][0]["expiry"] == "2026-01-08"
    assert publisher.publish(receipt) == receipt["artifact_sha256"]
    assert connection.execute(RESEARCH_GOLD_READ_SQL).fetchall() == [
        (raw.decode("utf-8"),)
    ]
    connection.close()


@pytest.mark.parametrize(
    "mutate,reason",
    [
        (
            lambda item: item["artifact"].update(decision_eligibility_asserted=True),
            "NOT_SERVABLE",
        ),
        (
            lambda item: item["artifact"]["observations"][0].update(
                bronze_capture_event_id="9" * 64
            ),
            "LINEAGE_MISMATCH",
        ),
        (
            lambda item: item["artifact"]["quality"].update(imputation_performed=True),
            "NOT_SERVABLE",
        ),
    ],
)
def test_research_gold_receipt_rejects_invalid_artifact(mutate, reason):
    receipt = _receipt()
    mutate(receipt)
    receipt["artifact_sha256"] = hashlib.sha256(
        _canonical(receipt["artifact"])
    ).hexdigest()
    with pytest.raises(ValueError, match=reason):
        validate_research_gold_receipt(receipt)


def test_invalid_replacement_does_not_change_served_research_artifact():
    connection = duckdb.connect(":memory:")
    publisher = ResearchGoldSnapshotPublisher(connection)
    publisher.initialize()
    publisher.publish(_receipt())
    before = connection.execute(RESEARCH_GOLD_READ_SQL).fetchall()
    invalid = _receipt()
    invalid["artifact"]["decision_eligibility_asserted"] = True
    invalid["artifact_sha256"] = hashlib.sha256(
        _canonical(invalid["artifact"])
    ).hexdigest()
    with pytest.raises(ValueError, match="NOT_SERVABLE"):
        publisher.publish(invalid)
    assert connection.execute(RESEARCH_GOLD_READ_SQL).fetchall() == before
    connection.close()


def test_reader_rejects_duplicate_and_noncanonical_json():
    valid = _canonical(_receipt()).decode("utf-8")

    class Result:
        def __init__(self, payload):
            self.payload = payload

        def fetchmany(self, _size):
            return [(self.payload,)]

    class Session:
        def __init__(self, payload):
            self.payload = payload

        def execute(self, sql):
            assert sql == RESEARCH_GOLD_READ_SQL
            return Result(self.payload)

    duplicate = '{"status":"AVAILABLE","status":"INVALID"}'
    with pytest.raises(ValueError, match="DUPLICATE_JSON_KEY"):
        read_research_gold_option_chain_snapshot(Session(duplicate))
    with pytest.raises(ValueError, match="NOT_CANONICAL"):
        read_research_gold_option_chain_snapshot(Session(" " + valid))


def test_publish_from_gold_uses_exact_retrieval(monkeypatch):
    connection = duckdb.connect(":memory:")
    publisher = ResearchGoldSnapshotPublisher(connection)
    publisher.initialize()
    expected = _receipt()
    gold = object()
    calls = []
    as_of = datetime(2026, 1, 3, tzinfo=UTC)

    def retrieve(gold, *, artifact_id, expected_sha256, as_of):
        calls.append((gold, artifact_id, expected_sha256, as_of))
        return expected

    monkeypatch.setattr(
        research_gold_quack, "retrieve_research_gold_option_chain", retrieve
    )
    assert publisher.publish_from_gold(
        gold,
        artifact_id=expected["artifact"]["artifact_id"],
        expected_sha256=expected["artifact_sha256"],
        as_of=as_of,
    ) == expected["artifact_sha256"]
    assert calls == [
        (
            gold,
            expected["artifact"]["artifact_id"],
            expected["artifact_sha256"],
            as_of,
        )
    ]
    connection.close()


def test_publisher_rejects_cross_thread_use():
    connection = duckdb.connect(":memory:")
    publisher = ResearchGoldSnapshotPublisher(connection)
    failures = []

    def initialize():
        try:
            publisher.initialize()
        except BaseException as exc:
            failures.append(exc)

    worker = threading.Thread(target=initialize)
    worker.start()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert len(failures) == 1
    assert "publisher_thread_mismatch" in str(failures[0])
    connection.close()


def test_failed_readback_rolls_back_replacement():
    connection = duckdb.connect(":memory:")

    class FailingReadback:
        def __init__(self):
            self.fail = False

        def execute(self, sql, parameters=None):
            if self.fail and sql == RESEARCH_GOLD_READ_SQL:
                raise RuntimeError("injected_readback_failure")
            if parameters is None:
                return connection.execute(sql)
            return connection.execute(sql, parameters)

    adapter = FailingReadback()
    publisher = ResearchGoldSnapshotPublisher(adapter)
    publisher.initialize()
    original = _receipt()
    publisher.publish(original)
    before = connection.execute(RESEARCH_GOLD_READ_SQL).fetchall()
    adapter.fail = True
    with pytest.raises(RuntimeError, match="injected_readback_failure"):
        publisher.publish(_receipt())
    assert connection.execute(RESEARCH_GOLD_READ_SQL).fetchall() == before
    connection.close()

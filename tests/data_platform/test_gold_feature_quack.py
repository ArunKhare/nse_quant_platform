"""Tests for exact, read-only Quack serving of Gold decision bundles."""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.data_platform import gold_feature_quack
from nse_quant.data_platform.gold_feature_quack import (
    GoldFeatureSnapshotPublisher,
    read_gold_feature_snapshot,
    validate_gold_feature_receipt,
)
from nse_quant.market_data.quack_snapshot_boundary import GOLD_FEATURE_READ_SQL


def _canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _receipt():
    as_of = datetime(2026, 1, 3, tzinfo=UTC)
    bundle = {
        "version": "gold_decision_bundle@1",
        "feature_set": "option_chain_features@1",
        "underlying": "NIFTY",
        "as_of": as_of.isoformat(),
        "available_at": (as_of - timedelta(minutes=1)).isoformat(),
        "feature_revision_id": "a" * 64,
        "feature_context_sha256": "b" * 64,
        "silver_revision_id": "c" * 64,
        "silver_context_sha256": "d" * 64,
        "bronze_pins": {
            "snapshot_id": "e" * 64,
            "capture_event_id": "f" * 64,
            "envelope_hash": "1" * 64,
            "recording_fingerprint": "2" * 64,
            "source_label": "native_capture",
        },
        "feature": {
            "version": "option_chain_features@1",
            "underlying": "NIFTY",
            "decision_eligibility_asserted": False,
        },
        "decision_eligibility_asserted": False,
    }
    return {
        "status": "FEATURE_AVAILABLE",
        "bundle": bundle,
        "bundle_sha256": hashlib.sha256(_canonical(bundle)).hexdigest(),
        "decision_eligibility_asserted": False,
    }


def test_validate_receipt_and_publish_exact_payload():
    connection = duckdb.connect(":memory:")
    publisher = GoldFeatureSnapshotPublisher(connection)
    publisher.initialize()
    receipt = _receipt()
    bundle, raw = validate_gold_feature_receipt(receipt)

    assert bundle["feature_revision_id"] == "a" * 64
    assert publisher.publish(receipt) == receipt["bundle_sha256"]
    rows = connection.execute(GOLD_FEATURE_READ_SQL).fetchall()
    assert rows == [(raw.decode("utf-8"),)]
    connection.close()


def test_invalid_replacement_does_not_change_published_slot():
    connection = duckdb.connect(":memory:")
    publisher = GoldFeatureSnapshotPublisher(connection)
    publisher.initialize()
    original = _receipt()
    publisher.publish(original)
    before = connection.execute(GOLD_FEATURE_READ_SQL).fetchall()

    invalid = _receipt()
    invalid["bundle"]["decision_eligibility_asserted"] = True
    with pytest.raises(ValueError, match="NOT_SERVABLE"):
        publisher.publish(invalid)

    assert connection.execute(GOLD_FEATURE_READ_SQL).fetchall() == before
    connection.close()


@pytest.mark.parametrize(
    "mutate,reason",
    [
        (lambda item: item.update(status="FEATURE_NOT_AVAILABLE"), "NOT_SERVABLE"),
        (lambda item: item.update(decision_eligibility_asserted=True), "NOT_SERVABLE"),
        (lambda item: item["bundle"].update(feature_revision_id="bad"), "PIN_INVALID"),
        (lambda item: item["bundle"].update(decision_eligibility_asserted=True), "BUNDLE_NOT_SERVABLE"),
        (lambda item: item["bundle"].update(available_at="2026-01-04T00:00:00+00:00"), "NOT_AVAILABLE_AS_OF"),
        (lambda item: item["bundle"]["feature"].update(underlying="BANKNIFTY"), "RECORD_MISMATCH"),
        (lambda item: item["bundle"]["feature"].update(decision_eligibility_asserted=True), "RECORD_MISMATCH"),
    ],
)
def test_receipt_rejects_ineligible_or_invalid_bundle(mutate, reason):
    receipt = _receipt()
    mutate(receipt)
    with pytest.raises(ValueError, match=reason):
        validate_gold_feature_receipt(receipt)


def test_receipt_hash_mismatch_is_rejected():
    receipt = _receipt()
    receipt["bundle"]["feature"]["extra"] = "tampered"
    with pytest.raises(ValueError, match="HASH_MISMATCH"):
        validate_gold_feature_receipt(receipt)


def test_publisher_rejects_cross_thread_use():
    connection = duckdb.connect(":memory:")
    publisher = GoldFeatureSnapshotPublisher(connection)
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


def test_reader_revalidates_receipt_and_uses_only_authorized_query():
    receipt = _receipt()
    raw = _canonical(receipt).decode("utf-8")

    class Result:
        def fetchmany(self, size):
            assert size == 2
            return [(raw,)]

    class Session:
        def __init__(self):
            self.sql = None

        def execute(self, sql):
            self.sql = sql
            return Result()

    session = Session()
    assert read_gold_feature_snapshot(session) == receipt
    assert session.sql == GOLD_FEATURE_READ_SQL



@pytest.mark.parametrize(
    "payload,reason",
    [
        ('{"status":"FEATURE_AVAILABLE","status":"FEATURE_NOT_AVAILABLE"}', "DUPLICATE_JSON_KEY"),
        (" " + _canonical(_receipt()).decode("utf-8"), "NOT_CANONICAL"),
    ],
)
def test_reader_rejects_duplicate_or_noncanonical_json(payload, reason):
    class Result:
        def fetchmany(self, size):
            return [(payload,)]

    class Session:
        def execute(self, _sql):
            return Result()

    with pytest.raises(ValueError, match=reason):
        read_gold_feature_snapshot(Session())



def test_failed_slot_readback_rolls_back_replacement():
    connection = duckdb.connect(":memory:")

    class FailingReadback:
        def __init__(self):
            self.fail_readback = False

        def execute(self, sql, parameters=None):
            if self.fail_readback and sql == GOLD_FEATURE_READ_SQL:
                raise RuntimeError("injected_readback_failure")
            if parameters is None:
                return connection.execute(sql)
            return connection.execute(sql, parameters)

    adapter = FailingReadback()
    publisher = GoldFeatureSnapshotPublisher(adapter)
    publisher.initialize()
    original = _receipt()
    publisher.publish(original)
    before = connection.execute(GOLD_FEATURE_READ_SQL).fetchall()

    replacement = _receipt()
    replacement["bundle"]["underlying"] = "BANKNIFTY"
    replacement["bundle"]["feature"]["underlying"] = "BANKNIFTY"
    replacement["bundle_sha256"] = hashlib.sha256(
        _canonical(replacement["bundle"])
    ).hexdigest()
    adapter.fail_readback = True

    with pytest.raises(RuntimeError, match="injected_readback_failure"):
        publisher.publish(replacement)

    assert connection.execute(GOLD_FEATURE_READ_SQL).fetchall() == before
    connection.close()



def test_publish_from_gold_uses_point_in_time_retrieval(monkeypatch):
    connection = duckdb.connect(":memory:")
    publisher = GoldFeatureSnapshotPublisher(connection)
    publisher.initialize()
    gold_connection = object()
    as_of = datetime(2026, 1, 3, tzinfo=UTC)
    expected = _receipt()
    calls = []

    def retrieve(gold, *, underlying, as_of):
        calls.append((gold, underlying, as_of))
        return expected

    monkeypatch.setattr(gold_feature_quack, "retrieve_gold_feature", retrieve)
    assert publisher.publish_from_gold(
        gold_connection, underlying="NIFTY", as_of=as_of
    ) == expected["bundle_sha256"]
    assert calls == [(gold_connection, "NIFTY", as_of)]
    connection.close()


def test_publish_from_gold_fails_closed_when_feature_unavailable(monkeypatch):
    connection = duckdb.connect(":memory:")
    publisher = GoldFeatureSnapshotPublisher(connection)
    publisher.initialize()
    monkeypatch.setattr(
        gold_feature_quack,
        "retrieve_gold_feature",
        lambda *_args, **_kwargs: {"status": "FEATURE_NOT_AVAILABLE"},
    )
    with pytest.raises(ValueError, match="GOLD_FEATURE_NOT_AVAILABLE"):
        publisher.publish_from_gold(
            object(), underlying="NIFTY", as_of=datetime(2026, 1, 3, tzinfo=UTC)
        )
    assert connection.execute(GOLD_FEATURE_READ_SQL).fetchall() == []
    connection.close()

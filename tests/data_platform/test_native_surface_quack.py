"""Quack transport tests for replay-verified native IV30 receipts."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.data_platform import native_surface_quack as api

PIN = "a" * 64
SHA = "b" * 64


def _receipt(*, as_of: datetime | None = None) -> dict:
    surface_as_of = as_of or datetime.now(UTC)
    return {
        "status": "AVAILABLE",
        "available_at": (surface_as_of + timedelta(seconds=1)).isoformat(),
        "result": {
            "underlying": "NIFTY",
            "iv_source": "internal_cm",
            "mode": "observation",
            "decision_eligibility_asserted": False,
            "as_of": surface_as_of.isoformat(),
            "source_time": (surface_as_of - timedelta(seconds=2)).isoformat(),
            "received_at": (surface_as_of - timedelta(seconds=1)).isoformat(),
            "iv30": {
                "days": 30,
                "iv": 0.15,
                "lower_expiry": (surface_as_of + timedelta(days=20)).isoformat(),
                "upper_expiry": (surface_as_of + timedelta(days=40)).isoformat(),
                "upper_weight": 0.5,
            },
        },
        "observation_id": PIN,
        "surface_sha256": SHA,
        "recording_job_id": "job-native-surface-001",
        "replayed": True,
        "decision_eligibility_asserted": False,
    }


class _Rows:
    def __init__(self, rows):
        self._rows = rows

    def fetchmany(self, size):
        result, self._rows = self._rows[:size], self._rows[size:]
        return result


class _Session:
    def __init__(self, payload: str):
        self.payload = payload

    def execute(self, sql: str):
        assert sql == api.NATIVE_SURFACE_IV30_READ_SQL
        return _Rows([(self.payload,)])


def test_publisher_writes_one_validated_receipt_and_reader_revalidates():
    conn = duckdb.connect(":memory:")
    try:
        publisher = api.NativeSurfaceSnapshotPublisher(conn)
        publisher.initialize()
        publisher.initialize()  # owner restart/reinitialization is schema-idempotent
        receipt = _receipt()
        digest = publisher.publish(receipt)
        assert len(digest) == 64
        stored_row = conn.execute(api.NATIVE_SURFACE_IV30_READ_SQL).fetchone()
        assert stored_row is not None
        stored = stored_row[0]
        result, raw = api.validate_native_surface_receipt(receipt)
        assert result == receipt["result"]
        assert stored.encode() == raw
        session = _Session(stored)
        assert api.read_native_surface_snapshot(session) == receipt
    finally:
        conn.close()


def test_quack_provider_returns_only_validated_exact_replay_envelope():
    receipt = _receipt()
    payload = api._canonical(receipt).decode()

    @contextmanager
    def reader():
        yield _Session(payload)

    provider = api.QuackNativeSurfaceIV30Provider(reader=reader)
    decision_as_of = datetime.fromisoformat(receipt["available_at"]) + timedelta(seconds=5)
    envelope = provider("NIFTY", decision_as_of)
    assert envelope == {
        "result": receipt["result"],
        "replayed": True,
        "observation_id": PIN,
        "surface_sha256": SHA,
        "recording_job_id": "job-native-surface-001",
    }


@pytest.mark.parametrize(
    "mutation,reason",
    [
        (lambda value: value.update(decision_eligibility_asserted=True), "NOT_SERVABLE"),
        (lambda value: value.update(replayed=False), "NOT_SERVABLE"),
        (lambda value: value.update(observation_id="x"), "NOT_SERVABLE"),
        (lambda value: value["result"].update(iv_source="india_vix"), "RESULT_CONTRACT"),
        (lambda value: value["result"]["iv30"].update(iv=float("nan")), "NONFINITE"),
    ],
)
def test_invalid_receipt_is_rejected(mutation, reason):
    receipt = _receipt()
    mutation(receipt)
    with pytest.raises(ValueError, match="NATIVE_SURFACE_QUACK"):
        api.validate_native_surface_receipt(receipt)


def test_naive_availability_clock_is_rejected():
    receipt = _receipt()
    receipt["available_at"] = datetime.now().isoformat()
    with pytest.raises(ValueError, match="AVAILABLE_CLOCK_MUST_BE_AWARE"):
        api.validate_native_surface_receipt(receipt)


def test_provider_rejects_future_and_stale_snapshots():
    receipt = _receipt()
    payload = api._canonical(receipt).decode()

    @contextmanager
    def reader():
        yield _Session(payload)

    provider = api.QuackNativeSurfaceIV30Provider(reader=reader)
    with pytest.raises(ValueError, match="NOT_YET_AVAILABLE"):
        provider("NIFTY", datetime.fromisoformat(receipt["available_at"]) - timedelta(seconds=1))
    with pytest.raises(ValueError, match="UNDERLYING_MISMATCH"):
        provider("BANKNIFTY", datetime.fromisoformat(receipt["available_at"]) + timedelta(seconds=1))

    old = _receipt(as_of=datetime.now(UTC) - timedelta(seconds=400))
    old_payload = api._canonical(old).decode()

    @contextmanager
    def old_reader():
        yield _Session(old_payload)

    stale_provider = api.QuackNativeSurfaceIV30Provider(reader=old_reader, max_age_seconds=300)
    with pytest.raises(ValueError, match="OBSERVATION_STALE"):
        stale_provider("NIFTY", datetime.now(UTC))

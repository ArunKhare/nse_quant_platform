from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from scripts.migration import reconcile_option_stream_medallion as reconciliation


def _record(event_id: str, origin: str) -> dict[str, Any]:
    return {
        "capture_event_id": event_id,
        "envelope_hash": "a" * 64 if origin == "live_provider" else "b" * 64,
        "payload_hash": "c" * 64,
        "source": (
            reconciliation.LIVE_SOURCE
            if origin == "live_provider"
            else reconciliation.HISTORICAL_SOURCE
        ),
        "capture_session_id": "session-1",
        "source_record_id": "snapshot-1",
        "received_at": "2026-11-30T10:00:00+00:00",
        "exchange_ts": None,
        "payload_format": (
            reconciliation.LIVE_FORMAT
            if origin == "live_provider"
            else reconciliation.HISTORICAL_FORMAT
        ),
        "origin_kind": origin,
        "envelope_json": '{"capture_event_id":"stable"}',
        "payload_sha256": "c" * 64,
        "batch_fingerprint": "d" * 64,
        "recorded_at": "2026-11-30T10:00:01+00:00",
        "ingest_sequence": 1,
        "batch_committed_at": "2026-11-30T10:00:02+00:00",
        "first_batch_key": "target-batch",
        "first_job_id": "target-job",
    }


def _receipt(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "source_batch_fingerprint": record["batch_fingerprint"],
        "target_batch_key": record["first_batch_key"],
        "target_first_job_id": record["first_job_id"],
        "target_batch_fingerprint": record["batch_fingerprint"],
        "status": "MIGRATED",
        "source_recorded_at": record["recorded_at"],
        "source_ingest_sequence": record["ingest_sequence"],
        "source_batch_committed_at": record["batch_committed_at"],
    }


def test_reconciliation_passes_only_for_exact_inventory_and_receipts(monkeypatch) -> None:
    live = _record("live-event", "live_provider")
    historical = _record("historical-event", "historical_import")
    source_map = {
        Path("live.duckdb"): {("live-event", live["envelope_hash"]): live},
        Path("historical.duckdb"): {
            ("historical-event", historical["envelope_hash"]): historical
        },
    }
    target = {
        ("live-event", live["envelope_hash"]): live,
        ("historical-event", historical["envelope_hash"]): historical,
    }
    receipts = {
        ("live-event", live["envelope_hash"]): _receipt(live),
        ("historical-event", historical["envelope_hash"]): _receipt(historical),
    }
    monkeypatch.setattr(
        reconciliation,
        "_read_inventory",
        lambda path: source_map[path],
    )
    monkeypatch.setattr(
        reconciliation,
        "_read_target",
        lambda _path: (target, receipts),
    )

    report = reconciliation.reconcile(
        [Path("live.duckdb"), Path("historical.duckdb")],
        Path("owner.duckdb"),
    )

    assert report["status"] == "PASS"
    assert report["source_event_count"] == 2
    assert report["matched_event_count"] == 2
    assert report["missing_in_unified"] == []
    assert report["source_target_mismatches"] == []
    assert report["migration_receipt_errors"] == []
    assert report["target_only_events"] == []
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert len(report["report_sha256"]) == 64


def test_reconciliation_fails_closed_on_missing_target_and_bad_receipt(monkeypatch) -> None:
    live = _record("live-event", "live_provider")
    key = ("live-event", live["envelope_hash"])
    monkeypatch.setattr(
        reconciliation,
        "_read_inventory",
        lambda _path: {key: live},
    )
    monkeypatch.setattr(
        reconciliation,
        "_read_target",
        lambda _path: ({}, {}),
    )

    missing = reconciliation.reconcile([Path("live.duckdb")], Path("owner.duckdb"))
    assert missing["status"] == "FAIL"
    assert len(missing["missing_in_unified"]) == 1
    assert missing["migration_receipt_errors"] == []

    target = {key: {**live, "payload_hash": "e" * 64}}
    bad_receipt = {key: {**_receipt(live), "status": "CONFLICTED"}}
    monkeypatch.setattr(
        reconciliation,
        "_read_target",
        lambda _path: (target, bad_receipt),
    )
    mismatch = reconciliation.reconcile([Path("live.duckdb")], Path("owner.duckdb"))
    assert mismatch["status"] == "FAIL"
    assert mismatch["source_target_mismatches"]
    assert mismatch["migration_receipt_errors"]



def test_bronze_event_integrity_recomputes_event_envelope_and_payload_hash() -> None:
    payload = b'{"snapshot":"stable"}'
    payload_hash = hashlib.sha256(payload).hexdigest()
    received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    event_id = hashlib.sha256(
        json.dumps(
            ["kite_live_option_stream", "session-1", "snapshot-1"],
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    envelope = {
        "envelope_version": 1,
        "source": "kite_live_option_stream",
        "capture_session_id": "session-1",
        "source_record_id": "snapshot-1",
        "received_at": received_at.isoformat(),
        "payload_hash": payload_hash,
        "payload_format": "live-option-stream-snapshot@2",
        "origin_kind": "live_provider",
        "exchange_ts": None,
        "provider_event_id": None,
        "instrument_ref": None,
    }
    envelope_json = json.dumps(
        envelope, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    envelope_hash = hashlib.sha256(envelope_json.encode("utf-8")).hexdigest()

    reconciliation._validate_event_integrity(
        capture_event_id=event_id,
        envelope_hash=envelope_hash,
        source="kite_live_option_stream",
        capture_session_id="session-1",
        source_record_id="snapshot-1",
        received_at=received_at,
        exchange_ts=None,
        payload_format="live-option-stream-snapshot@2",
        origin_kind="live_provider",
        envelope_json=envelope_json,
        payload=payload,
        payload_hash=payload_hash,
    )

    with pytest.raises(ValueError, match="BRONZE_ENVELOPE_HASH_INVALID"):
        reconciliation._validate_event_integrity(
            capture_event_id=event_id,
            envelope_hash="0" * 64,
            source="kite_live_option_stream",
            capture_session_id="session-1",
            source_record_id="snapshot-1",
            received_at=received_at,
            exchange_ts=None,
            payload_format="live-option-stream-snapshot@2",
            origin_kind="live_provider",
            envelope_json=envelope_json,
            payload=payload,
            payload_hash=payload_hash,
        )


def test_batch_fingerprint_is_recomputed_from_artifact_and_ordered_events() -> None:
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute(
            "CREATE TABLE bronze.input_artifacts "
            "(artifact_hash VARCHAR, artifact_bytes BLOB)"
        )
        conn.execute(
            "CREATE TABLE bronze.ingest_batches "
            "(batch_key VARCHAR, batch_fingerprint VARCHAR, input_file_hash VARCHAR, "
            "input_events BIGINT, inserted_variants BIGINT, exact_retries BIGINT, "
            "conflict_variants BIGINT)"
        )
        conn.execute(
            "CREATE TABLE bronze.event_variants "
            "(capture_event_id VARCHAR, envelope_hash VARCHAR, first_batch_key VARCHAR, "
            "ingest_sequence BIGINT)"
        )
        artifact = b"source-batch-artifact"
        artifact_hash = hashlib.sha256(artifact).hexdigest()
        events = [("event-1", "a" * 64), ("event-2", "b" * 64)]
        fingerprint = hashlib.sha256(
            json.dumps(
                {"input_file_hash": artifact_hash, "events": events},
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        conn.execute(
            "INSERT INTO bronze.input_artifacts VALUES (?, ?)",
            [artifact_hash, artifact],
        )
        conn.execute(
            "INSERT INTO bronze.ingest_batches VALUES (?, ?, ?, 2, 2, 0, 0)",
            ["batch-1", fingerprint, artifact_hash],
        )
        conn.executemany(
            "INSERT INTO bronze.event_variants VALUES (?, ?, 'batch-1', ?)",
            [(event_id, envelope_hash, index) for index, (event_id, envelope_hash) in enumerate(events, 1)],
        )

        reconciliation._verify_batch_fingerprints(conn, {"batch-1"}, label="TEST")

        conn.execute(
            "UPDATE bronze.ingest_batches SET batch_fingerprint=? WHERE batch_key='batch-1'",
            ["f" * 64],
        )
        with pytest.raises(ValueError, match="TEST_BATCH_FINGERPRINT_INVALID"):
            reconciliation._verify_batch_fingerprints(
                conn, {"batch-1"}, label="TEST"
            )
    finally:
        conn.close()

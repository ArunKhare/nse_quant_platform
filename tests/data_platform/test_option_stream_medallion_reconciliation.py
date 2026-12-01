from __future__ import annotations

from pathlib import Path
from typing import Any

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

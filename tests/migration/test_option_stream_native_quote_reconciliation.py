from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest

from nse_quant.data_platform import medallion_native_option_chain_bronze as native_bronze
from nse_quant.data_platform import medallion_reconciliation_snapshot as snapshots
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.medallion_native_option_chain_bronze import NativeBronzeRejected
from scripts.migration import reconcile_option_stream_native_quotes as reconciliation
from scripts.migration.reconcile_option_stream_native_quotes import compare_snapshot_documents


def _native_event_row(
    event_id: str,
    *,
    session_id: str,
    segment_key: str,
    sequence: int,
) -> tuple[Any, ...]:
    return (
        event_id,
        f"envelope-{event_id}",
        sequence,
        reconciliation.NATIVE_SOURCE,
        session_id,
        f"record-{event_id}",
        None,
        None,
        None,
        b"{}",
        f"payload-{event_id}",
        reconciliation.NATIVE_FORMAT,
        "live_provider",
        "{}",
        segment_key,
        f"job-{event_id}",
    )


def _empty_medallion_database(path: Path, *, include_audit: bool) -> None:
    with duckdb.connect(str(path)) as conn:
        BronzeEventStore(conn).initialize()
        if include_audit:
            conn.execute("CREATE SCHEMA medallion_audit")
            for table in (
                "jobs",
                "job_events",
                "capture_session_receipts",
                "option_stream_bronze_migrations",
                "native_iv30_bronze_migrations",
            ):
                conn.execute(f'CREATE TABLE medallion_audit."{table}" (id INTEGER)')


def _documents() -> tuple[dict[str, Any], dict[str, Any]]:
    tick_state = {
        "instrument_token": 101,
        "ltp": 102.0,
        "bid": 101.0,
        "ask": 103.0,
        "volume": 120,
        "oi": 1_200,
        "exchange_ts": "2026-12-11T10:00:00+00:00",
        "trade_ts": "2026-12-11T10:00:00+00:00",
        "received_at": "2026-12-11T10:00:00+00:00",
    }
    legacy = {
        "artifact_format": "live-option-stream-snapshot@2",
        "source_label": "kite_live_option_stream:session-001:2026-12-11T10:00:00+00:00:2026-12-17",
        "snapshot": {
            "underlying": "NIFTY",
            "trading_date": "2026-12-11",
            "snapshot_ts": "2026-12-11T10:00:00+00:00",
            "expiry": "2026-12-17",
            "spot": 25_000.0,
            "rows": [
                {
                    "ts": "2026-12-11T10:00:00+00:00",
                    "underlying": "NIFTY",
                    "expiry": "2026-12-17",
                    "strike": 25_000.0,
                    "option_type": "CE",
                    "tradingsymbol": "NIFTY26DEC25000CE",
                    "instrument_token": 101,
                    "lot_size": 75,
                    "spot": 25_000.0,
                    "ltp": 102.0,
                    "bid": 101.0,
                    "ask": 103.0,
                    "volume": 120,
                    "oi": 1_200,
                    "iv": 0.2,
                    "delta": 0.5,
                    "gamma": 0.01,
                    "vega": 2.0,
                    "theta": -1.0,
                    "quote_status": "ready",
                    "payload_json": json.dumps(tick_state),
                }
            ],
        },
    }
    native = {
        "source_label": "kite_live_option_chain:session-001:2026-12-11T10:00:00+00:00:2026-12-17",
        "snapshot": {
            "ts": "2026-12-11T10:00:00+00:00",
            "underlying": "NIFTY",
            "spot": 25_000.0,
            "expiry": "2026-12-17",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-17",
                        "strike": 25_000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 102.0,
                    "bid": 101.0,
                    "ask": 103.0,
                    "volume": 120,
                    "oi": 1_200,
                    "exchange_ts": "2026-12-11T10:00:00+00:00",
                    "trade_ts": "2026-12-11T10:00:00+00:00",
                    "received_at": "2026-12-11T10:00:00+00:00",
                }
            ],
        },
    }
    return legacy, native


def test_native_quote_reconciliation_accepts_shared_provider_fields() -> None:
    legacy, native = _documents()
    assert compare_snapshot_documents(legacy, native) == []


def test_native_recording_shards_are_stable_for_shuffled_input() -> None:
    rows = [
        _native_event_row("event-3", session_id="session-b", segment_key="batch-b", sequence=3),
        _native_event_row("event-1", session_id="session-a", segment_key="batch-a", sequence=1),
        _native_event_row("event-2", session_id="session-a", segment_key="batch-a", sequence=2),
        _native_event_row("event-4", session_id="session-a", segment_key="batch-c", sequence=4),
    ]

    first = reconciliation.partition_native_recordings(rows, worker_count=3)
    shuffled = reconciliation.partition_native_recordings(list(reversed(rows)), worker_count=3)

    def projection(shards: list[reconciliation.NativeRecordingShard]) -> list[tuple[Any, ...]]:
        return [
            (item.shard_id, item.session_id, item.segment_key, item.worker_index, [row[0] for _, row in item.rows])
            for item in shards
        ]

    assert projection(first) == projection(shuffled)
    assert sum(len(item.rows) for item in first) == len(rows)
    assert len({row[0] for item in first for _, row in item.rows}) == len(rows)
    assert all(item.worker_index == int(item.shard_id[:16], 16) % 3 for item in first)


def test_native_recording_shards_keep_cross_session_segment_references_separate() -> None:
    rows = [
        _native_event_row("event-a", session_id="session-a", segment_key="shared-batch", sequence=1),
        _native_event_row("event-b", session_id="session-b", segment_key="shared-batch", sequence=2),
    ]

    shards = reconciliation.partition_native_recordings(rows, worker_count=1)

    assert [(item.session_id, item.segment_key) for item in shards] == [
        ("session-a", "shared-batch"),
        ("session-b", "shared-batch"),
    ]
    assert len({item.shard_id for item in shards}) == 2
    assert native_bronze._segment_cache_key("session-a", "shared-batch") != native_bronze._segment_cache_key(
        "session-b", "shared-batch"
    )


def test_native_recording_shard_merge_rejects_duplicate_missing_and_conflicting_outputs() -> None:
    shards = reconciliation.partition_native_recordings(
        [
            _native_event_row("event-a", session_id="session-a", segment_key="batch-a", sequence=1),
            _native_event_row("event-b", session_id="session-b", segment_key="batch-b", sequence=2),
        ],
        worker_count=2,
    )
    outputs = [
        reconciliation.NativeRecordingShardOutput(shard_id=item.shard_id, worker_index=item.worker_index)
        for item in shards
    ]

    with pytest.raises(ValueError, match="SHARD_OUTPUT_DUPLICATE"):
        reconciliation.merge_native_recording_shards(shards, [outputs[0], outputs[0], outputs[1]])
    with pytest.raises(ValueError, match="SHARD_OUTPUT_MISSING"):
        reconciliation.merge_native_recording_shards(shards, outputs[:1])
    conflicting = reconciliation.NativeRecordingShardOutput(
        shard_id=shards[0].shard_id,
        worker_index=(shards[0].worker_index + 1) % 2,
    )
    with pytest.raises(ValueError, match="SHARD_ASSIGNMENT_CONFLICT"):
        reconciliation.merge_native_recording_shards(shards, [conflicting, outputs[1]])


def test_native_recording_shard_merge_is_order_independent_for_errors() -> None:
    shards = reconciliation.partition_native_recordings(
        [
            _native_event_row("event-a", session_id="session-a", segment_key="batch-a", sequence=1),
            _native_event_row("event-b", session_id="session-a", segment_key="batch-b", sequence=2),
        ],
        worker_count=2,
    )
    outputs = [
        reconciliation.NativeRecordingShardOutput(shard_id=item.shard_id, worker_index=item.worker_index)
        for item in shards
    ]
    for index, output in enumerate(outputs, start=1):
        output.recording_errors[("session-a", "REJECTED")] = {
            "session": "session-a",
            "reason": "REJECTED",
            "rejected_count": 1,
            "first_ordinal": index,
            "samples": [(index, {"capture_event_id": f"event-{index}", "envelope_hash": f"hash-{index}"})],
        }

    merged = reconciliation.merge_native_recording_shards(shards, outputs)
    reordered = reconciliation.merge_native_recording_shards(shards, list(reversed(outputs)))

    assert merged == reordered
    assert merged[1] == [
        {
            "session": "session-a",
            "reason": "REJECTED",
            "rejected_count": 2,
            "sample_events": [
                {"capture_event_id": "event-1", "envelope_hash": "hash-1"},
                {"capture_event_id": "event-2", "envelope_hash": "hash-2"},
            ],
        }
    ]


def test_reconcile_uses_verified_owner_snapshot_and_preserves_source(tmp_path: Path) -> None:
    source_path = tmp_path / "option-stream.duckdb"
    owner_path = tmp_path / "medallion.duckdb"
    _empty_medallion_database(source_path, include_audit=False)
    _empty_medallion_database(owner_path, include_audit=True)
    source_before = source_path.read_bytes()
    owner_before = owner_path.read_bytes()

    report = reconciliation.reconcile(source_path, owner_path)

    assert report["schema_version"] == "option-stream-native-quote-reconciliation@7"
    assert report["status"] == "FAIL"  # empty source inventory remains non-passing
    assert len(report["owner_snapshot"]["snapshot_sha256"]) == 64
    assert source_path.read_bytes() == source_before
    assert owner_path.read_bytes() == owner_before
    assert list((tmp_path / snapshots._SNAPSHOT_DIR).iterdir()) == []


def test_worker_parity_reuses_one_verified_snapshot(tmp_path: Path) -> None:
    source_path = tmp_path / "option-stream.duckdb"
    owner_path = tmp_path / "medallion.duckdb"
    _empty_medallion_database(source_path, include_audit=False)
    _empty_medallion_database(owner_path, include_audit=True)

    result = reconciliation.verify_worker_parity(source_path, owner_path, multi_workers=2)

    assert result["parity"] == "PASS"
    assert result["reconciliation_status"] == "FAIL"  # matching empty scans do not become a passing reconciliation
    assert result["single_worker_report_sha256"] == result["multi_worker_report_sha256"]
    assert result["runs"]["1"]["workers"] == 1
    assert result["runs"]["2"]["workers"] == 2
    assert result["runs"]["2"]["duckdb_threads"] == 2
    assert result["runs"]["2"]["duckdb_memory_limit"] == "1024MB"
    assert result["runs"]["2"]["python_peak_memory_bytes"] > 0
    assert list((tmp_path / snapshots._SNAPSHOT_DIR).iterdir()) == []


def test_native_workers_use_separate_read_only_snapshot_connections(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    rows: list[tuple[Any, ...]] = []
    worker_ids: set[int] = set()
    index = 0
    while len(rows) < 2:
        row = _native_event_row(
            f"event-{index}",
            session_id=f"session-{index}",
            segment_key=f"batch-{index}",
            sequence=index,
        )
        shard = reconciliation.partition_native_recordings([row], worker_count=2)[0]
        if not rows or shard.worker_index not in worker_ids:
            rows.append(row)
            worker_ids.add(shard.worker_index)
        index += 1

    class Cursor:
        def fetchall(self) -> list[tuple[Any, ...]]:
            return rows

    class Connection:
        def __init__(self) -> None:
            self.statements: list[str] = []
            self.closed = False

        def execute(self, statement: str, _parameters: object = None) -> Cursor:
            self.statements.append(statement)
            return Cursor()

        def close(self) -> None:
            self.closed = True

        def interrupt(self) -> None:
            pass

    coordinator = Connection()
    worker_connections: list[tuple[str, bool, Connection]] = []

    def connect(path: str, *, read_only: bool) -> Connection:
        worker = Connection()
        worker_connections.append((path, read_only, worker))
        return worker

    monkeypatch.setattr(reconciliation.duckdb, "connect", connect)

    def validate(
        connection: Connection,
        shard: reconciliation.NativeRecordingShard,
        *,
        event_id_counts: dict[str, int],
        validation_cache: dict[str, Any],
    ) -> reconciliation.NativeRecordingShardOutput:
        assert connection is not coordinator
        assert event_id_counts[shard.rows[0][1][0]] == 1
        validation_cache["sessions"][shard.session_id] = {}
        return reconciliation.NativeRecordingShardOutput(shard.shard_id, shard.worker_index)

    monkeypatch.setattr(reconciliation, "_validate_native_shard", validate)

    _inventory, _errors, stats = reconciliation._read_native(
        cast(duckdb.DuckDBPyConnection, coordinator),
        worker_count=2,
        snapshot_path=tmp_path / "verified-snapshot.duckdb",
        worker_threads=2,
        worker_memory_limit="1024MB",
    )

    assert len(worker_connections) == 2
    assert all(item[0] == str(tmp_path / "verified-snapshot.duckdb") and item[1] for item in worker_connections)
    assert all(item[2].closed for item in worker_connections)
    assert all("SET threads = 2" in item[2].statements for item in worker_connections)
    assert all("SET memory_limit = '1024MB'" in item[2].statements for item in worker_connections)
    assert stats["worker_count"] == 2
    assert stats["sessions_checked"] == 2


def test_native_quote_reconciliation_reports_quote_mark_and_identity_drift() -> None:
    legacy, native = _documents()
    native["snapshot"]["quotes"][0]["bid"] = 100.5
    native["snapshot"]["quotes"][0]["instrument"]["lot_size"] = 50

    mismatches = compare_snapshot_documents(legacy, native)

    assert {item["field"] for item in mismatches} == {
        "quotes[101].bid",
        "quotes[101].instrument.lot_size",
    }


def test_native_quote_reconciliation_ignores_legacy_derived_analytics() -> None:
    legacy, native = _documents()
    legacy["snapshot"]["rows"][0].update({"iv": 0.99, "delta": -0.9, "gamma": 9.0, "vega": 8.0, "theta": 7.0})

    assert compare_snapshot_documents(legacy, native) == []


def test_native_quote_reconciliation_rejects_unmatched_quote_tokens() -> None:
    legacy, native = _documents()
    native["snapshot"]["quotes"][0]["instrument"]["instrument_token"] = 202

    mismatches = compare_snapshot_documents(legacy, native)

    assert any(item.get("reason") == "MISSING_NATIVE_QUOTE" for item in mismatches)
    assert any(item.get("reason") == "NATIVE_ONLY_QUOTE" for item in mismatches)


def test_native_quote_reconciliation_reports_rejected_recording_lineage(
    monkeypatch: Any,
) -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA bronze")
    conn.execute(
        """
        CREATE TABLE bronze.event_variants (
            capture_event_id VARCHAR,
            envelope_hash VARCHAR,
            ingest_sequence BIGINT,
            source VARCHAR,
            capture_session_id VARCHAR,
            source_record_id VARCHAR,
            received_at TIMESTAMP,
            recorded_at TIMESTAMP,
            exchange_ts TIMESTAMP,
            payload BLOB,
            payload_hash VARCHAR,
            payload_format VARCHAR,
            origin_kind VARCHAR,
            envelope_json VARCHAR,
            first_batch_key VARCHAR,
            first_job_id VARCHAR
        )
        """
    )
    for index in (1, 2):
        conn.execute(
            """
            INSERT INTO bronze.event_variants
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"event-{index:03d}",
                f"envelope-{index:03d}",
                index,
                reconciliation.NATIVE_SOURCE,
                "session-001",
                f"record-{index:03d}",
                "2026-12-11T10:00:00",
                "2026-12-11T10:00:00",
                "2026-12-11T10:00:00",
                json.dumps({"source_label": "kite_live_option_chain:session-001"}).encode(),
                f"payload-{index:03d}",
                reconciliation.NATIVE_FORMAT,
                "live_provider",
                "{}",
                f"batch-{index:03d}",
                f"job-{index:03d}",
            ],
        )

    seen_caches: list[dict[str, Any] | None] = []
    seen_event_rows: list[tuple[Any, ...] | None] = []

    def reject_recording(*_args: Any, **kwargs: Any) -> tuple[str, bytes]:
        seen_caches.append(kwargs.get("validation_cache"))
        seen_event_rows.append(kwargs.get("event_row"))
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_NOT_SUCCEEDED")

    monkeypatch.setattr(reconciliation, "read_recording_owner", reject_recording)
    try:
        inventory, errors, stats = reconciliation._read_native(conn)
    finally:
        conn.close()

    assert inventory == {}
    assert len(seen_caches) == 2
    assert [row[0] for row in seen_event_rows if row is not None] == ["event-001", "event-002"]
    assert all(row is not None and len(row) == 16 for row in seen_event_rows)
    assert seen_caches[0] is not None
    assert seen_caches[0] is seen_caches[1]
    assert stats["recordings_examined"] == 2
    assert stats["event_rows_preloaded"] == 2
    assert stats["per_event_event_row_queries_avoided"] == 2
    assert stats["ambiguous_event_id_count"] == 0
    assert stats["recordings_rejected"] == 2
    assert stats["sessions_checked"] == 0
    assert stats["sessions_rejected"] == 0
    assert stats["segments_checked"] == 0
    assert stats["segments_rejected"] == 0
    assert stats["session_cache_hits"] == 0
    assert stats["session_cache_misses"] == 0
    assert stats["segment_cache_hits"] == 0
    assert stats["segment_cache_misses"] == 0
    assert stats["query_seconds"] >= 0
    assert stats["validation_seconds"] >= 0
    assert stats["total_seconds"] >= 0
    assert errors == [
        {
            "session": "session-001",
            "reason": "NATIVE_BRONZE_AUDIT_JOB_NOT_SUCCEEDED",
            "rejected_count": 2,
            "sample_events": [
                {"capture_event_id": "event-001", "envelope_hash": "envelope-001"},
                {"capture_event_id": "event-002", "envelope_hash": "envelope-002"},
            ],
        }
    ]


def test_migration_receipt_verification_batches_queries_and_preserves_exact_checks() -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute("CREATE SCHEMA bronze")
    conn.execute(
        """
        CREATE TABLE medallion_audit.option_stream_bronze_migrations (
            source_capture_event_id VARCHAR,
            source_envelope_hash VARCHAR,
            source_batch_key VARCHAR,
            source_batch_fingerprint VARCHAR,
            source_first_job_id VARCHAR,
            source_recorded_at VARCHAR,
            source_ingest_sequence BIGINT,
            source_batch_committed_at VARCHAR,
            target_batch_key VARCHAR,
            target_batch_fingerprint VARCHAR,
            target_first_job_id VARCHAR,
            status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.ingest_batches (
            batch_key VARCHAR,
            batch_fingerprint VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.event_variants (
            capture_event_id VARCHAR,
            envelope_hash VARCHAR,
            payload BLOB,
            envelope_json VARCHAR,
            first_batch_key VARCHAR,
            first_job_id VARCHAR,
            source VARCHAR,
            payload_format VARCHAR,
            origin_kind VARCHAR
        )
        """
    )

    items: list[tuple[tuple[str, str, str, str], dict[str, Any]]] = []
    for index in (1, 2):
        event_id = f"event-{index}"
        envelope_hash = f"envelope-{index}"
        payload = f"payload-{index}".encode()
        source_batch_key = f"source-batch-{index}"
        target_batch_key = f"target-batch-{index}"
        fingerprint = f"fingerprint-{index}"
        recorded_at = f"2026-12-11T10:0{index}:00+00:00"
        committed_at = f"2026-12-11T10:0{index}:01+00:00"
        source_job = f"source-job-{index}"
        target_job = f"target-job-{index}"
        conn.execute(
            """
            INSERT INTO medallion_audit.option_stream_bronze_migrations
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'MIGRATED')
            """,
            [
                event_id,
                envelope_hash,
                source_batch_key,
                fingerprint,
                source_job,
                recorded_at,
                index,
                committed_at,
                target_batch_key,
                fingerprint,
                target_job,
            ],
        )
        conn.execute(
            "INSERT INTO bronze.ingest_batches VALUES (?, ?)",
            [target_batch_key, fingerprint],
        )
        target_payload = payload if index == 1 else b"corrupt-target-payload"
        conn.execute(
            """
            INSERT INTO bronze.event_variants
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'live_provider')
            """,
            [
                event_id,
                envelope_hash,
                target_payload,
                f'{{"event":"{event_id}"}}',
                target_batch_key,
                target_job,
                reconciliation.LEGACY_SOURCE,
                reconciliation.LEGACY_FORMAT,
            ],
        )
        key = ("session-001", recorded_at, "2026-12-17", "NIFTY")
        items.append(
            (
                key,
                {
                    "capture_event_id": event_id,
                    "envelope_hash": envelope_hash,
                    "source_batch_key": source_batch_key,
                    "recording_fingerprint": fingerprint,
                    "source_first_job_id": source_job,
                    "source_recorded_at": recorded_at,
                    "source_ingest_sequence": index,
                    "source_batch_committed_at": committed_at,
                    "document_bytes": payload,
                    "envelope_json": f'{{"event":"{event_id}"}}',
                },
            )
        )

    try:
        errors, receipt_batches, target_batches = reconciliation._verify_migration_receipts_batch(
            conn,
            items,
            batch_size=1,
        )
    finally:
        conn.close()

    assert receipt_batches == 2
    assert target_batches == 2
    assert errors == [
        {
            "session": "session-001",
            "timestamp": items[1][0][1],
            "reason": "OPTION_STREAM_OWNER_MIGRATION_TARGET_MISMATCH",
        }
    ]


def test_native_recording_verifier_uses_preloaded_event_row_without_query() -> None:
    class NoQueryConnection:
        def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("preloaded event verification must not query event_variants")

    capture_event_id = "a" * 64
    snapshot_id = "b" * 64
    envelope_hash = "c" * 64
    event_row: tuple[Any, ...] = (
        capture_event_id,
        "d" * 64,
        1,
        reconciliation.NATIVE_SOURCE,
        "session-001",
        "record-001",
        "2026-12-11T10:00:00",
        "2026-12-11T10:00:00",
        "2026-12-11T10:00:00",
        b"{}",
        snapshot_id,
        reconciliation.NATIVE_FORMAT,
        "live_provider",
        "{}",
        "batch-001",
        "job-001",
    )

    try:
        native_bronze._read_recording_bytes_unchecked(
            NoQueryConnection(),
            source_label="kite_live_option_chain:session-001:2026-12-11T10:00:00+00:00:2026-12-17",
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
            event_row=event_row,
        )
    except NativeBronzeRejected as exc:
        assert str(exc) == "NATIVE_BRONZE_EVENT_ENVELOPE_INVALID"
    else:
        raise AssertionError("invalid preloaded envelope must be rejected")


def test_native_quote_reconciliation_rejects_ambiguous_event_ids() -> None:
    class ScanConnection:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self.rows = rows

        def execute(self, *_args: Any, **_kwargs: Any) -> ScanConnection:
            return self

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self.rows

    payload = json.dumps({"source_label": "kite_live_option_chain:session-001"}).encode()
    common: tuple[Any, ...] = (
        "event-duplicate",
        "envelope-one",
        1,
        reconciliation.NATIVE_SOURCE,
        "session-001",
        "record-001",
        "2026-12-11T10:00:00",
        "2026-12-11T10:00:00",
        "2026-12-11T10:00:00",
        payload,
        "a" * 64,
        reconciliation.NATIVE_FORMAT,
        "live_provider",
        "{}",
        "batch-001",
        "job-001",
    )
    duplicate = (*common[:1], "envelope-two", *common[2:])
    inventory, errors, stats = reconciliation._read_native(
        ScanConnection([common, duplicate])  # type: ignore[arg-type]
    )

    assert inventory == {}
    assert stats["recordings_examined"] == 2
    assert stats["event_rows_preloaded"] == 2
    assert stats["per_event_event_row_queries_avoided"] == 2
    assert stats["ambiguous_event_id_count"] == 1
    assert stats["recordings_rejected"] == 2
    assert errors == [
        {
            "session": "session-001",
            "reason": "NATIVE_BRONZE_EVENT_MISSING_OR_CONFLICTED",
            "rejected_count": 2,
            "sample_events": [
                {"capture_event_id": "event-duplicate", "envelope_hash": "envelope-one"},
                {"capture_event_id": "event-duplicate", "envelope_hash": "envelope-two"},
            ],
        }
    ]

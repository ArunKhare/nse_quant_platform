"""Integration tests for the continuous single-writer capture consumer."""

from __future__ import annotations

import hashlib
import json
import tarfile
from datetime import UTC, date, datetime, timedelta
from multiprocessing import get_context
from pathlib import Path
from typing import Any, cast

import duckdb
import orjson
import pytest

from nse_quant.core.constants import IST
from nse_quant.core.settings import MedallionWarmupPolicySettings, MedallionWarmupSettings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform import native_kite_capture as capture_module
from nse_quant.data_platform import native_surface_recording
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import (
    BronzeEvent,
    BronzeEventStore,
    qualified_bronze_name,
)
from nse_quant.data_platform.historical_candle_capture import capture_provider_candles
from nse_quant.data_platform.json_codec import dumps_pretty, sha256_hex
from nse_quant.data_platform.manifests import ManifestStore
from nse_quant.data_platform.medallion_capture_consumer import (
    MedallionCaptureConsumer,
    MedallionOwnerAlreadyRunning,
)
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    NativeBronzeRejected,
    _verify_attempt_manifest_segment,
    _verify_session_attempt_job,
    latest_snapshot_cohort_pins_owner,
)
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    read_option_chain_snapshot_bronze as read_medallion_native_snapshot,
)
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    read_option_chain_snapshot_bronze_owner as read_medallion_native_snapshot_owner,
)
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    read_recording_bytes as read_medallion_native_recording_bytes,
)
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    read_recording_owner as read_medallion_native_recording_owner,
)
from nse_quant.data_platform.native_kite_capture import (
    CaptureFailure,
    RawFrameJournal,
    RawFrameJournalWorker,
    verify_sealed_session,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    VERSION as NATIVE_CODEC_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    make_snapshot,
)


def _capture_session(
    journal_root: Path,
    name: str,
    *,
    audit_success: bool = True,
    clean: bool = True,
    records: int = 2,
    max_segment_records: int = 1000,
) -> Path:
    session_dir = journal_root / name
    journal = RawFrameJournal(session_dir, name, max_segment_records=max_segment_records)
    audit_conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_decoded_ticks@1",
            actor_id="kite_stream",
            scope_ref=name,
            code_revision="capture-test-revision",
            config_hash="a" * 64,
        )
        ledger.transition(job, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=job)
        received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
        for token in range(1, records + 1):
            assert worker.submit_tick(
                {"instrument_token": 100 + token, "last_price": 200.0 + token},
                received_at=received_at,
            )
        assert worker.close(clean=clean) is clean
        if audit_success:
            ledger.transition(job, JobState.SUCCEEDED)
        else:
            ledger.transition(job, JobState.FAILED, "CAPTURE_FAILED")
    finally:
        audit_conn.close()
    return session_dir


def _capture_historical_candle_session(journal_root: Path, name: str) -> Path:
    capture_provider_candles(
        journal_root=journal_root,
        session_id=name,
        candles=[
            {
                "date": datetime(2026, 11, 30, 10, 0),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 1250,
                "oi": 0,
                "symbol": "NIFTY",
                "interval": "1m",
                "instrument_token": 256265,
            }
        ],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="capture-test-revision",
    )
    return journal_root / name


def _capture_historical_daily_candle_session(journal_root: Path, name: str) -> Path:
    capture_provider_candles(
        journal_root=journal_root,
        session_id=name,
        candles=[
            {
                "date": datetime(2026, 11, 30),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 1250,
                "oi": 0,
                "symbol": "NIFTY",
                "interval": "day",
                "instrument_token": 256265,
            }
        ],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="capture-test-revision",
        interval="day",
    )
    return journal_root / name


def _consumer(
    tmp_path: Path,
    journal_root: Path,
    *,
    segment_prepare_workers: int = 2,
) -> MedallionCaptureConsumer:
    root = tmp_path / "medallion"
    return MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=root / "medallion.duckdb",
        manifest_root=root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision="cccccccccccccccccccccccccccccccccccccccc",
        poll_seconds=0.01,
        segment_prepare_workers=segment_prepare_workers,
    )


def _write_pruned_archive(consumer: MedallionCaptureConsumer, session_id: str) -> Path:
    session_dir = _capture_session(consumer.journal_root, session_id, records=1)
    manifests = ManifestStore(consumer.manifest_root)
    acknowledgement_refs = consumer._preserve_acknowledgements(session_dir, manifests)
    segments = verify_sealed_session(
        session_dir,
        acknowledgement_manifest_root=consumer.manifest_root,
    )
    verified_segments = [
        {"file": item.path.name, "sha256": item.sha256, "records": item.records}
        for item in segments
    ]
    plan = {
        "command": "medallion.ingest_kite_session@1",
        "session_id": session_id,
        "acknowledgements": acknowledgement_refs,
        "segments": verified_segments,
        "target_db": str(consumer.medallion_db),
        "actor": consumer.actor,
        "code_revision": consumer.code_revision,
    }
    plan_bytes = orjson.dumps(plan, option=orjson.OPT_SORT_KEYS)
    session_manifest_sha256 = sha256_hex(plan_bytes)
    manifests.put(plan_bytes)

    audit_job_id = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))["audit_job_id"]
    acknowledgement_sha256s = {
        path.name: sha256_hex(path.read_bytes())
        for path in sorted(session_dir.glob("ack-*.json"))
    }

    parquet_root = consumer.medallion_db.parent / "bronze_parquet"
    parquet_partition = parquet_root / "event_variants" / f"session_id={session_id}"
    parquet_partition.mkdir(parents=True, exist_ok=True)
    parquet_file = parquet_partition / "part-0000.parquet"
    parquet_file.write_bytes(b"verified parquet bytes")
    parity_evidence = {
        "session_id": session_id,
        "verified_at_utc": "2027-01-01T10:01:30+00:00",
        "report": {
            "session_id": session_id,
            "payload_format": "kite_decoded_tick_json@1",
            "parity_ok": True,
            "duplicate_free": True,
            "source_identity_preserved": True,
            "compaction_safe": True,
            "diff": {
                "missing_in_silver_distinct_events": 0,
                "extra_in_silver_distinct_events": 0,
            },
        },
    }
    parity_digest = sha256_hex(dumps_pretty(parity_evidence, sort_keys=True, indent=2).encode("utf-8"))
    offload_payload = {
        "session_id": session_id,
        "duckdb_pruned": True,
        "parity_evidence": parity_evidence,
        "parity_evidence_sha256": parity_digest,
        "pruned_at_utc": "2027-01-01T10:01:00+00:00",
        "parquet_files": [
            {
                "name": parquet_file.name,
                "sha256": hashlib.sha256(parquet_file.read_bytes()).hexdigest(),
                "bytes": parquet_file.stat().st_size,
            }
        ],
    }
    offload_payload["manifest_sha256"] = sha256_hex(
        dumps_pretty(offload_payload, sort_keys=True, indent=2).encode("utf-8")
    )
    (parquet_partition / "_offload_manifest.json").write_text(
        json.dumps(offload_payload),
        encoding="utf-8",
    )

    archive_dir = consumer.medallion_db.parent / "archive" / "journals" / session_id
    archive_dir.mkdir(parents=True, exist_ok=True)
    archive_path = archive_dir / "segments.tar.gz"
    with tarfile.open(archive_path, mode="w:gz", compresslevel=6) as archive:
        for item in segments:
            archive.add(item.path, arcname=item.path.name, recursive=False)
            seal_path = session_dir / f"{item.path.name}.seal.json"
            archive.add(seal_path, arcname=seal_path.name, recursive=False)
    archive_bytes = archive_path.read_bytes()
    archive_manifest = {
        "capture_session_id": session_id,
        "archive_file": str(archive_path),
        "archive_bytes": len(archive_bytes),
        "archive_sha256": hashlib.sha256(archive_bytes).hexdigest(),
        "file_count": len(segments) * 2,
        "members": sorted(
            [item.path.name for item in segments]
            + [f"{item.path.name}.seal.json" for item in segments]
        ),
        "segment_count": len(segments),
        "seal_count": len(segments),
        "originals_deleted": True,
        "deleted_file_count": len(segments) * 2,
        "parity_evidence": parity_evidence,
        "parity_evidence_sha256": parity_digest,
        "bronze_pruned_at_utc": "2027-01-01T10:01:00+00:00",
        "last_unlink_at_utc": "2027-01-01T10:02:00+00:00",
        "capture_audit_job_id": audit_job_id,
        "capture_audit_sha256": hashlib.sha256((session_dir / "audit.duckdb").read_bytes()).hexdigest(),
        "session_start_sha256": hashlib.sha256((session_dir / "session_start.json").read_bytes()).hexdigest(),
        "session_final_sha256": hashlib.sha256((session_dir / "session_final.json").read_bytes()).hexdigest(),
        "acknowledgement_sha256s": acknowledgement_sha256s,
        "verified_segments": verified_segments,
        "verified_segment_count": len(segments),
        "verified_record_count": sum(item.records for item in segments),
        "ingestion_job_id": f"ingestion-{session_id}",
        "session_manifest_sha256": session_manifest_sha256,
        "ingestion_receipt_segment_count": len(segments),
        "ingestion_receipt_record_count": sum(item.records for item in segments),
        "native_option_chain_session_receipt": False,
    }
    archive_manifest["manifest_sha256"] = sha256_hex(
        dumps_pretty(archive_manifest, sort_keys=True, indent=2).encode("utf-8")
    )
    (archive_dir / "archive_manifest.json").write_text(
        json.dumps(archive_manifest),
        encoding="utf-8",
    )
    for item in segments:
        item.path.unlink()
        (session_dir / f"{item.path.name}.seal.json").unlink()
    return archive_path


def _make_pruned_archive_conn(
    *,
    session_id: str = "session-pruned",
    bronze_rows: int = 0,
    manifest_sha256: str = "a" * 64,
    ingestion_job_id: str | None = None,
) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA bronze")
    conn.execute(
        """
        CREATE TABLE bronze.event_variants (
            capture_session_id VARCHAR,
            first_batch_key VARCHAR,
            payload_format VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.archive_parquet_rows (
            capture_session_id VARCHAR,
            first_batch_key VARCHAR,
            payload_format VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.input_artifacts (
            artifact_hash VARCHAR,
            artifact_bytes BLOB,
            recorded_at TIMESTAMPTZ,
            first_job_id VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.ingest_batches (
            batch_key VARCHAR,
            batch_fingerprint VARCHAR,
            input_file_hash VARCHAR,
            input_events BIGINT,
            inserted_variants BIGINT,
            exact_retries BIGINT,
            conflict_variants BIGINT,
            last_sequence BIGINT,
            job_id VARCHAR,
            committed_at TIMESTAMPTZ
        )
        """
    )
    if bronze_rows:
        conn.executemany(
            "INSERT INTO bronze.event_variants (capture_session_id) VALUES (?)",
            [(session_id,)] * bronze_rows,
        )
    conn.execute(
        """
        CREATE VIEW bronze.event_variants_unified AS
        SELECT * FROM bronze.event_variants
        UNION ALL
        SELECT * FROM bronze.archive_parquet_rows
        """
    )
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE TABLE silver.market_observations (capture_session_id VARCHAR)")
    conn.execute("INSERT INTO silver.market_observations VALUES (?)", [session_id])
    conn.execute(
        """
        CREATE TABLE silver.native_option_chain_session_receipts (
            capture_session_id VARCHAR,
            parent_job_id VARCHAR,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.capture_session_receipts (
            capture_session_id VARCHAR,
            ingestion_job_id VARCHAR,
            manifest_sha256 VARCHAR,
            segment_count BIGINT,
            record_count BIGINT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.jobs (
            job_id VARCHAR,
            command_name VARCHAR,
            parent_job_id VARCHAR,
            scope_ref VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.job_events (
            job_id VARCHAR,
            event_index BIGINT,
            state VARCHAR,
            recorded_at TIMESTAMPTZ,
            reason_code VARCHAR
        )
        """
    )
    _add_pruned_session_receipt(
        conn,
        session_id,
        manifest_sha256=manifest_sha256,
        ingestion_job_id=ingestion_job_id,
    )
    return conn


def _add_pruned_session_receipt(
    conn: duckdb.DuckDBPyConnection,
    session_id: str,
    *,
    manifest_sha256: str = "a" * 64,
    ingestion_job_id: str | None = None,
    segment_count: int = 1,
    record_count: int = 1,
) -> None:
    job_id = ingestion_job_id or f"ingestion-{session_id}"
    conn.execute(
        "INSERT INTO medallion_audit.capture_session_receipts VALUES (?, ?, ?, ?, ?)",
        [session_id, job_id, manifest_sha256, segment_count, record_count],
    )
    conn.execute(
        "INSERT INTO medallion_audit.jobs VALUES (?, ?, NULL, ?)",
        [job_id, "medallion.ingest_kite_session@1", "sha256:" + manifest_sha256],
    )
    conn.execute(
        """
        INSERT INTO medallion_audit.job_events VALUES
            (?, 1, 'PLANNED', now(), NULL),
            (?, 2, 'RUNNING', now(), NULL),
            (?, 3, 'SUCCEEDED', now(), NULL)
        """,
        [job_id, job_id, job_id],
    )
    conn.execute(
        "INSERT INTO silver.native_option_chain_session_receipts VALUES (?, ?, FALSE, FALSE)",
        [session_id, job_id],
    )


def _archive_receipt_pins(consumer: MedallionCaptureConsumer, session_id: str) -> dict[str, object]:
    archive_manifest_path = (
        consumer.medallion_db.parent / "archive" / "journals" / session_id / "archive_manifest.json"
    )
    archive_manifest = json.loads(archive_manifest_path.read_text(encoding="utf-8"))
    return {
        "manifest_sha256": archive_manifest["session_manifest_sha256"],
        "ingestion_job_id": archive_manifest["ingestion_job_id"],
        "segment_count": archive_manifest["ingestion_receipt_segment_count"],
        "record_count": archive_manifest["ingestion_receipt_record_count"],
    }


def _populate_archive_segment_receipts(
    conn: duckdb.DuckDBPyConnection,
    consumer: MedallionCaptureConsumer,
    session_id: str,
) -> None:
    archive_dir = consumer.medallion_db.parent / "archive" / "journals" / session_id
    archive_manifest = json.loads((archive_dir / "archive_manifest.json").read_text(encoding="utf-8"))
    ingestion_job_id = str(archive_manifest["ingestion_job_id"])
    with tarfile.open(archive_dir / "segments.tar.gz", mode="r:gz") as archive:
        for segment in archive_manifest["verified_segments"]:
            segment_name = str(segment["file"])
            segment_sha = str(segment["sha256"])
            segment_records = int(segment["records"])
            member = archive.extractfile(segment_name)
            assert member is not None
            raw = member.read()
            assert sha256_hex(raw) == segment_sha
            batch_key = f"kite:{session_id}:{segment_name}:{segment_sha}"
            child_job_id = f"segment-{session_id}-{segment_name}"
            segment_plan = {
                "session_id": session_id,
                "segment": segment_name,
                "sha256": segment_sha,
            }
            segment_scope = "sha256:" + sha256_hex(
                orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
            )
            conn.execute(
                """
                INSERT INTO bronze.input_artifacts
                VALUES (?, ?, now(), ?)
                """,
                [segment_sha, raw, child_job_id],
            )
            conn.execute(
                """
                INSERT INTO bronze.ingest_batches
                VALUES (?, ?, ?, ?, ?, 0, 0, 1, ?, now())
                """,
                [batch_key, "e" * 64, segment_sha, segment_records, segment_records, child_job_id],
            )
            conn.execute(
                """
                INSERT INTO medallion_audit.jobs
                VALUES (?, 'medallion.ingest_kite_segment@1', ?, ?)
                """,
                [child_job_id, ingestion_job_id, segment_scope],
            )
            conn.execute(
                """
                INSERT INTO medallion_audit.job_events VALUES
                    (?, 1, 'PLANNED', now(), NULL),
                    (?, 2, 'RUNNING', now(), NULL),
                    (?, 3, 'SUCCEEDED', now(), NULL)
                """,
                [child_job_id, child_job_id, child_job_id],
            )
            conn.executemany(
                "INSERT INTO bronze.archive_parquet_rows VALUES (?, ?, 'kite_decoded_tick_json@1')",
                [(session_id, batch_key)] * segment_records,
            )
    conn.execute(
        """
        CREATE OR REPLACE VIEW bronze.event_variants_unified AS
        SELECT * FROM bronze.event_variants
        UNION ALL
        SELECT * FROM bronze.archive_parquet_rows
        """
    )


def _make_pruned_archive_conn_for_consumer(
    consumer: MedallionCaptureConsumer,
    *,
    session_id: str,
    bronze_rows: int = 0,
) -> duckdb.DuckDBPyConnection:
    pins = _archive_receipt_pins(consumer, session_id)
    conn = _make_pruned_archive_conn(
        session_id=session_id,
        bronze_rows=bronze_rows,
        manifest_sha256=str(pins["manifest_sha256"]),
        ingestion_job_id=str(pins["ingestion_job_id"]),
        segment_count=int(pins["segment_count"]),
        record_count=int(pins["record_count"]),
    )
    _populate_archive_segment_receipts(conn, consumer, session_id)
    return conn


def test_segment_prepare_worker_count_is_applied_to_consumer(tmp_path: Path) -> None:
    journal_root = tmp_path / "journals"
    journal_root.mkdir(parents=True)

    consumer = _consumer(tmp_path, journal_root, segment_prepare_workers=4)

    assert consumer.segment_prepare_workers == 4


def test_archive_sha256_mismatch_fails_closed(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    archive_path = _write_pruned_archive(consumer, "session-pruned")
    archive_bytes = archive_path.read_bytes()
    archive_path.write_bytes(archive_bytes[:-1] + bytes([archive_bytes[-1] ^ 1]))
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned")
    try:
        is_pruned, reason = consumer._is_session_pruned_and_archived(
            conn,
            journal_root / "session-pruned",
            cycle_token=object(),
        )
    finally:
        conn.close()
    assert not is_pruned
    assert reason == "ARCHIVE_SHA256_MISMATCH"


def test_missing_session_receipt_still_uses_fully_verified_archive_for_segment_replay(
    tmp_path: Path,
) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned")
    conn.execute(
        "DELETE FROM medallion_audit.capture_session_receipts WHERE capture_session_id='session-pruned'"
    )
    try:
        should_skip, skip_reason = consumer._is_session_pruned_and_archived(
            conn,
            journal_root / "session-pruned",
            cycle_token=object(),
        )
        assert not should_skip
        assert skip_reason == "DURABLE_SESSION_RECEIPT_MISSING_OR_DUPLICATE"

        source_table = consumer._session_receipt_variants_table(
            conn,
            session_id="session-pruned",
            cycle_token=object(),
        )
        assert source_table == qualified_bronze_name(conn, "event_variants_unified")

        outcomes = consumer._consume_ready_sessions(
            conn,
            cast(Any, None),
            cast(Any, None),
            cast(Any, None),
        )
        assert outcomes == [
            {
                "status": "ARCHIVED_SESSION_RECEIPT_MISSING",
                "session_id": "session-pruned",
                "reason": "PINNED_PARENT_AND_SEGMENT_RECEIPTS_REQUIRE_EXPLICIT_RECONSTRUCTION",
                "archive_source_verification": "ARCHIVE_READ_SOURCE_VERIFIED",
                "decision_eligibility_asserted": False,
            }
        ]
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name='medallion.ingest_kite_session@1'"
        ).fetchone() == (1,)
    finally:
        conn.close()


def test_archive_fast_path_requires_durable_session_receipt(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned")
    conn.execute("DELETE FROM medallion_audit.capture_session_receipts WHERE capture_session_id='session-pruned'")
    try:
        is_pruned, reason = consumer._is_session_pruned_and_archived(
            conn,
            journal_root / "session-pruned",
            cycle_token=object(),
        )
    finally:
        conn.close()
    assert not is_pruned
    assert reason == "DURABLE_SESSION_RECEIPT_MISSING_OR_DUPLICATE"


def test_archive_fast_path_requires_native_silver_session_receipt(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned")
    conn.execute("DROP VIEW bronze.event_variants_unified")
    conn.execute(
        """
        CREATE VIEW bronze.event_variants_unified AS
        SELECT * FROM bronze.event_variants
        UNION ALL
        SELECT * FROM bronze.archive_parquet_rows
        UNION ALL
        SELECT 'session-pruned', NULL, 'native-option-chain-snapshot@1'
        """
    )
    conn.execute("DELETE FROM silver.native_option_chain_session_receipts WHERE capture_session_id='session-pruned'")
    try:
        is_pruned, reason = consumer._is_session_pruned_and_archived(
            conn,
            journal_root / "session-pruned",
            cycle_token=object(),
        )
    finally:
        conn.close()
    assert not is_pruned
    assert reason == "NATIVE_SILVER_SESSION_RECEIPT_MISSING"


def test_partial_prune_is_not_treated_as_archived_session(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned", bronze_rows=1)
    try:
        is_pruned, reason = consumer._is_session_pruned_and_archived(
            conn,
            journal_root / "session-pruned",
            cycle_token=object(),
        )
    finally:
        conn.close()
    assert not is_pruned
    assert reason == "BRONZE_ROWS_REMAIN"


def test_segment_receipt_counts_fall_back_to_unified_bronze_view(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True, exist_ok=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-pruned")
    conn.execute(
        """
        CREATE OR REPLACE VIEW bronze.event_variants_unified AS
        SELECT capture_session_id, first_batch_key, payload_format
        FROM bronze.event_variants
        UNION ALL
        SELECT 'session-pruned', 'batch-1', 'kite_decoded_tick_json@1'
        """
    )
    try:
        base_variants = consumer._segment_receipt_variants_table(conn)
        base_count = conn.execute(f"SELECT COUNT(*) FROM {base_variants}").fetchone()
        variants = consumer._session_receipt_variants_table(conn, session_id="session-pruned")
        count = conn.execute(
            f"SELECT COUNT(*) FROM {variants} WHERE capture_session_id = ? AND first_batch_key = ?",
            ["session-pruned", "batch-1"],
        ).fetchone()
    finally:
        conn.close()
    assert base_count == (0,)
    assert count == (1,)


def test_offload_manifest_verdict_cache_is_bounded_to_cycle(tmp_path: Path) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, "session-pruned")
    manifest_path = next((consumer.medallion_db.parent / "bronze_parquet").rglob("_offload_manifest.json"))
    cycle_token = object()
    assert consumer._get_offload_manifest_verdict("session-pruned", cycle_token=cycle_token) == (
        True,
        "OFFLOAD_VERIFIED",
    )

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["duckdb_pruned"] = False
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    assert consumer._get_offload_manifest_verdict("session-pruned", cycle_token=cycle_token) == (
        True,
        "OFFLOAD_VERIFIED",
    )
    assert consumer._get_offload_manifest_verdict("session-pruned", cycle_token=object()) == (
        False,
        "OFFLOAD_NOT_PRUNED_OR_INVALID",
    )


class _CountingConnection:
    """Record SQL while delegating to a real DuckDB connection."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self.statements: list[str] = []

    def execute(self, sql: str, *args: Any) -> Any:
        self.statements.append(" ".join(sql.split()))
        return self._conn.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def session_count_queries(self) -> int:
        return sum(
            sql.upper().startswith("SELECT COUNT(*)")
            and "event_variants" in sql
            and sql.endswith("WHERE capture_session_id = ?")
            for sql in self.statements
        )


def _count_manifest_walks(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    walks: list[Path] = []
    original = Path.rglob

    def counting(self: Path, pattern: str, **kwargs: Any) -> Any:
        if pattern == "_offload_manifest.json":
            walks.append(self)
        return original(self, pattern, **kwargs)

    monkeypatch.setattr(Path, "rglob", counting)
    return walks


def _count_hashes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    hashed: list[str] = []
    original = consumer_module.sha256_file

    def counting(path: Path, *args: Any, **kwargs: Any) -> str:
        hashed.append(Path(path).name)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(consumer_module, "sha256_file", counting)
    return hashed


def test_cycle_token_indexes_offload_manifests_once_and_reuses_verdicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    sessions = ("session-a", "session-b")
    for session_id in sessions:
        _write_pruned_archive(consumer, session_id)
    raw_conn = _make_pruned_archive_conn_for_consumer(consumer, session_id="session-a")
    raw_conn.execute("INSERT INTO silver.market_observations VALUES ('session-b')")
    session_b_pins = _archive_receipt_pins(consumer, "session-b")
    _add_pruned_session_receipt(
        raw_conn,
        "session-b",
        manifest_sha256=str(session_b_pins["manifest_sha256"]),
        ingestion_job_id=str(session_b_pins["ingestion_job_id"]),
        segment_count=int(session_b_pins["segment_count"]),
        record_count=int(session_b_pins["record_count"]),
    )
    _populate_archive_segment_receipts(raw_conn, consumer, "session-b")
    conn = _CountingConnection(raw_conn)
    walks = _count_manifest_walks(monkeypatch)
    hashed = _count_hashes(monkeypatch)
    cycle_token = object()
    try:
        for session_id in sessions:
            assert consumer._is_session_pruned_and_archived(
                cast(Any, conn), journal_root / session_id, cycle_token=cycle_token
            ) == (True, "PRUNED_AND_ARCHIVED")
        for _ in range(3):
            for session_id in sessions:
                table = consumer._session_receipt_variants_table(
                    cast(Any, conn), session_id=session_id, cycle_token=cycle_token
                )
                assert table == qualified_bronze_name(raw_conn, "event_variants_unified")
        assert len(walks) == 1
        assert sorted(hashed) == sorted(
            [
                "audit.duckdb",
                "session_start.json",
                "session_final.json",
                "ack-000000000001.json",
                "part-0000.parquet",
                "segments.tar.gz",
            ] * 2
        )
        # One scan check and one receipt-table check per session.
        assert conn.session_count_queries() == 4

        # A new cycle re-verifies and holds only what that cycle touched.
        consumer._session_receipt_variants_table(cast(Any, conn), session_id="session-a", cycle_token=object())
        assert len(walks) == 2
        assert len(hashed) == 6 * (len(sessions) + 1)
        assert set(consumer._receipt_variants_table_cache) == {"session-a"}
        assert set(consumer._pruned_archive_cache) == {"session-a"}
        assert set(consumer._offload_manifest_cache) == {"session-a"}
    finally:
        raw_conn.close()


def test_consume_cycle_threads_one_token_through_preload_receipt_and_ingest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    _capture_session(journal_root, "clean-session", records=3, max_segment_records=1)
    consumer = _consumer(tmp_path, journal_root)
    seen: dict[str, list[object]] = {}

    def spy(name: str) -> None:
        original = getattr(consumer, name)

        def wrapper(*args: Any, **kwargs: Any) -> Any:
            seen.setdefault(name, []).append(kwargs["cycle_token"])
            return original(*args, **kwargs)

        monkeypatch.setattr(consumer, name, wrapper)

    names = ("_preload_session_segment_receipts", "_committed_segment_receipt", "_ingest_session")
    for name in names:
        spy(name)
    outcomes = consumer.run_once()
    assert any(item.get("status") == "INGESTED" for item in outcomes)
    assert set(seen) == set(names)
    tokens = [token for values in seen.values() for token in values]
    assert tokens[0] is not None
    assert all(token is tokens[0] for token in tokens)


@pytest.mark.parametrize("failure", ["parquet_hash", "archive_hash", "partial_prune", "ambiguous_manifest"])
def test_cached_receipt_table_never_uses_unified_view_when_verification_fails(tmp_path: Path, failure: str) -> None:
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    archive_path = _write_pruned_archive(consumer, "session-pruned")
    partition = consumer.medallion_db.parent / "bronze_parquet" / "event_variants" / "session_id=session-pruned"
    if failure == "parquet_hash":
        parquet = partition / "part-0000.parquet"
        parquet.write_bytes(b"X" * parquet.stat().st_size)
    elif failure == "archive_hash":
        raw = archive_path.read_bytes()
        archive_path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    elif failure == "ambiguous_manifest":
        duplicate = partition.parent / "duplicate"
        duplicate.mkdir()
        (duplicate / "_offload_manifest.json").write_bytes((partition / "_offload_manifest.json").read_bytes())
    conn = _make_pruned_archive_conn_for_consumer(
        consumer,
        session_id="session-pruned",
        bronze_rows=1 if failure == "partial_prune" else 0,
    )
    conn.execute("CREATE OR REPLACE VIEW bronze.event_variants_unified AS SELECT * FROM bronze.event_variants")
    cycle_token = object()
    try:
        for _ in range(2):
            table = consumer._session_receipt_variants_table(conn, session_id="session-pruned", cycle_token=cycle_token)
            assert table == qualified_bronze_name(conn, "event_variants")
    finally:
        conn.close()


def test_consumer_skips_fully_pruned_archived_large_session_before_seal_scan(tmp_path: Path) -> None:
    session_id = "8f4a8cde2c0e417b93d80352045c7452"
    journal_root = tmp_path / "medallion" / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    _write_pruned_archive(consumer, session_id)
    conn = _make_pruned_archive_conn_for_consumer(consumer, session_id=session_id)
    try:
        outcomes = consumer._consume_ready_sessions(
            conn,
            cast(Any, None),
            cast(Any, None),
            cast(Any, None),
        )
    finally:
        conn.close()
    assert outcomes == [
        {
            "status": "PRUNED_AND_ARCHIVED",
            "session_id": session_id,
            "reason": "PRUNED_AND_ARCHIVED",
            "decision_eligibility_asserted": False,
        }
    ]


def test_consumer_ingests_clean_audited_sessions_once_and_skips_others(tmp_path):
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    clean_session = _capture_session(journal_root, "clean-session")
    _capture_session(journal_root, "failed-session", clean=False, audit_success=False)
    _capture_session(journal_root, "unaudited-session", audit_success=False)

    active_dir = journal_root / "active-session"
    RawFrameJournal(active_dir, "active-session")

    consumer = _consumer(tmp_path, journal_root)
    first = consumer.run_once()
    assert [item["status"] for item in first].count("INGESTED") == 1
    assert any(item.get("reason") == "CAPTURE_AUDIT_NOT_SUCCEEDED" for item in first)
    assert any(item.get("reason") == "SESSION_NOT_CLOSED" for item in first)

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        assert conn.execute('SELECT version, definition FROM "analytics_warmup"."schema_versions"').fetchall() == [
            (1, "analytics-warmup-store@1")
        ]
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'silver' AND table_name = 's2_surface_variants'"
        ).fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'gold' AND table_name = 'research_black76_surface_artifacts'"
        ).fetchone() == (1,)
        assert conn.execute(f"SELECT count(*) FROM {variants}").fetchone() == (2,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'medallion.ingest_kite_session@1'"
        ).fetchone() == (1,)
        receipt = conn.execute(
            "SELECT manifest_sha256 FROM medallion_audit.capture_session_receipts "
            "WHERE capture_session_id = 'clean-session'"
        ).fetchone()
        assert receipt is not None
    finally:
        conn.close()

    manifest_root = tmp_path / "medallion" / "manifests" / "capture_ingestion"
    plan_bytes = (manifest_root / f"{receipt[0]}.json").read_bytes()
    plan = json.loads(plan_bytes)
    assert plan["acknowledgements"]
    for acknowledgement in plan["acknowledgements"]:
        preserved_ack = (manifest_root / f"{acknowledgement['manifest_sha256']}.json").read_bytes()
        source_ack = (clean_session / acknowledgement["file"]).read_bytes()
        assert preserved_ack == source_ack
        assert json.loads(preserved_ack)["data_durable_at"] == acknowledgement["data_durable_at"]

    second = consumer.run_once()
    assert not any(item["status"] == "INGESTED" for item in second)
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'medallion.ingest_kite_session@1'"
        ).fetchone() == (1,)
    finally:
        conn.close()
    assert (active_dir / "session_start.json").is_file()
    assert not (active_dir / "session_final.json").exists()


def test_consumer_recovers_after_partial_segment_commit(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    _capture_session(
        journal_root,
        "recoverable-session",
        records=2,
        max_segment_records=1,
    )
    consumer = _consumer(tmp_path, journal_root)
    original_append = BronzeEventStore.append_batch

    def fail_second_segment(self, events, **kwargs):
        if "segment-000002.jsonl" in kwargs["batch_key"]:
            raise OSError("injected second-segment interruption")
        return original_append(self, events, **kwargs)

    monkeypatch.setattr(BronzeEventStore, "append_batch", fail_second_segment)
    interrupted = consumer.run_once()
    failure = next(item for item in interrupted if item.get("session_id") == "recoverable-session")
    assert failure["status"] == "INGESTION_FAILED"
    assert failure["error_type"] == "OSError"

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        assert conn.execute(f"SELECT count(*) FROM {variants}").fetchone() == (1,)
    finally:
        conn.close()

    monkeypatch.setattr(BronzeEventStore, "append_batch", original_append)
    original_prepare = consumer._prepare_segment_events
    prepared_segments: list[str] = []

    def track_uncommitted_segments(segment, **kwargs):
        prepared_segments.append(segment.path.name)
        if segment.path.name == "segment-000001.jsonl":
            raise AssertionError("A validated committed segment must not be prepared again")
        return original_prepare(segment, **kwargs)

    monkeypatch.setattr(consumer, "_prepare_segment_events", track_uncommitted_segments)
    original_json_loads = capture_module.loads

    def reject_redecode_of_committed_segment(value, *args, **kwargs):
        if isinstance(value, bytes) and b'"source_record_id":"frame-000000000001"' in value:
            raise AssertionError("A receipted segment must not be decoded again")
        return original_json_loads(value, *args, **kwargs)

    monkeypatch.setattr(capture_module, "loads", reject_redecode_of_committed_segment)
    outcomes = consumer.run_once()
    assert prepared_segments == ["segment-000002.jsonl"]
    recovered = next(item for item in outcomes if item["status"] == "INGESTED")
    receipts = cast(list[dict[str, object]], recovered["receipts"])
    first_receipt = cast(dict[str, object], receipts[0]["receipt"])
    second_receipt = cast(dict[str, object], receipts[1]["receipt"])
    assert first_receipt["already_committed"] is True
    assert second_receipt["inserted_variants"] == 1

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        assert conn.execute(f"SELECT count(*) FROM {variants}").fetchone() == (2,)
        assert conn.execute(f"SELECT count(*) FROM {qualified_bronze_name(conn, 'ingest_batches')}").fetchone() == (2,)
    finally:
        conn.close()


def test_committed_segment_receipt_with_conflicts_fails_closed(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    session_dir = _capture_session(journal_root, "conflicted-receipt-session", records=1)
    consumer = _consumer(tmp_path, journal_root)
    first = consumer.run_once()
    assert any(item.get("session_id") == "conflicted-receipt-session" for item in first)

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    conn = duckdb.connect(str(db_path))
    try:
        batches = qualified_bronze_name(conn, "ingest_batches")
        conn.execute(
            f"UPDATE {batches} SET conflict_variants = 1 "
            "WHERE batch_key LIKE 'kite:conflicted-receipt-session:segment-000001.jsonl:%'"
        )
        segments = verify_sealed_session(session_dir)
        with pytest.raises(CaptureFailure, match="CAPTURE_SEGMENT_RECEIPT_INVALID"):
            consumer._committed_segment_receipt(
                conn,
                session_id="conflicted-receipt-session",
                segment=segments[0],
            )
    finally:
        conn.close()


def _competing_owner_attempt(
    journal_root: Path,
    medallion_root: Path,
    result_connection: Any,
) -> None:
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests",
        actor="second-owner",
        code_revision="test-revision",
    )
    try:
        consumer.run_once()
    except MedallionOwnerAlreadyRunning:
        result_connection.send("LOCKED")
    else:
        result_connection.send("ACQUIRED")
    finally:
        result_connection.close()


def test_consumer_requires_exclusive_process_owner_lock(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    first = _consumer(tmp_path, journal_root)
    second = _consumer(tmp_path, journal_root)
    context = get_context("spawn")
    result_connection, child_connection = context.Pipe(duplex=False)
    process = context.Process(
        target=_competing_owner_attempt,
        args=(journal_root, tmp_path / "medallion", child_connection),
    )
    try:
        with first._owner_lock():
            process.start()
            child_connection.close()
            # Read while the child is running. Joining before draining a
            # multiprocessing.Queue can leave its feeder thread as a child
            # shutdown dependency, making this lock test timing-sensitive.
            assert result_connection.poll(30), "Competing owner did not report its lock result"
            assert result_connection.recv() == "LOCKED"
            process.join(timeout=10)
            assert not process.is_alive()
            assert process.exitcode == 0
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
        result_connection.close()
        child_connection.close()
    assert second.run_once() == []


def test_consumer_rejects_empty_clean_session_without_creating_ingest_job(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    session_dir = journal_root / "empty-session"
    journal = RawFrameJournal(session_dir, "empty-session")
    conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    try:
        ledger = AuditLedger(conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_decoded_ticks@1",
            actor_id="kite_stream",
            scope_ref="empty-session",
            code_revision="capture-test-revision",
            config_hash="b" * 64,
        )
        with ledger.execution(job):
            journal.close(clean=True, audit_job_id=job)
    finally:
        conn.close()

    outcomes = _consumer(tmp_path, journal_root).run_once()
    assert outcomes == [{"status": "EMPTY_SESSION", "session": "empty-session"}]
    db_path = tmp_path / "medallion" / "medallion.duckdb"
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'medallion.ingest_kite_session@1'"
        ).fetchone() == (0,)
    finally:
        conn.close()


def test_consumer_ingests_native_option_chain_observation_end_to_end(tmp_path):
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    session_id = "native-option-chain-session"
    session_dir = journal_root / session_id
    journal = RawFrameJournal(session_dir, session_id)
    audit_conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    source_label = f"kite_live_option_chain:{session_id}:{received_at.isoformat()}:2026-12-03"
    payload = make_snapshot(
        source_label,
        {
            "ts": received_at.isoformat(),
            "underlying": "NIFTY",
            "spot": 25000.0,
            "expiry": "2026-12-03",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 100.0,
                    "bid": 99.0,
                    "ask": 101.0,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": received_at.isoformat(),
                    "trade_ts": received_at.isoformat(),
                    "received_at": received_at.isoformat(),
                }
            ],
        },
    )
    audit_job_id = ""
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        audit_job_id = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref=session_id,
            code_revision="capture-test-revision",
            config_hash="c" * 64,
        )
        ledger.transition(audit_job_id, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=audit_job_id)
        assert worker.submit_observation(
            payload,
            payload_format=NATIVE_CODEC_VERSION,
            received_at=received_at,
            instrument_ref="NIFTY:2026-12-03",
        )
        assert worker.close(clean=True)
        ledger.transition(audit_job_id, JobState.SUCCEEDED)
    finally:
        audit_conn.close()

    consumer = _consumer(tmp_path, journal_root)
    outcomes = consumer.run_once()
    ingested = [item for item in outcomes if item.get("status") == "INGESTED"]
    assert len(ingested) == 1
    assert ingested[0]["session_id"] == session_id
    assert ingested[0]["record_count"] == 1

    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        row = conn.execute(
            f"SELECT source, capture_session_id, source_record_id, received_at, "
            f"payload, payload_hash, payload_format, envelope_json FROM {variants}"
        ).fetchone()
        assert row is not None
        assert row[:4] == (
            "kite_websocket",
            session_id,
            "frame-000000000001",
            received_at,
        )
        assert bytes(row[4]) == payload
        assert row[5] == hashlib.sha256(payload).hexdigest()
        assert row[6] == NATIVE_CODEC_VERSION
        envelope = json.loads(row[7])
        assert envelope["instrument_ref"] == "NIFTY:2026-12-03"
        assert envelope["origin_kind"] == "live_provider"
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.capture_session_receipts WHERE capture_session_id = ?",
            [session_id],
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM silver.native_option_chain_session_receipts "
            "WHERE capture_session_id = ? AND publication_asserted = FALSE "
            "AND decision_eligibility_asserted = FALSE",
            [session_id],
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'medallion.ingest_kite_session@1'"
        ).fetchone() == (1,)
        event_identity = conn.execute("SELECT capture_event_id, envelope_hash FROM bronze.event_variants").fetchone()
        assert event_identity is not None
        capture_event_id, envelope_hash = event_identity
        session_receipt = conn.execute(
            "SELECT * FROM medallion_audit.capture_session_receipts WHERE capture_session_id = ?",
            [session_id],
        ).fetchone()
        assert session_receipt is not None
        batch_identity = conn.execute("SELECT batch_key FROM bronze.ingest_batches").fetchone()
        assert batch_identity is not None
        batch_key = batch_identity[0]
        snapshot_id = hashlib.sha256(payload).hexdigest()
        recording_fingerprint, retained_payload = read_medallion_native_recording_bytes(
            conn,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
        )
        replayed_records = read_medallion_native_snapshot(
            conn,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
            expected_recording_fingerprint=recording_fingerprint,
        )
        assert retained_payload == payload
        assert len(replayed_records) == 1
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'silver' AND table_name = 's2_surface_variants'"
        ).fetchone() == (0,)
    finally:
        conn.close()

    # The owner-only verifier reuses the same exact lineage checks without
    # opening a read-only side connection or managing the owner's transaction.
    owner_conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"))
    try:
        owner_records = read_medallion_native_snapshot_owner(
            owner_conn,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
            expected_recording_fingerprint=recording_fingerprint,
        )
        assert owner_records == replayed_records

        # Re-reading the same segment through the validation cache must use
        # the cached artifact lineage instead of relying on cache-miss locals.
        validation_cache: dict[str, Any] = {"sessions": {}, "segments": {}}
        for _ in range(2):
            cached_fingerprint, cached_payload = read_medallion_native_recording_owner(
                owner_conn,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
                validation_cache=validation_cache,
            )
            assert cached_fingerprint == recording_fingerprint
            assert cached_payload == payload
        assert validation_cache["stats"] == {
            "session_cache_hits": 1,
            "session_cache_misses": 1,
            "segment_cache_hits": 1,
            "segment_cache_misses": 1,
        }
        assert list(validation_cache["segments"]) == [(session_id, batch_key)]
        cohort = latest_snapshot_cohort_pins_owner(
            owner_conn,
            underlying="NIFTY",
            session_day=date(2026, 11, 30),
        )
        assert cohort is not None
        assert cohort["as_of"] == received_at.isoformat()
        assert cohort["pins"] == [
            {
                "source_label": source_label,
                "snapshot_id": snapshot_id,
                "capture_event_id": capture_event_id,
                "envelope_hash": envelope_hash,
                "expected_recording_fingerprint": recording_fingerprint,
            }
        ]
        research_source, research_source_sha = consumer._build_native_research_source_artifact(
            owner_conn,
            cohort=cohort,
            valuation_as_of=received_at + timedelta(seconds=15),
        )
        assert research_source["decision_eligibility_asserted"] is False
        assert research_source["source_pins"]["snapshots"][0]["silver_revision_id"]
        assert research_source["source_pins"]["snapshots"][0]["silver_job_id"]
        assert research_source["included_quote_count"] == 1
        assert research_source_sha == consumer_module.research_gold_black76._sha(
            consumer_module.research_gold_black76._canonical(research_source)
        )
    finally:
        owner_conn.close()

    restarted_consumer = _consumer(tmp_path, journal_root)
    assert restarted_consumer.run_once() == []
    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        assert conn.execute(f"SELECT count(*) FROM {variants}").fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.capture_session_receipts WHERE capture_session_id = ?",
            [session_id],
        ).fetchone() == (1,)
    finally:
        conn.close()

    # A changed payload cannot be replayed under the previously accepted pins.
    db_path = tmp_path / "medallion" / "medallion.duckdb"
    writer = duckdb.connect(str(db_path))
    try:
        writer.execute(
            "UPDATE bronze.event_variants SET payload = ? WHERE capture_event_id = ?",
            [b"tampered", capture_event_id],
        )
    finally:
        writer.close()
    reader = duckdb.connect(str(db_path), read_only=True)
    try:
        with pytest.raises(NativeBronzeRejected, match="PAYLOAD_HASH_MISMATCH"):
            read_medallion_native_recording_bytes(
                reader,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
            )
    finally:
        reader.close()

    # Session and segment receipts are independent mandatory replay pins.
    writer = duckdb.connect(str(db_path))
    try:
        writer.execute(
            "UPDATE bronze.event_variants SET payload = ? WHERE capture_event_id = ?",
            [payload, capture_event_id],
        )
        writer.execute(
            "DELETE FROM medallion_audit.capture_session_receipts WHERE capture_session_id = ?",
            [session_id],
        )
    finally:
        writer.close()
    reader = duckdb.connect(str(db_path), read_only=True)
    try:
        with pytest.raises(NativeBronzeRejected, match="SESSION_RECEIPT_MISSING"):
            read_medallion_native_recording_bytes(
                reader,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
            )
    finally:
        reader.close()

    writer = duckdb.connect(str(db_path))
    try:
        writer.execute(
            "INSERT INTO medallion_audit.capture_session_receipts VALUES (?, ?, ?, ?, ?, ?)",
            list(session_receipt),
        )
        writer.execute("DELETE FROM bronze.ingest_batches WHERE batch_key = ?", [batch_key])
    finally:
        writer.close()
    reader = duckdb.connect(str(db_path), read_only=True)
    try:
        with pytest.raises(NativeBronzeRejected, match="BATCH_RECEIPT_MISSING"):
            read_medallion_native_recording_bytes(
                reader,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
            )
    finally:
        reader.close()


def test_consumer_accepts_only_valid_native_option_chain_payload_envelopes():
    received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    source_label = "kite_live_option_chain:native-session:2026-11-30T10:00:00+00:00:2026-12-03"
    payload = make_snapshot(
        source_label,
        {
            "ts": received_at.isoformat(),
            "underlying": "NIFTY",
            "spot": 25000.0,
            "expiry": "2026-12-03",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 100.0,
                    "bid": 99.0,
                    "ask": 101.0,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": received_at.isoformat(),
                    "trade_ts": received_at.isoformat(),
                    "received_at": received_at.isoformat(),
                }
            ],
        },
    )
    event = BronzeEvent(
        "kite_websocket",
        "native-session",
        "frame-000000000001",
        received_at,
        payload,
        NATIVE_CODEC_VERSION,
        "live_provider",
        instrument_ref="NIFTY:2026-12-03",
    )
    MedallionCaptureConsumer._validate_segment_events(
        (event,),
        session_id="native-session",
        first_sequence=1,
    )

    invalid = BronzeEvent(
        "kite_websocket",
        "native-session",
        "frame-000000000001",
        received_at,
        payload,
        NATIVE_CODEC_VERSION,
        "live_provider",
        instrument_ref="BANKNIFTY:2026-12-03",
    )
    with pytest.raises(CaptureFailure, match="Native option-chain source envelope mismatch"):
        MedallionCaptureConsumer._validate_segment_events(
            (invalid,),
            session_id="native-session",
            first_sequence=1,
        )


def test_consumer_ingests_source_specific_historical_candle_session(tmp_path):
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    _capture_historical_candle_session(journal_root, "historical-candles")

    outcomes = _consumer(tmp_path, journal_root).run_once()
    ingested = [item for item in outcomes if item.get("status") == "INGESTED"]
    assert len(ingested) == 1
    silver_result = ingested[0]["silver"]
    assert isinstance(silver_result, dict)
    assert silver_result["candles"] == 1

    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        row = conn.execute(f"SELECT source, payload_format, envelope_json FROM {variants}").fetchone()
        assert row is not None
        assert row[:2] == ("kite_rest_historical", "kite_historical_candle_json@1")
        assert json.loads(row[2])["instrument_ref"] == "NSE:NIFTY:256265:1m"
        assert json.loads(row[2])["origin_kind"] == "historical_import"
        candle = conn.execute(
            'SELECT symbol, instrument_token, "interval", candle_ts, open, high, low, close, volume, '
            "publication_asserted, decision_eligibility_asserted "
            'FROM "silver"."market_candles_1m"'
        ).fetchone()
        assert candle == (
            "NIFTY",
            256265,
            "1m",
            datetime(2026, 11, 30, 4, 30, tzinfo=UTC),
            100.0,
            102.0,
            99.0,
            101.0,
            1250,
            False,
            False,
        )
    finally:
        conn.close()


def test_identical_provider_candle_replay_across_sessions_is_idempotent(tmp_path):
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    _capture_historical_candle_session(journal_root, "historical-candles-a")
    _capture_historical_candle_session(journal_root, "historical-candles-b")

    outcomes = _consumer(tmp_path, journal_root).run_once()
    ingested = [item for item in outcomes if item.get("status") == "INGESTED"]
    assert len(ingested) == 2

    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        assert conn.execute('SELECT count(*) FROM "silver"."market_candles_1m"').fetchone() == (1,)
        assert conn.execute(
            "SELECT count(DISTINCT source_observation_id), count(DISTINCT revision_id) "
            'FROM "silver"."market_candles_1m"'
        ).fetchone() == (1, 1)
    finally:
        conn.close()


def test_native_session_freeze_replay_outcome_is_json_serializable(monkeypatch: pytest.MonkeyPatch) -> None:
    consumer = object.__new__(MedallionCaptureConsumer)
    metadata = {
        "rate_artifact_sha256": "a" * 64,
        "rate_methodology_id": "rbi-91d-tbill-flat-proxy@1",
        "session_frozen_at": "2026-11-30T09:20:00+00:00",
    }
    monkeypatch.setattr(
        consumer,
        "_replay_rbi_session_rate_freeze_on_owner_connection",
        lambda *_args, **_kwargs: {
            "metadata": metadata,
            "rate": (b"binary-rate-artifact", "a" * 64),
            "session_freeze_id": "b" * 64,
            "record_sha256": "c" * 64,
            "decision_eligibility_asserted": False,
        },
        raising=False,
    )
    outcome = consumer._run_native_surface_reference_cycle(
        object(),
        object(),
        underlying="NIFTY",
        session_day=date(2026, 11, 30),
        rbi_outcome={},
    )
    assert outcome["status"] == "SESSION_RATE_REPLAYED"
    assert outcome["session_freeze"]["rate_artifact_sha256"] == "a" * 64
    assert outcome["decision_eligibility_asserted"] is False
    json.dumps(outcome, sort_keys=True)


def test_owner_records_latest_native_surface_with_fresh_forward_and_frozen_rate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal_root = tmp_path / "journals"
    consumer = _consumer(tmp_path, journal_root)
    consumer.kite_forward_provider = cast(Any, object())

    class _Session:
        @staticmethod
        def contains(_value: datetime) -> bool:
            return True

    class _Calendar:
        @staticmethod
        def session_for_date(_day: date, *, include_special: bool) -> _Session:
            assert include_special is True
            return _Session()

    consumer.trading_calendar = cast(Any, _Calendar())
    snapshot_at = "2026-11-30T10:00:00+00:00"
    cohort = {
        "as_of": snapshot_at,
        "is_market_open": True,
        "pins": [
            {
                "source_label": "kite_live_option_chain:session:2026-11-30T10:00:00+00:00:2026-12-03",
                "snapshot_id": "1" * 64,
                "capture_event_id": "2" * 64,
                "envelope_hash": "3" * 64,
                "expected_recording_fingerprint": "4" * 64,
            }
        ],
    }
    monkeypatch.setattr(
        consumer_module.medallion_native_option_chain_bronze,
        "latest_snapshot_cohort_pins_owner",
        lambda *_args, **_kwargs: cohort,
    )
    frozen_rate = (b"frozen-rate", "5" * 64)
    monkeypatch.setattr(
        consumer,
        "_replay_rbi_session_rate_freeze_on_owner_connection",
        lambda *_args, **_kwargs: {
            "metadata": {
                "session_frozen_at": "2026-11-30T09:30:00+00:00",
                "rate_artifact_sha256": "5" * 64,
                "rate_methodology_id": "rbi-91d-tbill-flat-proxy@1",
                "quality_status": "PROVISIONAL_RBI_91D_FLAT_PROXY",
                "source_record_id": "rbi-91d-record",
                "source_release_id": "rbi-release-1",
            },
            "session_freeze_id": "b" * 64,
            "record_sha256": "c" * 64,
            "rate": frozen_rate,
        },
    )
    monkeypatch.setattr(
        consumer_module,
        "build_nse_expiry_calendar_provider",
        lambda _day: object(),
    )
    owner_calls: list[dict[str, Any]] = []
    artifacts = {
        "calendar": (b"calendar", "6" * 64),
        "forward": (b"fresh-forward", "7" * 64),
        "rate": frozen_rate,
    }

    def resolve_references(*_args: Any, **kwargs: Any) -> dict[str, Any]:
        owner_calls.append(kwargs)
        return {
            "as_of": "2026-11-30T10:00:30+00:00",
            "artifacts": artifacts,
        }

    monkeypatch.setattr(
        consumer_module.native_surface_reference_owner,
        "acquire_resolve_and_freeze_native_surface_references",
        resolve_references,
    )
    expected = b'{"bundle":{"result":{"iv30":{"iv":0.2},"iv90":{"iv":0.22},"rr25":0.01, \
        "decision_eligibility_asserted":false}}}'
    assemble_calls: list[dict[str, Any]] = []

    def assemble(_conn: Any, **kwargs: Any) -> bytes:
        assemble_calls.append(kwargs)
        return expected

    monkeypatch.setattr(native_surface_recording, "assemble", assemble)
    monkeypatch.setattr(native_surface_recording.bundle, "sha256", lambda _raw: "8" * 64)
    persist_calls: list[dict[str, Any]] = []

    def persist(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        persist_calls.append(kwargs)
        return {"exact_retry": False, "conflicted": False}

    monkeypatch.setattr(native_surface_recording, "persist_medallion", persist)
    monkeypatch.setattr(
        consumer,
        "_publish_native_research_gold_black76_on_connection",
        lambda *_args, **_kwargs: {
            "status": "PUBLISHED",
            "artifact_id": "d" * 64,
            "artifact_sha256": "e" * 64,
            "decision_eligibility_asserted": False,
        },
    )

    class _ScheduleConnection:
        def execute(self, *_args: Any, **_kwargs: Any) -> _ScheduleConnection:
            return self

        def fetchone(self) -> None:
            return None

    result = consumer._run_native_surface_recording_cycle(
        cast(Any, _ScheduleConnection()),
        cast(Any, object()),
        underlying="NIFTY",
        session_day=date(2026, 11, 30),
        rbi_outcome={
            "assessment_pin": {
                "revision_id": "9" * 64,
                "context_sha256": "a" * 64,
            }
        },
    )

    assert result["status"] == "SURFACE_RECORDED"
    assert result["snapshot_as_of"] == snapshot_at
    assert result["surface_as_of"] == "2026-11-30T10:00:30+00:00"
    assert result["iv30"] == {"iv": 0.2}
    assert result["decision_eligibility_asserted"] is False
    assert owner_calls[0]["cycle_id"] == "20261130T100000000000Z"
    assert owner_calls[0]["session_freeze_at"] == datetime(2026, 11, 30, 9, 30, tzinfo=UTC)
    assert owner_calls[0]["include_artifacts"] is True
    assert assemble_calls[0]["artifacts"]["rate"] == frozen_rate
    assert assemble_calls[0]["session_freeze"] == {
        "session_freeze_id": "b" * 64,
        "record_sha256": "c" * 64,
        "underlying": "NIFTY",
        "session_id": "2026-11-30",
        "rate_artifact_sha256": "5" * 64,
        "rate_methodology_id": "rbi-91d-tbill-flat-proxy@1",
        "quality_status": "PROVISIONAL_RBI_91D_FLAT_PROXY",
        "session_frozen_at": "2026-11-30T09:30:00+00:00",
        "rbi_source_record_id": "rbi-91d-record",
        "rbi_source_release_id": "rbi-release-1",
        "decision_eligibility_asserted": False,
    }
    assert persist_calls[0]["session_freeze"] == assemble_calls[0]["session_freeze"]
    assert persist_calls[0]["snapshots"] == cohort["pins"]

    unchanged = consumer._run_native_surface_recording_cycle(
        cast(Any, object()),
        cast(Any, object()),
        underlying="NIFTY",
        session_day=date(2026, 11, 30),
        rbi_outcome={"assessment_pin": {}},
        last_snapshot_at=snapshot_at,
    )
    assert unchanged["status"] == "NO_NEW_NATIVE_SNAPSHOT"
    assert len(owner_calls) == 1

    monkeypatch.setattr(
        native_surface_recording,
        "persist_medallion",
        lambda *_args, **_kwargs: {"exact_retry": False, "conflicted": True},
    )
    with pytest.raises(ValueError, match="NATIVE_SURFACE_RECORDING_CONFLICTED"):
        consumer._run_native_surface_recording_cycle(
            cast(Any, object()),
            cast(Any, object()),
            underlying="NIFTY",
            session_day=date(2026, 11, 30),
            rbi_outcome={
                "assessment_pin": {
                    "revision_id": "9" * 64,
                    "context_sha256": "a" * 64,
                }
            },
        )


def test_owner_manages_bounded_black76_gold_build_on_existing_connection(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    candidate = {"artifact_id": "a" * 64, "decision_eligibility_asserted": False}
    calls: dict[str, object] = {}

    def build(source_artifact, **kwargs):
        calls["source_artifact"] = source_artifact
        calls["build_kwargs"] = kwargs
        return candidate

    def publish(conn, document, **kwargs):
        calls["database_path"] = conn.execute(
            "SELECT path FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchone()[0]
        calls["candidate"] = document
        calls["publish_kwargs"] = kwargs
        return {
            "status": "PUBLISHED",
            "artifact_id": document["artifact_id"],
            "artifact_sha256": "b" * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module.research_gold_black76, "build_research_gold_black76_bundle", build)
    monkeypatch.setattr(consumer_module, "publish_research_gold_black76", publish)
    source = {"version": "research_option_chain_observations@1"}
    snapshot = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    receipt = consumer.build_and_publish_research_black76(
        source_artifact=source,
        expected_source_sha256="c" * 64,
        snapshot_ts=snapshot,
        calendar_artifact=b'{"kind":"calendar","data":{}}',
        calendar_sha256="d" * 64,
        forward_artifact=b'{"kind":"forward","data":[]}',
        forward_sha256="e" * 64,
        rate_artifact=b'{"kind":"rate","data":{}}',
        rate_sha256="f" * 64,
        policy={"as_of": snapshot.isoformat()},
    )

    assert calls["source_artifact"] is source
    assert calls["candidate"] is candidate
    assert Path(str(calls["database_path"])).resolve() == consumer.medallion_db
    assert calls["publish_kwargs"] == {
        "source_artifact": source,
        "expected_source_sha256": "c" * 64,
        "actor_id": consumer.actor,
        "code_revision": consumer.code_revision,
    }
    assert receipt["status"] == "PUBLISHED"
    assert receipt["owner_managed"] is True
    assert receipt["decision_eligibility_asserted"] is False


def test_owner_retrieves_black76_gold_with_exact_as_of_read_only_reader(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    calls: dict[str, object] = {}

    def retrieve(conn, **kwargs):
        calls["database_path"] = conn.execute(
            "SELECT path FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchone()[0]
        calls["readonly"] = conn.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchone()[0]
        calls["kwargs"] = kwargs
        return {
            "status": "AVAILABLE",
            "artifact": {"artifact_id": kwargs["artifact_id"]},
            "artifact_sha256": kwargs["expected_sha256"],
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module, "retrieve_research_gold_black76", retrieve)
    as_of = datetime(2026, 11, 30, 10, 1, tzinfo=UTC)
    result = consumer.retrieve_research_black76_as_of(
        artifact_id="a" * 64,
        expected_sha256="b" * 64,
        as_of=as_of,
    )

    assert Path(str(calls["database_path"])).resolve() == consumer.medallion_db
    assert calls["readonly"] is True
    assert calls["kwargs"] == {
        "artifact_id": "a" * 64,
        "expected_sha256": "b" * 64,
        "as_of": as_of,
    }
    assert result["status"] == "AVAILABLE"
    assert result["owner_managed"] is True
    assert result["decision_eligibility_asserted"] is False


def test_owner_builds_research_source_from_exact_native_bronze_pins(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    consumer = _consumer(tmp_path, journal_root)
    snapshot_at = "2026-11-30T10:00:00+00:00"
    source_label = f"kite_live_option_chain:session:{snapshot_at}:2026-12-03"
    payload = make_snapshot(
        source_label,
        {
            "ts": snapshot_at,
            "underlying": "NIFTY",
            "spot": 25000.0,
            "expiry": "2026-12-03",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 100.0,
                    "bid": 99.0,
                    "ask": 101.0,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": snapshot_at,
                    "trade_ts": snapshot_at,
                    "received_at": snapshot_at,
                }
            ],
        },
    )
    snapshot_id = hashlib.sha256(payload).hexdigest()
    pin = {
        "source_label": source_label,
        "snapshot_id": snapshot_id,
        "capture_event_id": "2" * 64,
        "envelope_hash": "3" * 64,
        "expected_recording_fingerprint": "4" * 64,
    }
    monkeypatch.setattr(
        consumer_module.medallion_native_option_chain_bronze,
        "read_recording_owner",
        lambda *_args, **_kwargs: ("4" * 64, payload),
    )
    monkeypatch.setattr(
        consumer,
        "_verify_native_silver_projection",
        lambda *_args, **_kwargs: ("silver-revision", "silver-job"),
    )

    artifact, digest = consumer._build_native_research_source_artifact(
        cast(Any, object()),
        cohort={
            "underlying": "NIFTY",
            "as_of": snapshot_at,
            "pins": [pin],
        },
        valuation_as_of=datetime(2026, 11, 30, 10, 0, 30, tzinfo=UTC),
    )

    assert artifact["version"] == "research_option_chain_observations@1"
    assert artifact["available_at"] == snapshot_at
    assert artifact["decision_eligibility_asserted"] is False
    assert artifact["source_pins"]["snapshots"][0]["recording_fingerprint"] == "4" * 64
    assert artifact["source_pins"]["snapshots"][0]["silver_revision_id"] == "silver-revision"
    assert artifact["source_pins"]["snapshots"][0]["silver_job_id"] == "silver-job"
    assert artifact["source_quote_count"] == 1
    assert artifact["included_quote_count"] == 1
    assert artifact["observations"][0]["ts"] == snapshot_at
    assert artifact["observations"][0]["instrument_token"] == 101
    assert json.loads(artifact["observations"][0]["payload_json"])["bid"] == 99.0
    assert digest == consumer_module.research_gold_black76._sha(
        consumer_module.research_gold_black76._canonical(artifact)
    )


def test_owner_bootstrap_skips_native_surface_when_capability_is_disabled(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    consumer.code_revision = "md01-operational-restore-test"

    conn, _store, _ledger = consumer._open_store()
    try:
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='silver' AND table_name='s2_surface_variants'"
        ).fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='medallion_audit' AND table_name='native_iv30_surface_schedule'"
        ).fetchone() == (1,)
    finally:
        conn.close()


def test_owner_black76_gold_schedule_is_durable_and_idempotent(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    conn, _store, _ledger = consumer._open_store()
    try:
        source_artifact = {
            "version": "research_option_chain_observations@1",
            "artifact_id": "a" * 64,
            "decision_eligibility_asserted": False,
        }
        monkeypatch.setattr(
            consumer,
            "_build_native_research_source_artifact",
            lambda *_args, **_kwargs: (source_artifact, "b" * 64),
        )
        build_calls: list[dict[str, Any]] = []

        def build(_source, **kwargs):
            build_calls.append(kwargs)
            return {
                "artifact_id": "c" * 64,
                "evidence_pins": {"snapshot_ts": kwargs["snapshot_ts"]},
                "decision_eligibility_asserted": False,
            }

        def publish(_conn, document, **_kwargs):
            return {
                "status": "PUBLISHED",
                "artifact_id": document["artifact_id"],
                "artifact_sha256": "d" * 64,
                "decision_eligibility_asserted": False,
            }

        monkeypatch.setattr(
            consumer_module.research_gold_black76,
            "build_research_gold_black76_bundle",
            build,
        )
        monkeypatch.setattr(consumer_module, "publish_research_gold_black76", publish)
        monkeypatch.setattr(
            consumer_module,
            "retrieve_research_gold_black76_owner",
            lambda *_args, **_kwargs: {
                "available_at": "2026-11-30T10:00:30+00:00",
                "decision_eligibility_asserted": False,
            },
        )
        cohort = {
            "as_of": "2026-11-30T10:00:00+00:00",
            "pins": [],
        }
        artifacts = {
            "calendar": (b"calendar", "e" * 64),
            "forward": (b"forward", "f" * 64),
            "rate": (b"rate", "1" * 64),
        }
        policy = {
            "as_of": "2026-11-30T10:00:30+00:00",
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": "black76-test-kernel",
            "delta": "forward",
        }

        first = consumer._publish_native_research_gold_black76_on_connection(
            conn,
            underlying="NIFTY",
            cohort=cohort,
            artifacts=artifacts,
            policy=policy,
        )
        second = consumer._publish_native_research_gold_black76_on_connection(
            conn,
            underlying="NIFTY",
            cohort=cohort,
            artifacts=artifacts,
            policy=policy,
        )

        assert first["status"] == "PUBLISHED"
        assert first["decision_eligibility_asserted"] is False
        assert second["status"] == "ALREADY_PUBLISHED"
        assert len(build_calls) == 1
        schedule = conn.execute(
            """
            SELECT source_artifact_id, source_artifact_sha256, artifact_id,
                   artifact_sha256, status
            FROM medallion_audit.research_gold_black76_schedule
            WHERE underlying='NIFTY'
            """
        ).fetchone()
        assert schedule == ("a" * 64, "b" * 64, "c" * 64, "d" * 64, "PUBLISHED")
    finally:
        conn.close()


def test_regime_owner_schedule_persists_blocked_source_and_respects_cadence(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    consumer.native_surface_underlyings = ("NIFTY",)
    consumer.trading_calendar = NSETradingCalendar()
    first_at = datetime(2026, 12, 2, 6, 0, tzinfo=UTC)
    conn, _store, _ledger = consumer._open_store()
    try:
        first = consumer._run_institutional_regime_gold_cycle(conn, now=first_at)
        second = consumer._run_institutional_regime_gold_cycle(conn, now=first_at + timedelta(seconds=30))
        assert first[0]["status"] == "BLOCKED"
        assert first[0]["reason"] == "native_surface_history_unavailable"
        assert second == []
        schedule = conn.execute(
            """
            SELECT underlying, last_status, last_error
            FROM medallion_audit.institutional_regime_gold_schedule
            """
        ).fetchall()
        assert schedule == [("NIFTY", "BLOCKED", "native_surface_history_unavailable")]
    finally:
        conn.close()
    restarted = _consumer(tmp_path, journal_root)
    restarted.native_surface_underlyings = ("NIFTY",)
    restarted.trading_calendar = NSETradingCalendar()
    conn, _store, _ledger = restarted._open_store()
    try:
        retry = restarted._run_institutional_regime_gold_cycle(conn, now=first_at + timedelta(seconds=60))
        assert retry == []
        assert conn.execute("SELECT count(*) FROM medallion_audit.institutional_regime_gold_schedule").fetchone() == (
            1,
        )
    finally:
        conn.close()


def test_owner_bootstraps_registry_schema_when_calendar_is_unavailable(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    try:
        consumer_module.initialize_instrument_processing_registry(conn)
        conn.execute(
            """
            INSERT INTO medallion_audit.instrument_processing_registry
                (symbol,instrument_token,source,origin_kind,last_seen_session_date,
                 last_seen_candle_ts,last_seen_recorded_at,active,first_seen_at,updated_at)
            VALUES ('NIFTY',256265,'kite_rest_historical','historical_import',
                    DATE '2026-12-04',TIMESTAMPTZ '2026-12-04 04:30:00+00',
                    TIMESTAMPTZ '2026-12-04 10:00:00+00',TRUE,
                    TIMESTAMPTZ '2026-12-04 10:00:00+00',
                    TIMESTAMPTZ '2026-12-04 10:00:00+00')
            """
        )
        outcome = consumer._refresh_instrument_processing_registry(
            conn,
            now=datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
        )
        assert outcome["status"] == "BLOCKED"
        assert outcome["reason"] == "GOVERNED_CALENDAR_UNAVAILABLE"
        assert outcome["active_count"] == 0
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.instrument_processing_registry WHERE active=TRUE"
        ).fetchone() == (0,)
        assert conn.execute(
            """
            SELECT version,definition
            FROM medallion_audit.instrument_processing_registry_schema_versions
            """
        ).fetchall() == [(1, "medallion-instrument-processing-registry@1")]
        assert conn.execute(
            """
            SELECT count(*) FROM information_schema.tables
            WHERE table_schema='medallion_audit'
              AND table_name='instrument_processing_registry'
            """
        ).fetchone() == (1,)
    finally:
        conn.close()


def test_run_once_continues_gold_context_and_outbox_after_family_failure(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    conn = duckdb.connect(":memory:")
    calls: list[str] = []

    monkeypatch.setattr(consumer, "_open_store", lambda: (conn, cast(Any, object()), cast(Any, object())))
    monkeypatch.setattr(consumer, "_consume_ready_sessions", lambda *_args: [])
    monkeypatch.setattr(consumer, "_refresh_instrument_processing_registry", lambda *_args: {"status": "READY"})
    monkeypatch.setattr(consumer, "_run_india_vix_history_import_cycle", lambda *_args: None)
    monkeypatch.setattr(consumer, "_run_warmup_cycle", lambda *_args: [])
    monkeypatch.setattr(
        consumer,
        "_run_spot_features_gold_cycle",
        lambda *_args: (_ for _ in ()).throw(RuntimeError("spot source unavailable")),
    )
    monkeypatch.setattr(
        consumer,
        "_run_multi_timeframe_gold_cycle",
        lambda *_args: record_call(calls, "mtf"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_har_rv_gold_cycle",
        lambda *_args: record_call(calls, "har_rv"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_institutional_regime_gold_cycle",
        lambda *_args: record_call(calls, "regime"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_vrp_gold_cycle",
        lambda *_args: record_call(calls, "vrp"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_decision_context_cycle",
        lambda *_args: record_call(calls, "context"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_gold_coverage_cycle",
        lambda *_args: record_call(calls, "coverage"),
    )
    monkeypatch.setattr(
        consumer,
        "_run_decision_context_outbox_cycle",
        lambda *_args: record_call(calls, "outbox"),
    )
    try:
        outcomes = consumer.run_once()
    finally:
        conn.close()

    spot_failure = next(item for item in outcomes if item.get("status") == "SPOT_FEATURES_FAILED")
    assert spot_failure["reason"] == "spot source unavailable"
    assert calls == ["mtf", "har_rv", "regime", "vrp", "context", "coverage", "outbox"]


def record_call(calls: list[str], name: str) -> list[object]:
    calls.append(name)
    return []


def test_real_capture_to_context_path_runs_with_warmup_disabled_and_publishes_no_incomplete_bundle(tmp_path):
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    calendar = NSETradingCalendar()
    now = datetime.now(UTC)
    local_day = now.astimezone(IST).date()
    sessions = calendar.sessions_between(local_day - timedelta(days=30), local_day)
    completed = [session for session in sessions if session.closes_at.astimezone(UTC) <= now]
    assert completed
    session = completed[-1]
    capture_provider_candles(
        journal_root=journal_root,
        session_id="source-to-context-real-capture",
        candles=[
            {
                "date": session.opens_at + timedelta(minutes=60),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 1250,
                "oi": 0,
                "symbol": "NIFTY",
                "interval": "1m",
                "instrument_token": 256265,
            }
        ],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="source-to-context-test",
    )
    consumer = _consumer(tmp_path, journal_root)
    consumer.trading_calendar = calendar
    consumer.decision_context_underlyings = ("NIFTY",)
    consumer.warmup_settings = MedallionWarmupSettings(
        enabled=False,
        evaluation_interval_seconds=60,
        max_instruments_per_cycle=1,
        policies=[
            MedallionWarmupPolicySettings(
                policy_id="mtf-nifty-source-context-test",
                policy_version="1.0.0",
                analytics_family="multi_timeframe_trend",
                timeframe="15m",
                minimum_observations=16,
                minimum_window_seconds=60,
                maximum_age_seconds=86400,
                maximum_gap_seconds=86400,
            ),
            MedallionWarmupPolicySettings(
                policy_id="har-nifty-source-context-test",
                policy_version="1.0.0",
                analytics_family="realized_volatility",
                timeframe="1d",
                minimum_observations=274,
                minimum_window_seconds=60,
                maximum_age_seconds=86400,
                maximum_gap_seconds=86400,
            ),
        ],
    )

    outcomes = consumer.run_once()
    assert any(item.get("status") == "INGESTED" for item in outcomes)
    context = [item for item in outcomes if item.get("family") == "decision_context"]
    assert len(context) == 1
    assert context[0]["status"] == "BLOCKED"
    assert context[0]["decision_eligibility_asserted"] is False
    assert set(context[0]["missing_member_families"]) == {
        "spot_features",
        "multi_timeframe",
        "har_rv",
        "vrp",
        "institutional_regime",
        "option_chain",
    }

    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        assert conn.execute("SELECT count(*) FROM gold.decision_context_bundles").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM medallion_audit.decision_context_outbox").fetchone() == (0,)
        row = conn.execute(
            "SELECT count(*) FROM silver.market_candles_1m WHERE symbol='NIFTY' AND instrument_token=256265"
        ).fetchone()
        if row is None:
            raise AssertionError("Expected at least one row in silver.market_candles_1m")
        assert row[0] == 1
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.capture_session_receipts "
            "WHERE capture_session_id='source-to-context-real-capture'"
        ).fetchone() == (1,)
    finally:
        conn.close()


def test_one_shot_owner_runs_rbi_native_reference_and_surface_recording_in_session(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    consumer.native_surface_underlyings = ("NIFTY",)

    class Session:
        def contains(self, _value):
            return True

    class Calendar:
        def session_for_date(self, _day, include_special=True):
            assert include_special is True
            return Session()

    consumer.trading_calendar = cast(Any, Calendar())
    silver = duckdb.connect(":memory:")
    monkeypatch.setattr(consumer, "_open_reference_silver", lambda _owner_connection=None: silver)
    calls: list[str] = []

    def rbi(_conn, _silver, *, now):
        calls.append("rbi")
        return {"status": "NORMALIZED", "assessment_pin": {"revision_id": "a" * 64, "context_sha256": "b" * 64}}

    def reference(_conn, _silver, *, underlying, session_day, rbi_outcome):
        assert underlying == "NIFTY"
        assert rbi_outcome["status"] == "NORMALIZED"
        calls.append("reference")
        return {"status": "SESSION_RATE_FROZEN", "decision_eligibility_asserted": False}

    def recording(_conn, _silver, *, underlying, session_day, rbi_outcome, quack_publisher):
        assert underlying == "NIFTY"
        assert rbi_outcome["assessment_pin"]["revision_id"] == "a" * 64
        assert quack_publisher is None
        calls.append("recording")
        return {"status": "SURFACE_RECORDED", "decision_eligibility_asserted": False}

    monkeypatch.setattr(consumer, "_run_rbi_reference_data_cycle", rbi)
    monkeypatch.setattr(consumer, "_run_native_surface_reference_cycle", reference)
    monkeypatch.setattr(consumer, "_run_native_surface_recording_cycle", recording)

    owner_conn = duckdb.connect(":memory:")
    try:
        outcomes = consumer._run_native_surface_inputs_once(
            owner_conn,
            now=datetime(2026, 12, 4, 5, 0, tzinfo=UTC),
        )
        assert calls == ["rbi", "reference", "recording"]
        assert [item["status"] for item in outcomes] == [
            "NORMALIZED",
            "SESSION_RATE_FROZEN",
            "SURFACE_RECORDED",
        ]
    finally:
        owner_conn.close()
        silver.close()


def test_one_shot_owner_never_records_surface_without_rbi_assessment_pin(tmp_path, monkeypatch):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = _consumer(tmp_path, journal_root)
    consumer.native_surface_underlyings = ("NIFTY",)

    class Session:
        def contains(self, _value):
            return True

    class Calendar:
        def session_for_date(self, _day, include_special=True):
            return Session()

    consumer.trading_calendar = cast(Any, Calendar())
    silver = duckdb.connect(":memory:")
    owner_conn = duckdb.connect(":memory:")
    monkeypatch.setattr(consumer, "_open_reference_silver", lambda _owner_connection: silver)
    monkeypatch.setattr(
        consumer,
        "_run_rbi_reference_data_cycle",
        lambda *_args, **_kwargs: {"status": "FAILED", "decision_eligibility_asserted": False},
    )
    monkeypatch.setattr(
        consumer,
        "_run_native_surface_reference_cycle",
        lambda *_args, **_kwargs: {
            "status": "SESSION_RATE_REPLAYED",
            "decision_eligibility_asserted": False,
        },
    )
    monkeypatch.setattr(
        consumer,
        "_run_native_surface_recording_cycle",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("surface recording must be gated")),
    )
    try:
        outcomes = consumer._run_native_surface_inputs_once(
            owner_conn,
            now=datetime(2026, 12, 4, 5, 0, tzinfo=UTC),
        )
        assert [item["status"] for item in outcomes] == ["FAILED", "SESSION_RATE_REPLAYED"]
    finally:
        owner_conn.close()
        silver.close()


def test_consumer_normalizes_kite_daily_candles_into_separate_silver_dataset(tmp_path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    _capture_historical_daily_candle_session(journal_root, "daily-candle-session")
    consumer = _consumer(tmp_path, journal_root)

    outcomes = consumer.run_once()
    result = next(item for item in outcomes if item.get("session_id") == "daily-candle-session")
    silver = cast(dict[str, object], result["silver"])
    assert silver["status"] == "NORMALIZED"
    assert silver["candles"] == 1
    assert silver["decision_eligibility_asserted"] is False

    conn = duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True)
    try:
        row = conn.execute(
            'SELECT symbol, instrument_token, "interval", open, high, low, close, volume, oi, '
            "source, origin_kind, publication_asserted, decision_eligibility_asserted "
            'FROM "silver"."market_candles_1d"'
        ).fetchone()
        assert row == (
            "NIFTY",
            256265,
            "day",
            100.0,
            102.0,
            99.0,
            101.0,
            1250,
            0,
            "kite_rest_historical",
            "historical_import",
            False,
            False,
        )
    finally:
        conn.close()


def test_owner_stage_timing_records_success_and_failure_without_swallowing_errors(tmp_path: Path) -> None:
    journal_root = tmp_path / "journals"
    journal_root.mkdir(parents=True)
    consumer = _consumer(tmp_path, journal_root)
    timings: dict[str, dict[str, object]] = {}

    result = consumer._run_timed_owner_stage("success_probe", lambda: "completed", timings)

    assert result == "completed"
    assert timings["success_probe"]["status"] == "COMPLETED"
    assert isinstance(timings["success_probe"]["elapsed_seconds"], float)
    assert timings["success_probe"]["elapsed_seconds"] >= 0

    def fail() -> None:
        raise RuntimeError("probe failure")

    with pytest.raises(RuntimeError, match="probe failure"):
        consumer._run_timed_owner_stage("failure_probe", fail, timings)

    assert timings["failure_probe"]["status"] == "ERROR"
    assert timings["failure_probe"]["error_type"] == "RuntimeError"
    assert isinstance(timings["failure_probe"]["elapsed_seconds"], float)


def test_native_option_chain_attempt_validator_accepts_cancelled_recovery_attempt(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "attempt-audit.duckdb"
    conn = duckdb.connect(str(db_path))
    try:
        ledger = AuditLedger(conn)
        ledger.initialize()
        attempt_id = ledger.plan_job(
            command_name="medallion.ingest_kite_session@1",
            actor_id="medallion_store_owner",
            scope_ref="sha256:" + "a" * 64,
            code_revision="recovery-test-revision",
            config_hash="b" * 64,
        )
        ledger.transition(attempt_id, JobState.RUNNING)
        ledger.transition(attempt_id, JobState.CANCELLED, "INTERRUPTED")

        row, running_at, terminal_at = _verify_session_attempt_job(conn, attempt_id)

        assert row[0] == attempt_id
        assert row[4] == "sha256:" + "a" * 64
        assert running_at <= terminal_at
    finally:
        conn.close()


def test_native_option_chain_attempt_manifest_membership_is_exact_and_fail_closed(tmp_path: Path) -> None:
    db_path = tmp_path / "medallion" / "medallion.duckdb"
    db_path.parent.mkdir(parents=True)
    conn = duckdb.connect(str(db_path))
    session_id = "manifest-membership-session"
    segment_name = "segment-000001.jsonl"
    segment_hash = "c" * 64
    descriptor = {"file": segment_name, "sha256": segment_hash, "records": 3}
    plan = {
        "command": "medallion.ingest_kite_session@1",
        "session_id": session_id,
        "acknowledgements": [],
        "segments": [descriptor],
        "target_db": str(db_path.resolve()),
        "actor": "medallion_store_owner",
        "code_revision": "manifest-test-revision",
    }
    raw = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
    plan_hash = hashlib.sha256(raw).hexdigest()
    manifest_root = db_path.parent / "manifests" / "capture_ingestion"
    manifest_root.mkdir(parents=True)
    manifest_path = manifest_root / f"{plan_hash}.json"
    manifest_path.write_bytes(raw)
    attempt_row = (
        "attempt-job",
        None,
        "medallion.ingest_kite_session@1",
        "medallion_store_owner",
        "sha256:" + plan_hash,
        "manifest-test-revision",
        "d" * 64,
        datetime(2026, 12, 15, 4, 0, tzinfo=UTC),
    )
    try:
        _verify_attempt_manifest_segment(
            conn,
            attempt_row=attempt_row,
            session_id=session_id,
            segment_name=segment_name,
            segment_hash=segment_hash,
            segment_records=3,
        )

        with pytest.raises(ValueError, match="NATIVE_BRONZE_SEGMENT_NOT_IN_ATTEMPT_MANIFEST"):
            _verify_attempt_manifest_segment(
                conn,
                attempt_row=attempt_row,
                session_id=session_id,
                segment_name=segment_name,
                segment_hash="e" * 64,
                segment_records=3,
            )

        manifest_path.write_bytes(raw + b" ")
        with pytest.raises(ValueError, match="NATIVE_BRONZE_ATTEMPT_MANIFEST_HASH_MISMATCH"):
            _verify_attempt_manifest_segment(
                conn,
                attempt_row=attempt_row,
                session_id=session_id,
                segment_name=segment_name,
                segment_hash=segment_hash,
                segment_records=3,
            )

        manifest_path.unlink()
        with pytest.raises(ValueError, match="NATIVE_BRONZE_ATTEMPT_MANIFEST_MISSING"):
            _verify_attempt_manifest_segment(
                conn,
                attempt_row=attempt_row,
                session_id=session_id,
                segment_name=segment_name,
                segment_hash=segment_hash,
                segment_records=3,
            )
    finally:
        conn.close()


def test_native_option_chain_replay_accepts_segments_from_successful_recovery_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    session_id = "native-option-chain-recovery-session"
    session_dir = journal_root / session_id
    journal = RawFrameJournal(session_dir, session_id, max_segment_records=1)
    audit_conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    payloads: list[bytes] = []
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        audit_job_id = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref=session_id,
            code_revision="capture-test-revision",
            config_hash="d" * 64,
        )
        ledger.transition(audit_job_id, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=audit_job_id)
        for index in range(2):
            observed_at = received_at + timedelta(minutes=index)
            source_label = f"kite_live_option_chain:{session_id}:{observed_at.isoformat()}:2026-12-03"
            payload = make_snapshot(
                source_label,
                {
                    "ts": observed_at.isoformat(),
                    "underlying": "NIFTY",
                    "spot": 25000.0 + index,
                    "expiry": "2026-12-03",
                    "is_market_open": True,
                    "quotes": [
                        {
                            "instrument": {
                                "tradingsymbol": f"NIFTY26DEC25000CE-{index}",
                                "instrument_token": 101 + index,
                                "underlying": "NIFTY",
                                "expiry": "2026-12-03",
                                "strike": 25000.0,
                                "option_type": "CE",
                                "lot_size": 75,
                            },
                            "ltp": 100.0 + index,
                            "bid": 99.0 + index,
                            "ask": 101.0 + index,
                            "volume": 100,
                            "oi": 1000,
                            "exchange_ts": observed_at.isoformat(),
                            "trade_ts": observed_at.isoformat(),
                            "received_at": observed_at.isoformat(),
                        }
                    ],
                },
            )
            payloads.append(payload)
            assert worker.submit_observation(
                payload,
                payload_format=NATIVE_CODEC_VERSION,
                received_at=observed_at,
                instrument_ref="NIFTY:2026-12-03",
            )
        assert worker.close(clean=True)
        ledger.transition(audit_job_id, JobState.SUCCEEDED)
    finally:
        audit_conn.close()

    consumer = _consumer(tmp_path, journal_root)
    original_append = BronzeEventStore.append_batch

    def interrupt_second_segment(self, events, **kwargs):
        if "segment-000002.jsonl" in kwargs["batch_key"]:
            raise OSError("injected native segment interruption")
        return original_append(self, events, **kwargs)

    monkeypatch.setattr(BronzeEventStore, "append_batch", interrupt_second_segment)
    interrupted = consumer.run_once()
    failed = next(item for item in interrupted if item.get("session_id") == session_id)
    assert failed["status"] == "INGESTION_FAILED"

    monkeypatch.setattr(BronzeEventStore, "append_batch", original_append)
    recovered = consumer.run_once()
    ingested = next(item for item in recovered if item.get("session_id") == session_id)
    assert ingested["status"] == "INGESTED"
    native_silver = ingested["native_option_chain_silver"]
    assert native_silver["status"] == "NORMALIZED"
    assert native_silver["source_observations"] == 2
    assert native_silver["decision_eligibility_asserted"] is False

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        receipt_row = conn.execute(
            "SELECT ingestion_job_id FROM medallion_audit.capture_session_receipts WHERE capture_session_id=?",
            [session_id],
        ).fetchone()
        assert receipt_row is not None
        receipt_parent = receipt_row[0]
        segment_jobs = conn.execute(
            """
            SELECT b.batch_key, b.job_id, j.parent_job_id
            FROM bronze.ingest_batches AS b
            JOIN medallion_audit.jobs AS j ON j.job_id=b.job_id
            WHERE starts_with(b.batch_key, ?)
            ORDER BY b.batch_key
            """,
            [f"kite:{session_id}:"],
        ).fetchall()
        assert len(segment_jobs) == 2
        assert len({row[2] for row in segment_jobs}) == 2
        assert segment_jobs[0][2] != receipt_parent
        assert segment_jobs[1][2] == receipt_parent
        assert conn.execute(
            "SELECT count(*) FROM silver.native_option_chain_session_receipts "
            "WHERE capture_session_id=? AND publication_asserted=FALSE "
            "AND decision_eligibility_asserted=FALSE",
            [session_id],
        ).fetchone() == (1,)
        event_rows = conn.execute(
            """
            SELECT capture_event_id, envelope_hash
            FROM bronze.event_variants
            WHERE capture_session_id=?
            ORDER BY ingest_sequence
            """,
            [session_id],
        ).fetchall()

    with duckdb.connect(str(db_path), read_only=True) as reader:
        for index, (event_id, envelope_hash) in enumerate(event_rows):
            observed_at = received_at + timedelta(minutes=index)
            source_label = f"kite_live_option_chain:{session_id}:{observed_at.isoformat()}:2026-12-03"
            fingerprint, retained = read_medallion_native_recording_bytes(
                reader,
                source_label=source_label,
                snapshot_id=hashlib.sha256(payloads[index]).hexdigest(),
                capture_event_id=event_id,
                envelope_hash=envelope_hash,
            )
            assert fingerprint
            assert retained == payloads[index]



def test_terminal_rejection_memo_is_invalidated_when_archive_rehydration_changes_source_files(tmp_path: Path) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    session_id = "rehydrated-session"
    session_dir = journal_root / session_id
    session_dir.mkdir()
    start_bytes = json.dumps({"capture_session_id": session_id}).encode("utf-8")
    final_bytes = json.dumps({"capture_session_id": session_id, "status": "FAILED"}).encode("utf-8")
    (session_dir / "session_start.json").write_bytes(start_bytes)
    (session_dir / "session_final.json").write_bytes(final_bytes)

    consumer = _consumer(tmp_path, journal_root)
    final_digest = sha256_hex(final_bytes)
    consumer._write_rejection_memo(
        session_dir,
        final_sha256=final_digest,
        error_type="CaptureFailure",
        reason="sealed source missing",
    )

    assert consumer._load_rejection_memo(session_dir, final_sha256=final_digest) is not None

    # Archive rehydration restores segment/seal bytes without changing the
    # immutable session_final.json. The old rejection memo must no longer
    # suppress the consumer's normal verification/retry path.
    (session_dir / "segment-000001.jsonl").write_bytes(b"restored-segment")
    (session_dir / "segment-000001.jsonl.seal.json").write_bytes(b"restored-seal")

    assert consumer._load_rejection_memo(session_dir, final_sha256=final_digest) is None

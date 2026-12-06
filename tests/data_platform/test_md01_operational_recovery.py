"""MD-01 operational recovery tests: abrupt process loss and filesystem restore.

These tests use isolated temporary directories and DuckDB files only. They prove
that acknowledged capture evidence survives a process crash, that an interrupted
session is never promoted to clean, and that a closed capture can be restored
from a filesystem copy and consumed by the single Medallion owner.
"""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.capture_health import inspect_capture
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker


def _crash_after_first_durable_record(session_dir: str, sender: Any) -> None:
    """Child process exits without close/finalization after one fsynced record."""
    path = Path(session_dir)
    journal = RawFrameJournal(path, "md01-crash-session")
    conn = duckdb.connect(str(path / "audit.duckdb"))
    ledger = AuditLedger(conn)
    ledger.initialize()
    job = ledger.plan_job(
        command_name="capture.kite_decoded_ticks@1",
        actor_id="kite_stream",
        scope_ref="md01-crash-session",
        code_revision="md01-operational-test",
        config_hash=hashlib.sha256(b"md01-crash-test").hexdigest(),
    )
    ledger.transition(job, JobState.RUNNING)
    worker = RawFrameJournalWorker(journal, audit_job_id=job, queue_capacity=4)
    accepted_at = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    if not worker.submit_tick(
        {"instrument_token": 256265, "last_price": 26000.0},
        received_at=accepted_at,
    ):
        sender.send(("failed", "SUBMISSION_REJECTED"))
        os._exit(31)

    deadline = time.monotonic() + 15.0
    while worker.durable_count != 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    if worker.durable_count != 1:
        sender.send(("failed", "DURABILITY_TIMEOUT"))
        os._exit(32)

    sender.send(("durable", worker.durable_count))
    # Deliberately bypass worker.close(), journal.close(), audit transition and
    # Python finalizers: this models abrupt process termination.
    os._exit(23)


def _write_clean_session(session_dir: Path, session_id: str) -> None:
    journal = RawFrameJournal(session_dir, session_id)
    conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    try:
        ledger = AuditLedger(conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_decoded_ticks@1",
            actor_id="kite_stream",
            scope_ref=session_id,
            code_revision="md01-operational-test",
            config_hash=hashlib.sha256(session_id.encode()).hexdigest(),
        )
        ledger.transition(job, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=job)
        assert worker.submit_tick(
            {"instrument_token": 256265, "last_price": 26001.0},
            received_at=datetime(2026, 12, 1, 10, 1, tzinfo=UTC),
        )
        assert worker.close(clean=True)
        ledger.transition(job, JobState.SUCCEEDED)
    finally:
        conn.close()


def _consumer(root: Path, journal_root: Path) -> MedallionCaptureConsumer:
    medallion_root = root / "medallion"
    return MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        # Native-surface audit requires a full 40-character revision pin.
        code_revision="a" * 40,
        poll_seconds=0.01,
    )


def test_abrupt_process_exit_preserves_acknowledged_prefix_and_restart_uses_new_session(
    tmp_path: Path,
) -> None:
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    crashed_dir = journal_root / "md01-crash-session"

    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(
        target=_crash_after_first_durable_record,
        args=(str(crashed_dir), sender),
    )
    process.start()
    sender.close()
    assert receiver.poll(20.0), "capture process did not report its durability boundary"
    message = receiver.recv()
    process.join(timeout=10.0)
    if process.is_alive():
        process.terminate()
        process.join(timeout=5.0)
        raise AssertionError("capture process did not terminate after injected crash")
    assert message == ("durable", 1)
    assert process.exitcode == 23
    receiver.close()

    crashed_health = inspect_capture(crashed_dir)
    assert crashed_health.status == "INCOMPLETE_REQUIRES_REVIEW"
    assert crashed_health.automatic_ingestion_allowed is False
    assert sum(segment.complete_records for segment in crashed_health.segments) == 1
    assert crashed_health.audit_state != "SUCCEEDED"
    acknowledgements = sorted(crashed_dir.glob("ack-*.json"))
    assert len(acknowledgements) == 1
    acknowledgement = json.loads(acknowledgements[0].read_text(encoding="utf-8"))
    assert acknowledgement["record_count"] == 1
    assert acknowledgement["first_record_id"] == "frame-000000000001"
    assert acknowledgement["last_record_id"] == "frame-000000000001"

    # A restart is a new capture session. It must not append to or reseal the
    # crashed session, and the owner must ingest only the clean audited session.
    restarted_dir = journal_root / "md01-restarted-session"
    _write_clean_session(restarted_dir, "md01-restarted-session")
    restarted_health = inspect_capture(restarted_dir)
    assert restarted_health.status == "CLOSED_VERIFIED"
    assert restarted_health.automatic_ingestion_allowed is True

    outcomes = _consumer(tmp_path, journal_root).run_once()
    # Sessions without a final marker are deliberately ignored by discovery.
    assert not any(item.get("session") == crashed_dir.name for item in outcomes)
    assert any(
        item.get("status") == "INGESTED"
        and item.get("session_id") == "md01-restarted-session"
        for item in outcomes
    )

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as reader:
        rows = reader.execute(
            "SELECT count(*) FROM bronze.event_variants"
        ).fetchone()
        assert rows == (1,)


def test_closed_capture_and_quiescent_medallion_backup_restore_are_replay_safe(
    tmp_path: Path,
) -> None:
    source_dir = tmp_path / "offline-source" / "md01-backup-session"
    source_dir.parent.mkdir()
    _write_clean_session(source_dir, "md01-backup-session")
    source_hashes = {
        item.name: hashlib.sha256(item.read_bytes()).hexdigest()
        for item in source_dir.iterdir()
        if item.is_file()
    }

    journal_root = tmp_path / "restored-journals"
    journal_root.mkdir()
    restored_dir = journal_root / "md01-backup-session"
    shutil.copytree(source_dir, restored_dir)
    restored_hashes = {
        item.name: hashlib.sha256(item.read_bytes()).hexdigest()
        for item in restored_dir.iterdir()
        if item.is_file()
    }
    assert restored_hashes == source_hashes
    assert inspect_capture(restored_dir).automatic_ingestion_allowed is True

    outcomes = _consumer(tmp_path, journal_root).run_once()
    assert any(item.get("status") == "INGESTED" for item in outcomes)

    # The owner is quiescent after run_once returns. Copy and restore the
    # closed database, then verify the restored file is readable and exact.
    db_path = tmp_path / "medallion" / "medallion.duckdb"
    backup_path = tmp_path / "backup" / "medallion.duckdb"
    backup_path.parent.mkdir()
    shutil.copy2(db_path, backup_path)
    expected = hashlib.sha256(db_path.read_bytes()).hexdigest()
    assert hashlib.sha256(backup_path.read_bytes()).hexdigest() == expected

    restore_path = tmp_path / "restored-medallion" / "medallion.duckdb"
    restore_path.parent.mkdir()
    shutil.copy2(backup_path, restore_path)
    assert hashlib.sha256(restore_path.read_bytes()).hexdigest() == expected

    manifest_root = tmp_path / "medallion" / "manifests" / "capture_ingestion"
    backup_manifest_root = tmp_path / "backup" / "manifests" / "capture_ingestion"
    shutil.copytree(manifest_root, backup_manifest_root)
    manifest_hashes = {
        item.relative_to(manifest_root).as_posix(): hashlib.sha256(item.read_bytes()).hexdigest()
        for item in manifest_root.rglob("*")
        if item.is_file()
    }
    backup_manifest_hashes = {
        item.relative_to(backup_manifest_root).as_posix(): hashlib.sha256(
            item.read_bytes()
        ).hexdigest()
        for item in backup_manifest_root.rglob("*")
        if item.is_file()
    }
    assert backup_manifest_hashes == manifest_hashes

    restored_manifest_root = tmp_path / "restored-medallion" / "manifests" / "capture_ingestion"
    shutil.copytree(backup_manifest_root, restored_manifest_root)
    restored_owner = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=restore_path,
        manifest_root=restored_manifest_root,
        actor="medallion_store_owner",
        code_revision="md01-operational-restore-test",
        poll_seconds=0.01,
    )
    restored_owner.run_once()
    with duckdb.connect(str(restore_path), read_only=True) as restored:
        assert restored.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (1,)

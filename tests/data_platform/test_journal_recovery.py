from __future__ import annotations

import json
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.journal_recovery import (
    JournalRecoveryError,
    apply_empty_directory_cleanup,
    assess_session,
    inspect_medallion_orphan_attempts,
    plan_empty_directory_cleanup,
    rehydrate_archived_segments,
    repair_failed_session,
    repair_medallion_orphan_attempt,
)
from nse_quant.data_platform.json_codec import canonical_hash_bytes, dumps_pretty, sha256_hex
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, verify_sealed_session


def _capture_fixture(
    tmp_path: Path,
    *,
    final_status: str = "FAILED",
    audit_state: JobState = JobState.FAILED,
    stale_audit: bool = False,
) -> tuple[Path, Path, str]:
    session_id = "journal-recovery-session"
    session_dir = tmp_path / "journals" / session_id
    journal = RawFrameJournal(session_dir, session_id)

    audit_db = session_dir / "audit.duckdb"
    with duckdb.connect(str(audit_db)) as conn:
        ledger = AuditLedger(conn)
        ledger.initialize()
        job_id = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref=f"capture-session:{session_id}",
            code_revision="test-revision",
            config_hash="a" * 64,
        )
        ledger.transition(job_id, JobState.RUNNING)
        journal.append(
            b"raw-kite-frame",
            received_at=datetime.now(UTC),
            payload_format="kite_ws_binary_payload",
        )
        journal.close(clean=True, audit_job_id=job_id)
        if audit_state in {JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED}:
            reason = "TEST_TERMINAL" if audit_state in {JobState.FAILED, JobState.CANCELLED} else None
            ledger.transition(job_id, audit_state, reason_code=reason)
        if stale_audit:
            old = datetime.now(UTC) - timedelta(hours=2)
            older = old - timedelta(minutes=1)
            conn.execute(
                """
                UPDATE medallion_audit.job_events
                SET recorded_at = CASE
                    WHEN event_index = 1 THEN ?
                    WHEN event_index = 2 THEN ?
                    ELSE recorded_at
                END
                WHERE job_id = ?
                """,
                [older, old, job_id],
            )

    final_path = session_dir / "session_final.json"
    final = json.loads(final_path.read_text(encoding="utf-8"))
    final["status"] = final_status
    final_path.write_bytes(canonical_hash_bytes(final))

    manifest_root = tmp_path / "manifests" / "capture_ingestion"
    manifest_root.mkdir(parents=True)
    for ack_path in sorted(session_dir.glob("ack-*.json")):
        raw = ack_path.read_bytes()
        (manifest_root / f"{sha256_hex(raw)}.json").write_bytes(raw)
    return session_dir, manifest_root, job_id


def _audit_state(session_dir: Path, job_id: str) -> str:
    with duckdb.connect(str(session_dir / "audit.duckdb"), read_only=True) as conn:
        return str(
            conn.execute(
                """
                SELECT state
                FROM medallion_audit.job_events
                WHERE job_id=?
                ORDER BY event_index DESC
                LIMIT 1
                """,
                [job_id],
            ).fetchone()[0]
        )


def test_failed_but_complete_journal_is_recovered_as_interrupted_without_rewriting_audit(tmp_path: Path) -> None:
    session_dir, manifest_root, job_id = _capture_fixture(tmp_path)

    plan = assess_session(session_dir, manifest_root=manifest_root)

    assert plan["action"] == "RECOVERABLE_TO_INTERRUPTED"
    assert plan["sealed_journal_verification"]["status"] == "PASS"
    source_files = [
        session_dir / "segment-000001.jsonl",
        session_dir / "segment-000001.jsonl.seal.json",
        next(session_dir.glob("ack-*.json")),
    ]
    before = {path.name: path.read_bytes() for path in source_files}

    result = repair_failed_session(
        session_dir,
        manifest_root=manifest_root,
        owner_stopped=True,
    )

    final = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))
    assert result["status"] == "RECOVERED_TO_INTERRUPTED"
    assert final["status"] == "INTERRUPTED"
    assert _audit_state(session_dir, job_id) == "FAILED"
    assert {path.name: path.read_bytes() for path in source_files} == before
    assert result["recovery_receipt"]["capture_audit_marked_succeeded"] is False
    assert result["recovery_receipt"]["source_payloads_mutated"] is False
    assert verify_sealed_session(session_dir, acknowledgement_manifest_root=manifest_root)


def test_recovery_requires_explicit_stopped_owner_confirmation(tmp_path: Path) -> None:
    session_dir, manifest_root, _ = _capture_fixture(tmp_path)

    with pytest.raises(JournalRecoveryError, match="OWNER_STOPPED_CONFIRMATION_REQUIRED"):
        repair_failed_session(
            session_dir,
            manifest_root=manifest_root,
            owner_stopped=False,
        )


def test_corrupt_acknowledgement_blocks_recovery_and_is_not_rewritten(tmp_path: Path) -> None:
    session_dir, manifest_root, _ = _capture_fixture(tmp_path)
    ack_path = next(session_dir.glob("ack-*.json"))
    ack_path.write_bytes(b'{"ack_sequence":999}')

    plan = assess_session(session_dir, manifest_root=manifest_root)

    assert plan["action"] == "BLOCKED_SOURCE_OR_ACKNOWLEDGEMENT_INTEGRITY"
    with pytest.raises(JournalRecoveryError, match="SESSION_NOT_RECOVERABLE"):
        repair_failed_session(
            session_dir,
            manifest_root=manifest_root,
            owner_stopped=True,
        )


def test_missing_acknowledgement_manifest_root_blocks_recovery(tmp_path: Path) -> None:
    session_dir, _, _ = _capture_fixture(tmp_path)
    plan = assess_session(
        session_dir,
        manifest_root=tmp_path / "missing-manifest-root",
    )
    assert plan["action"] == "BLOCKED_ACKNOWLEDGEMENT_MANIFEST_ROOT"
    with pytest.raises(JournalRecoveryError, match="SESSION_NOT_RECOVERABLE"):
        repair_failed_session(
            session_dir,
            manifest_root=tmp_path / "missing-manifest-root",
            owner_stopped=True,
        )


def test_unsealed_extra_segment_blocks_recovery(tmp_path: Path) -> None:
    session_dir, manifest_root, _ = _capture_fixture(tmp_path)
    (session_dir / "segment-000002.jsonl").write_bytes(b'{"incomplete":')

    plan = assess_session(session_dir, manifest_root=manifest_root)

    assert plan["action"] == "BLOCKED_SOURCE_OR_ACKNOWLEDGEMENT_INTEGRITY"
    assert plan["sealed_journal_verification"]["status"] == "FAIL"


def test_stale_running_capture_audit_is_cancelled_not_succeeded(tmp_path: Path) -> None:
    session_dir, manifest_root, job_id = _capture_fixture(
        tmp_path,
        audit_state=JobState.RUNNING,
        stale_audit=True,
    )

    plan = assess_session(session_dir, manifest_root=manifest_root, stale_after_minutes=30)
    assert plan["action"] == "RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION"

    result = repair_failed_session(
        session_dir,
        manifest_root=manifest_root,
        owner_stopped=True,
        terminalize_stale_audit=True,
        stale_after_minutes=30,
    )

    assert result["status"] == "RECOVERED_TO_INTERRUPTED"
    assert _audit_state(session_dir, job_id) == "CANCELLED"
    final = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))
    assert final["status"] == "INTERRUPTED"


def _create_journal_archive(
    session_dir: Path,
    archive_root: Path,
    manifest_root: Path,
) -> tuple[Path, list[Path]]:
    session_id = session_dir.name
    archive_dir = archive_root / session_id
    archive_dir.mkdir(parents=True)
    segments = verify_sealed_session(
        session_dir,
        acknowledgement_manifest_root=manifest_root,
        allow_failed_status=True,
    )
    source_files = sorted(
        [item.path for item in segments]
        + [session_dir / f"{item.path.name}.seal.json" for item in segments]
    )
    archive_path = archive_dir / "segments.tar.gz"
    with tarfile.open(archive_path, mode="w:gz") as archive:
        for path in source_files:
            archive.add(path, arcname=path.name, recursive=False)
    members = [path.name for path in source_files]
    final = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))
    acknowledgement_sha256s = {
        path.name: sha256_hex(path.read_bytes())
        for path in sorted(session_dir.glob("ack-*.json"))
    }
    archive_manifest = {
        "capture_session_id": session_id,
        "archive_file": str(archive_path.resolve()),
        "archive_bytes": archive_path.stat().st_size,
        "archive_sha256": sha256_hex(archive_path.read_bytes()),
        "file_count": len(members),
        "members": members,
        "segment_count": len(segments),
        "seal_count": len(segments),
        "originals_deleted": True,
        "deleted_file_count": len(members),
        "capture_audit_job_id": final["audit_job_id"],
        "capture_audit_sha256": sha256_hex((session_dir / "audit.duckdb").read_bytes()),
        "session_start_sha256": sha256_hex((session_dir / "session_start.json").read_bytes()),
        "session_final_sha256": sha256_hex((session_dir / "session_final.json").read_bytes()),
        "acknowledgement_sha256s": acknowledgement_sha256s,
        "verified_segments": [
            {"file": item.path.name, "sha256": item.sha256, "records": item.records}
            for item in segments
        ],
        "verified_segment_count": len(segments),
        "verified_record_count": sum(item.records for item in segments),
    }
    archive_manifest["manifest_sha256"] = sha256_hex(
        dumps_pretty(archive_manifest, sort_keys=True, indent=2).encode("utf-8")
    )
    (archive_dir / "archive_manifest.json").write_text(
        json.dumps(archive_manifest, sort_keys=True),
        encoding="utf-8",
    )
    return archive_dir, source_files


def test_verified_archive_rehydrates_missing_segments_without_rewriting_journal_metadata(tmp_path: Path) -> None:
    session_dir, manifest_root, job_id = _capture_fixture(tmp_path)
    archive_root = tmp_path / "archive" / "journals"
    archive_dir, source_files = _create_journal_archive(session_dir, archive_root, manifest_root)
    original = {path.name: path.read_bytes() for path in source_files}
    for path in source_files:
        path.unlink()

    dry_run = rehydrate_archived_segments(
        session_dir,
        archive_root=archive_root,
        manifest_root=manifest_root,
    )
    assert dry_run["status"] == "DRY_RUN_READY_TO_REHYDRATE"
    assert not any((session_dir / name).exists() for name in original)

    restored = rehydrate_archived_segments(
        session_dir,
        archive_root=archive_root,
        manifest_root=manifest_root,
        apply=True,
        owner_stopped=True,
    )

    assert restored["status"] == "REHYDRATED_FROM_VERIFIED_ARCHIVE"
    assert restored["restored_file_count"] == 2
    assert {name: (session_dir / name).read_bytes() for name in original} == original
    final = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))
    assert final["status"] == "FAILED"
    assert _audit_state(session_dir, job_id) == "FAILED"
    assert verify_sealed_session(
        session_dir,
        acknowledgement_manifest_root=manifest_root,
        allow_failed_status=True,
    )
    recovered = repair_failed_session(
        session_dir,
        manifest_root=manifest_root,
        owner_stopped=True,
    )
    assert recovered["status"] == "RECOVERED_TO_INTERRUPTED"
    assert json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))["status"] == "INTERRUPTED"


def test_archive_rehydration_never_overwrites_conflicting_journal_files(tmp_path: Path) -> None:
    session_dir, manifest_root, _ = _capture_fixture(tmp_path)
    archive_root = tmp_path / "archive" / "journals"
    _, source_files = _create_journal_archive(session_dir, archive_root, manifest_root)
    segment_path = next(path for path in source_files if path.name.endswith(".jsonl"))
    segment_path.write_bytes(b"conflicting-current-segment")
    seal_path = next(path for path in source_files if path.name.endswith(".seal.json"))
    seal_path.unlink()

    with pytest.raises(JournalRecoveryError, match="EXISTING_SESSION_FILE_CONFLICT"):
        rehydrate_archived_segments(
            session_dir,
            archive_root=archive_root,
            manifest_root=manifest_root,
            apply=True,
            owner_stopped=True,
        )

    assert segment_path.read_bytes() == b"conflicting-current-segment"
    assert not seal_path.exists()


def _central_medallion_db(db_path: Path) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(str(db_path))
    ledger = AuditLedger(conn)
    ledger.initialize()
    conn.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    conn.execute(
        """
        CREATE TABLE bronze.ingest_batches (
            batch_key VARCHAR,
            input_events BIGINT,
            inserted_variants BIGINT,
            job_id VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.capture_session_receipts (
            capture_session_id VARCHAR,
            ingestion_job_id VARCHAR,
            manifest_sha256 VARCHAR,
            segment_count BIGINT,
            record_count BIGINT,
            ingested_at TIMESTAMPTZ
        )
        """
    )
    return conn


def _make_orphan_job(db_path: Path, *, stale: bool = True, child_running: bool = False) -> str:
    manifest_root = db_path.parent / "manifests" / "capture_ingestion"
    manifest_root.mkdir(parents=True, exist_ok=True)
    plan = {
        "command": "medallion.ingest_kite_session@1",
        "session_id": "orphan-session",
        "acknowledgements": [
            {"file": "ack-000001.json", "manifest_sha256": "e" * 64}
        ],
        "segments": [
            {"file": "segment-000001.jsonl", "sha256": "d" * 64, "records": 1}
        ],
        "target_db": str(db_path),
        "actor": "medallion_store_owner",
        "code_revision": "test-revision",
    }
    plan_bytes = json.dumps(plan, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    plan_sha256 = sha256_hex(plan_bytes)
    (manifest_root / f"{plan_sha256}.json").write_bytes(plan_bytes)
    with _central_medallion_db(db_path) as conn:
        ledger = AuditLedger(conn)
        job_id = ledger.plan_job(
            command_name="medallion.ingest_kite_session@1",
            actor_id="medallion_store_owner",
            scope_ref="sha256:" + plan_sha256,
            code_revision="test-revision",
            config_hash="c" * 64,
        )
        ledger.transition(job_id, JobState.RUNNING)
        if child_running:
            child_id = ledger.plan_job(
                command_name="medallion.ingest_kite_segment@1",
                actor_id="medallion_store_owner",
                scope_ref="sha256:" + "d" * 64,
                code_revision="test-revision",
                config_hash="e" * 64,
                parent_job_id=job_id,
            )
            ledger.transition(child_id, JobState.RUNNING)
        if stale:
            old = datetime.now(UTC) - timedelta(hours=2)
            older = old - timedelta(minutes=1)
            conn.execute(
                """
                UPDATE medallion_audit.job_events
                SET recorded_at = CASE
                    WHEN event_index = 1 THEN ?
                    WHEN event_index = 2 THEN ?
                    ELSE recorded_at
                END
                WHERE job_id = ?
                """,
                [older, old, job_id],
            )
    return job_id


def test_stale_orphan_parent_attempt_requires_exact_history_and_is_cancelled(tmp_path: Path) -> None:
    db_path = tmp_path / "medallion.duckdb"
    job_id = _make_orphan_job(db_path)

    plan = inspect_medallion_orphan_attempts(
        db_path, manifest_root=db_path.parent / "manifests" / "capture_ingestion", stale_after_minutes=30
    )
    [candidate] = [row for row in plan["candidates"] if row["job_id"] == job_id]
    assert candidate["action"] == "SAFE_TO_CANCEL_STALE_PARENT_ATTEMPT"

    result = repair_medallion_orphan_attempt(
        db_path,
        job_id,
        manifest_root=db_path.parent / "manifests" / "capture_ingestion",
        owner_stopped=True,
        stale_after_minutes=30,
    )

    assert result["status"] == "CENTRAL_AUDIT_ATTEMPT_CANCELLED"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        state = conn.execute(
            """
            SELECT state FROM medallion_audit.job_events
            WHERE job_id=? ORDER BY event_index DESC LIMIT 1
            """,
            [job_id],
        ).fetchone()[0]
    assert state == "CANCELLED"


def test_orphan_parent_without_content_addressed_session_plan_is_blocked(tmp_path: Path) -> None:
    db_path = tmp_path / "medallion.duckdb"
    job_id = _make_orphan_job(db_path)
    manifest_root = db_path.parent / "manifests" / "capture_ingestion"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        scope_ref = conn.execute(
            "SELECT scope_ref FROM medallion_audit.jobs WHERE job_id=?",
            [job_id],
        ).fetchone()[0]
    (manifest_root / f"{str(scope_ref).removeprefix('sha256:')}.json").unlink()

    plan = inspect_medallion_orphan_attempts(
        db_path,
        manifest_root=manifest_root,
        stale_after_minutes=30,
    )
    [candidate] = [row for row in plan["candidates"] if row["job_id"] == job_id]
    assert candidate["action"] == "BLOCKED_OR_NOT_AN_ORPHAN"
    assert candidate["scope_plan_status"] == "SESSION_PLAN_MISSING_OR_UNSAFE"


def test_active_child_job_blocks_orphan_parent_repair(tmp_path: Path) -> None:
    db_path = tmp_path / "medallion.duckdb"
    job_id = _make_orphan_job(db_path, child_running=True)

    plan = inspect_medallion_orphan_attempts(
        db_path, manifest_root=db_path.parent / "manifests" / "capture_ingestion", stale_after_minutes=30
    )
    [candidate] = [row for row in plan["candidates"] if row["job_id"] == job_id]
    assert candidate["action"] == "BLOCKED_OR_NOT_AN_ORPHAN"
    assert candidate["nonterminal_child_jobs"]


def test_empty_directory_cleanup_requires_reference_sources_and_keeps_referenced(tmp_path: Path) -> None:
    db_path = tmp_path / "medallion.duckdb"
    root = tmp_path / "journals"
    root.mkdir()
    empty = root / "empty-unreferenced"
    referenced = root / "referenced"
    offload_referenced = root / "offload-referenced"
    archive_referenced = root / "archive-referenced"
    empty.mkdir()
    referenced.mkdir()
    offload_referenced.mkdir()
    archive_referenced.mkdir()
    manifest_root = tmp_path / "manifests"
    manifest_root.mkdir()
    offload_root = db_path.parent / "bronze_parquet" / "event_variants" / "session_id=offload-referenced"
    offload_root.mkdir(parents=True)
    (offload_root / "_offload_manifest.json").write_text(
        json.dumps({"session_id": "offload-referenced"}),
        encoding="utf-8",
    )
    (db_path.parent / "archive" / "journals" / "archive-referenced").mkdir(parents=True)

    with _central_medallion_db(db_path) as conn:
        conn.execute(
            "INSERT INTO medallion_audit.capture_session_receipts VALUES (?, ?, ?, 0, 0, now())",
            ["referenced", "job-1", "f" * 64],
        )

    plan = plan_empty_directory_cleanup(
        root,
        medallion_db=db_path,
        manifest_root=manifest_root,
    )
    actions = {row["session_id"]: row["action"] for row in plan["candidates"]}
    assert actions["empty-unreferenced"] == "READY_TO_REMOVE_EMPTY_DIRECTORY"
    assert actions["referenced"] == "KEEP"
    assert actions["offload-referenced"] == "KEEP"
    assert actions["archive-referenced"] == "KEEP"

    result = apply_empty_directory_cleanup(
        root,
        {"empty-unreferenced"},
        medallion_db=db_path,
        manifest_root=manifest_root,
        owner_stopped=True,
    )
    assert result["removed_session_ids"] == ["empty-unreferenced"]
    assert not empty.exists()
    assert referenced.exists()


def test_cleanup_fails_closed_when_medallion_or_manifest_references_are_unavailable(tmp_path: Path) -> None:
    root = tmp_path / "journals"
    root.mkdir()
    (root / "empty").mkdir()
    manifest_root = tmp_path / "manifests"
    manifest_root.mkdir()

    with pytest.raises(JournalRecoveryError, match="MEDALLION_DATABASE_MISSING_OR_UNSAFE"):
        plan_empty_directory_cleanup(
            root,
            medallion_db=tmp_path / "missing.duckdb",
            manifest_root=manifest_root,
        )

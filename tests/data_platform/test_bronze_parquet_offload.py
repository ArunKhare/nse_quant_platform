from __future__ import annotations

import json
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import orjson
import pytest

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.bronze_import import parse_events
from nse_quant.data_platform.bronze_parquet_offload import (
    archive_session_journals,
    offload_closed_session,
    update_offload_prune_status,
    verify_session_for_offload_prune,
)
from nse_quant.data_platform.bronze_parquet_reader import (
    ensure_event_variants_union_view,
    list_offloaded_session_ids,
)
from nse_quant.data_platform.json_codec import sha256_hex
from nse_quant.data_platform.manifests import ManifestStore
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, verify_sealed_session


def _make_duckdb_with_bronze(tmp_path: Path) -> duckdb.DuckDBPyConnection:
    db_path = tmp_path / "medallion.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE SCHEMA bronze")
    conn.execute("CREATE SEQUENCE bronze.ingest_sequence START 1")
    conn.execute("CREATE TABLE bronze.schema_versions (version INTEGER PRIMARY KEY)")
    conn.execute("INSERT INTO bronze.schema_versions VALUES (1)")
    conn.execute(
        """
        CREATE TABLE bronze.event_variants (
            capture_event_id VARCHAR NOT NULL,
            envelope_hash VARCHAR,
            ingest_sequence BIGINT,
            source VARCHAR NOT NULL,
            capture_session_id VARCHAR NOT NULL,
            source_record_id VARCHAR,
            received_at TIMESTAMPTZ,
            recorded_at TIMESTAMPTZ,
            exchange_ts TIMESTAMPTZ,
            payload BLOB,
            payload_hash VARCHAR,
            payload_format VARCHAR NOT NULL,
            origin_kind VARCHAR,
            envelope_json VARCHAR,
            first_batch_key VARCHAR,
            first_job_id VARCHAR,
            event_id VARCHAR
        )
        """
    )
    initial_rows = [
        ("sess_closed", "ev_1", 1, b'{"px":100}'),
        ("sess_closed", "ev_2", 2, b'{"px":101}'),
        ("sess_closed", "ev_3", 3, b'{"px":102}'),
        ("sess_open", "ev_4", 4, b'{"px":103}'),
        ("sess_other", "ev_5", 5, b'{"px":104}'),
    ]
    now = datetime.now(UTC)
    for session_id, event_id, sequence, payload in initial_rows:
        conn.execute(
            """
            INSERT INTO bronze.event_variants (
                capture_event_id, envelope_hash, ingest_sequence, source,
                capture_session_id, source_record_id, received_at, recorded_at,
                payload, payload_hash, payload_format, origin_kind,
                envelope_json, first_batch_key, first_job_id, event_id
            )
            VALUES (?, ?, ?, 'kite_websocket', ?, ?, ?, ?, ?, ?, 'kite_decoded_tick_json@1',
                    'live_provider', '{}', ?, 'fixture-seed', ?)
            """,
            [
                event_id,
                sha256_hex(payload),
                sequence,
                session_id,
                f"seed-{event_id}",
                now,
                now,
                payload,
                sha256_hex(payload),
                f"seed:{session_id}",
                event_id,
            ],
        )
    conn.execute(
        """
        CREATE TABLE bronze.input_artifacts (
            artifact_hash VARCHAR PRIMARY KEY,
            artifact_bytes BLOB NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            first_job_id VARCHAR NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE bronze.ingest_batches (
            batch_key VARCHAR PRIMARY KEY,
            batch_fingerprint VARCHAR NOT NULL,
            input_file_hash VARCHAR NOT NULL,
            input_events BIGINT NOT NULL,
            inserted_variants BIGINT NOT NULL,
            exact_retries BIGINT NOT NULL,
            conflict_variants BIGINT NOT NULL,
            last_sequence BIGINT,
            job_id VARCHAR NOT NULL,
            committed_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE VIEW bronze.event_variants_unified AS
        SELECT * FROM bronze.event_variants
        """
    )
    conn.execute(
        """
        CREATE TABLE silver.market_observations AS
        SELECT capture_session_id, capture_event_id FROM bronze.event_variants
        """
    )
    return conn


def _make_session_dir(root: Path, session_id: str, *, sealed: bool) -> Path:
    session_dir = root / session_id
    session_dir.mkdir(parents=True, exist_ok=True)
    if sealed:
        (session_dir / "session_final.json").write_text(
            json.dumps(
                {
                    "journal_version": 1,
                    "capture_session_id": session_id,
                    "status": "CLOSED",
                },
                sort_keys=True,
            ),
            encoding="utf-8",
        )
    return session_dir


def test_skips_unsealed_session(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_open", sealed=False)

    result = offload_closed_session(
        conn,
        session_id="sess_open",
        session_dir=session_dir,
        parquet_root=tmp_path / "bronze_parquet",
        dry_run=False,
    )

    assert result.status == "SKIPPED"
    assert result.reason == "MISSING_SESSION_FINAL"
    assert result.manifest_path is None


def test_dry_run_does_not_write_parquet_or_manifest(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_closed", sealed=True)
    parquet_root = tmp_path / "bronze_parquet"

    result = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        dry_run=True,
    )

    assert result.status == "DRY_RUN"
    assert result.row_count == 3
    assert not parquet_root.exists()


def test_staged_offload_verifies_and_union_view_deduplicates(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_closed", sealed=True)
    parquet_root = tmp_path / "bronze_parquet"

    staged = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        source="kite",
        session_date="2026-12-30",
        expected_segments=3,
        dry_run=False,
        delete_from_duckdb=False,
    )

    assert staged.status == "VERIFIED_STAGED"
    assert staged.row_count == 3
    assert staged.manifest_path is not None and staged.manifest_path.exists()

    manifest = json.loads(staged.manifest_path.read_text(encoding="utf-8"))
    assert manifest["row_count"] == 3
    assert manifest["min_ingest_sequence"] == 1
    assert manifest["max_ingest_sequence"] == 3
    assert manifest["duckdb_pruned"] is False

    # Base table still has all 5 rows before pruning.
    base_count_row = conn.execute("SELECT COUNT(*) FROM bronze.event_variants").fetchone()
    assert base_count_row is not None
    base_count = base_count_row[0]
    assert base_count == 5

    # Fully staged sessions remain on DuckDB until explicit cutover.
    offloaded_ids = list_offloaded_session_ids(parquet_root)
    assert offloaded_ids == ["sess_closed"]

    assert ensure_event_variants_union_view(conn, parquet_root=parquet_root) == []
    rows = conn.execute("SELECT event_id FROM bronze.event_variants_unified ORDER BY ingest_sequence").fetchall()
    assert [r[0] for r in rows] == ["ev_1", "ev_2", "ev_3", "ev_4", "ev_5"]

    # Second call skips as ALREADY_OFFLOADED.
    second = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        source="kite",
        session_date="2026-12-30",
        dry_run=False,
        delete_from_duckdb=False,
    )
    assert second.status == "SKIPPED"
    assert second.reason == "ALREADY_OFFLOADED"


def test_union_view_works_when_no_parquet_files_exist(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    parquet_root = tmp_path / "bronze_parquet"

    offloaded_ids = ensure_event_variants_union_view(conn, parquet_root=parquet_root)
    assert offloaded_ids == []

    count_row = conn.execute("SELECT COUNT(*) FROM bronze.event_variants_unified").fetchone()
    assert count_row is not None
    count = count_row[0]
    assert count == 5


def test_direct_offload_delete_is_disabled_in_favor_of_verified_prune_workflow(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_other", sealed=True)

    with pytest.raises(RuntimeError, match="Direct DuckDB deletion is disabled"):
        offload_closed_session(
            conn,
            session_id="sess_other",
            session_dir=session_dir,
            parquet_root=tmp_path / "bronze_parquet",
            dry_run=False,
            delete_from_duckdb=True,
        )

    remaining = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_other'"
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 1


def _stage_pruned_session(
    conn: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    session_id: str,
) -> tuple[Path, Path]:
    session_dir = tmp_path / "journals" / session_id
    journal = RawFrameJournal(session_dir, session_id)

    audit_path = session_dir / "audit.duckdb"
    with duckdb.connect(str(audit_path)) as audit_conn:
        capture_ledger = AuditLedger(audit_conn)
        capture_ledger.initialize()
        capture_job = capture_ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref=f"capture-session:{session_id}",
            code_revision="offload-test-revision",
            config_hash="a" * 64,
        )
        capture_ledger.transition(capture_job, JobState.RUNNING)
        captured_at = datetime.now(UTC)
        for index in range(3):
            token = 256265 + index
            tick = {
                "instrument_token": token,
                "last_price": 25_000.0 + index,
            }
            journal.append(
                orjson.dumps(tick, option=orjson.OPT_SORT_KEYS),
                received_at=captured_at + timedelta(microseconds=index),
                payload_format="kite_decoded_tick_json@1",
                instrument_ref=f"NSE:NIFTY:SPOT:{token}",
            )
        journal.close(clean=True, audit_job_id=capture_job)
        capture_ledger.transition(capture_job, JobState.SUCCEEDED)

    manifest_root = tmp_path / "manifests" / "capture_ingestion"
    manifest_store = ManifestStore(manifest_root)
    acknowledgement_refs: list[dict[str, object]] = []
    for acknowledgement_path in sorted(session_dir.glob("ack-*.json")):
        acknowledgement_bytes = acknowledgement_path.read_bytes()
        acknowledgement_hash = sha256_hex(acknowledgement_bytes)
        manifest_store.put(acknowledgement_bytes)
        acknowledgement = orjson.loads(acknowledgement_bytes)
        acknowledgement_refs.append(
            {
                "file": acknowledgement_path.name,
                "manifest_sha256": acknowledgement_hash,
                "ack_sequence": acknowledgement["ack_sequence"],
                "first_record_id": acknowledgement["first_record_id"],
                "last_record_id": acknowledgement["last_record_id"],
                "record_count": acknowledgement["record_count"],
                "segments": acknowledgement["segments"],
                "data_durable_at": acknowledgement["data_durable_at"],
            }
        )

    segments = verify_sealed_session(
        session_dir,
        acknowledgement_manifest_root=manifest_root,
    )
    plan = {
        "command": "medallion.ingest_kite_session@1",
        "session_id": session_id,
        "acknowledgements": acknowledgement_refs,
        "segments": [
            {"file": item.path.name, "sha256": item.sha256, "records": item.records}
            for item in segments
        ],
        "target_db": str(tmp_path / "medallion.duckdb"),
        "actor": "medallion_store_owner",
        "code_revision": "offload-test-revision",
    }
    plan_bytes = orjson.dumps(plan, option=orjson.OPT_SORT_KEYS)
    plan_hash = sha256_hex(plan_bytes)
    manifest_store.put(plan_bytes)

    ledger = AuditLedger(conn)
    ledger.initialize()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS medallion_audit.capture_session_receipts (
            capture_session_id VARCHAR PRIMARY KEY,
            ingestion_job_id VARCHAR NOT NULL,
            manifest_sha256 VARCHAR NOT NULL,
            segment_count BIGINT NOT NULL,
            record_count BIGINT NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    ingestion_job = ledger.plan_job(
        command_name="medallion.ingest_kite_session@1",
        actor_id="medallion_store_owner",
        scope_ref="sha256:" + plan_hash,
        code_revision="offload-test-revision",
        config_hash="b" * 64,
    )
    ledger.transition(ingestion_job, JobState.RUNNING)
    conn.execute(
        "DELETE FROM bronze.event_variants WHERE capture_session_id=?",
        [session_id],
    )
    conn.execute(
        "DELETE FROM silver.market_observations WHERE capture_session_id=?",
        [session_id],
    )
    store = BronzeEventStore(conn)
    source_record_index = 0
    for segment in segments:
        raw = segment.path.read_bytes()
        events = parse_events(raw)
        segment_plan = {
            "session_id": session_id,
            "segment": segment.path.name,
            "sha256": segment.sha256,
        }
        segment_plan_bytes = orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
        segment_job = ledger.plan_job(
            command_name="medallion.ingest_kite_segment@1",
            actor_id="medallion_store_owner",
            scope_ref="sha256:" + sha256_hex(segment_plan_bytes),
            code_revision="offload-test-revision",
            parent_job_id=ingestion_job,
            config_hash="b" * 64,
        )
        batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
        with ledger.execution(segment_job):
            store.append_batch(
                events,
                batch_key=batch_key,
                input_artifact=raw,
                job_id=segment_job,
            )
        for event in events:
            source_record_index += 1
            conn.execute(
                """
                UPDATE bronze.event_variants
                SET event_id=?
                WHERE capture_event_id=? AND capture_session_id=?
                """,
                [f"ev_{source_record_index}", event.capture_event_id, session_id],
            )
            conn.execute(
                "INSERT INTO silver.market_observations VALUES (?, ?)",
                [session_id, event.capture_event_id],
            )
    ledger.transition(ingestion_job, JobState.SUCCEEDED)
    conn.execute(
        """
        INSERT INTO medallion_audit.capture_session_receipts
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        [
            session_id,
            ingestion_job,
            plan_hash,
            len(segments),
            sum(item.records for item in segments),
            datetime.now(UTC),
        ],
    )

    (session_dir / ".owner_verify_pin.json").write_text("{}", encoding="utf-8")
    parquet_root = tmp_path / "bronze_parquet"
    staged = offload_closed_session(
        conn,
        session_id=session_id,
        session_dir=session_dir,
        parquet_root=parquet_root,
        dry_run=False,
    )
    assert staged.manifest_path is not None
    return session_dir, parquet_root


def test_verified_offload_prune_gate_requires_full_journal_and_ingestion_receipts(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)

    result = verify_session_for_offload_prune(
        conn,
        session_id=session_id,
        session_dir=session_dir,
        parquet_root=parquet_root,
        manifest_root=tmp_path / "manifests" / "capture_ingestion",
    )

    assert result["status"] == "PASS"
    assert result["verified_segment_count"] == 1
    assert result["verified_record_count"] == 3
    assert result["ingestion_receipt"]["ingestion_receipt_segment_count"] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id=?",
        [session_id],
    ).fetchone()[0] == 3


def test_verified_offload_prune_gate_blocks_missing_durable_session_receipt(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    conn.execute(
        "DELETE FROM medallion_audit.capture_session_receipts WHERE capture_session_id=?",
        [session_id],
    )

    result = verify_session_for_offload_prune(
        conn,
        session_id=session_id,
        session_dir=session_dir,
        parquet_root=parquet_root,
        manifest_root=tmp_path / "manifests" / "capture_ingestion",
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "DURABLE_SESSION_RECEIPT_MISSING_OR_DUPLICATE"
    assert conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id=?",
        [session_id],
    ).fetchone()[0] == 3


def test_verified_offload_prune_gate_blocks_missing_segment_batch_receipt(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    segment = verify_sealed_session(session_dir)[0]
    batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
    conn.execute("DELETE FROM bronze.ingest_batches WHERE batch_key=?", [batch_key])

    result = verify_session_for_offload_prune(
        conn,
        session_id=session_id,
        session_dir=session_dir,
        parquet_root=parquet_root,
        manifest_root=tmp_path / "manifests" / "capture_ingestion",
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"].startswith("SEGMENT_BATCH_RECEIPT_MISSING_OR_DUPLICATE")
    assert conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id=?",
        [session_id],
    ).fetchone()[0] == 3


def test_archive_keeps_control_files_and_only_unlinks_after_verified_archive(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    assert update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)
    offload_manifest_path = next((parquet_root / "event_variants").rglob("_offload_manifest.json"))
    offload_manifest = json.loads(offload_manifest_path.read_text(encoding="utf-8"))
    assert offload_manifest["duckdb_pruned"] is True
    assert offload_manifest["parity_evidence"]["report"]["compaction_safe"] is True
    assert offload_manifest["parity_evidence"]["report"]["diff"]["missing_in_silver_distinct_events"] == 0
    assert len(offload_manifest["manifest_sha256"]) == 64
    archive_root = tmp_path / "archive" / "journals"

    archived = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
    )
    assert archived.status == "ARCHIVED"
    assert archived.file_count == 2
    assert archived.archive_path is not None
    archived_manifest = json.loads(archived.manifest_path.read_text(encoding="utf-8"))
    assert archived_manifest["parity_evidence"] == offload_manifest["parity_evidence"]
    assert archived_manifest["originals_deleted"] is False
    assert archived_manifest["deleted_file_count"] == 0
    assert len(archived_manifest["manifest_sha256"]) == 64
    assert (session_dir / "segment-000001.jsonl").exists()
    assert (session_dir / ".owner_verify_pin.json").exists()
    with tarfile.open(archived.archive_path, mode="r:gz") as archive:
        assert {member.name for member in archive.getmembers()} == {
            "segment-000001.jsonl",
            "segment-000001.jsonl.seal.json",
        }

    conn.execute(
        "INSERT INTO bronze.event_variants (capture_session_id, event_id, ingest_sequence, payload) "
        "VALUES (?, ?, ?, ?)",
        [session_id, "late-row", 10, '{"px":105}'],
    )
    blocked = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert blocked.status == "SKIPPED"
    assert blocked.reason == "DUCKDB_NOT_FULLY_PRUNED"
    assert (session_dir / "segment-000001.jsonl").exists()

    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    ensure_event_variants_union_view(conn, parquet_root=parquet_root)
    (session_dir / "segment-000001.jsonl").unlink()
    deleted = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert deleted.file_count == 2
    assert deleted.deleted_source_files == 1
    deleted_manifest = json.loads(deleted.manifest_path.read_text(encoding="utf-8"))
    assert deleted_manifest["originals_deleted"] is True
    assert deleted_manifest["deleted_file_count"] == 2
    assert deleted_manifest["last_unlink_at_utc"]
    assert not (session_dir / "segment-000001.jsonl").exists()
    assert not (session_dir / "segment-000001.jsonl.seal.json").exists()
    assert (session_dir / "session_final.json").exists()
    assert (session_dir / ".owner_verify_pin.json").exists()
    assert deleted.archive_path is not None
    with tarfile.open(deleted.archive_path, mode="r:gz") as archive:
        assert len(archive.getmembers()) == 2


def test_archive_rejects_partial_prune_and_overlapping_paths(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ? AND ingest_sequence = 1", [session_id])
    assert not update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)

    blocked = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=tmp_path / "archive" / "journals",
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert blocked.status == "SKIPPED"
    assert blocked.reason == "OFFLOAD_NOT_MARKED_PRUNED"
    assert (session_dir / "segment-000001.jsonl").exists()

    with pytest.raises(ValueError, match="overlapping"):
        archive_session_journals(
            session_id=session_id,
            session_dir=session_dir,
            archive_root=session_dir / "archive",
            parquet_root=parquet_root,
            conn=conn,
        )

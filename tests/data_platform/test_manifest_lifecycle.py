from __future__ import annotations

import gzip
import hashlib
from pathlib import Path
from typing import Any

import duckdb
import orjson
import pytest

from nse_quant.data_platform.json_codec import dumps_pretty, sha256_hex
from nse_quant.data_platform.manifest_lifecycle import plan_manifest_lifecycle


SESSION_ID = "session-001"
PARENT_JOB_ID = "job-parent"
CHILD_JOB_ID = "job-child"


def _write_manifest(root: Path, raw: bytes) -> str:
    identity = hashlib.sha256(raw).hexdigest()
    (root / f"{identity}.json").write_bytes(raw)
    return identity


def _build_fixture(tmp_path: Path) -> dict[str, Any]:
    db_path = tmp_path / "medallion.duckdb"
    manifest_root = tmp_path / "manifests" / "capture_ingestion"
    parity_root = tmp_path / "parity_reports"
    archive_root = tmp_path / "archive" / "manifests" / "capture_ingestion"
    manifest_root.mkdir(parents=True)
    parity_root.mkdir(parents=True)

    source_segment = b'{"capture_event_id":"event-1"}\n{"capture_event_id":"event-2"}\n'
    source_hash = hashlib.sha256(source_segment).hexdigest()
    segment_name = "segment-000001.jsonl"
    segment_plan = {
        "session_id": SESSION_ID,
        "segment": segment_name,
        "sha256": source_hash,
    }
    segment_plan_bytes = orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
    segment_plan_hash = _write_manifest(manifest_root, segment_plan_bytes)

    acknowledgement = {
        "ack_sequence": 1,
        "first_record_id": "record-1",
        "last_record_id": "record-2",
        "record_count": 2,
        "segments": [{"file": segment_name, "sha256": source_hash, "records": 2}],
        "data_durable_at": "2027-01-01T10:00:00+00:00",
    }
    acknowledgement_bytes = orjson.dumps(acknowledgement, option=orjson.OPT_SORT_KEYS)
    acknowledgement_hash = _write_manifest(manifest_root, acknowledgement_bytes)
    acknowledgement_reference = {
        "file": "ack-000001.json",
        "manifest_sha256": acknowledgement_hash,
        **acknowledgement,
    }

    session_plan = {
        "command": "medallion.ingest_kite_session@1",
        "session_id": SESSION_ID,
        "acknowledgements": [acknowledgement_reference],
        "segments": [{"file": segment_name, "sha256": source_hash, "records": 2}],
        "target_db": str(db_path),
        "actor": "test",
        "code_revision": "test-revision",
    }
    session_plan_bytes = orjson.dumps(session_plan, option=orjson.OPT_SORT_KEYS)
    session_plan_hash = _write_manifest(manifest_root, session_plan_bytes)

    parity_report = {
        "session_id": SESSION_ID,
        "payload_format": "kite_decoded_tick_json@1",
        "parity_ok": True,
        "duplicate_free": True,
        "source_identity_preserved": True,
        "compaction_safe": True,
    }
    (parity_root / f"{SESSION_ID}.json").write_bytes(orjson.dumps(parity_report))

    with duckdb.connect(str(db_path)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE SCHEMA medallion_audit")
        conn.execute(
            """
            CREATE TABLE medallion_audit.capture_session_receipts (
                capture_session_id VARCHAR PRIMARY KEY,
                ingestion_job_id VARCHAR NOT NULL,
                manifest_sha256 VARCHAR NOT NULL,
                segment_count BIGINT NOT NULL,
                record_count BIGINT NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE medallion_audit.jobs (
                job_id VARCHAR PRIMARY KEY,
                parent_job_id VARCHAR,
                command_name VARCHAR NOT NULL,
                actor_id VARCHAR NOT NULL,
                scope_ref VARCHAR NOT NULL,
                code_revision VARCHAR NOT NULL,
                config_hash VARCHAR NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE medallion_audit.job_events (
                job_id VARCHAR NOT NULL,
                event_index INTEGER NOT NULL,
                state VARCHAR NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL,
                reason_code VARCHAR,
                PRIMARY KEY (job_id, event_index)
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
            CREATE TABLE bronze.event_variants (
                capture_session_id VARCHAR NOT NULL,
                first_batch_key VARCHAR NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO medallion_audit.jobs VALUES
            (?, NULL, 'medallion.ingest_kite_session@1', 'test', ?, 'test-revision', ?, now()),
            (?, ?, 'medallion.ingest_kite_segment@1', 'test', ?, 'test-revision', ?, now())
            """,
            [
                PARENT_JOB_ID,
                f"sha256:{session_plan_hash}",
                "c" * 64,
                CHILD_JOB_ID,
                PARENT_JOB_ID,
                f"sha256:{segment_plan_hash}",
                "c" * 64,
            ],
        )
        conn.execute(
            """
            INSERT INTO medallion_audit.job_events VALUES
            (?, 1, 'PLANNED', now(), NULL),
            (?, 2, 'RUNNING', now(), NULL),
            (?, 3, 'SUCCEEDED', now(), NULL),
            (?, 1, 'PLANNED', now(), NULL),
            (?, 2, 'RUNNING', now(), NULL),
            (?, 3, 'SUCCEEDED', now(), NULL)
            """,
            [PARENT_JOB_ID, PARENT_JOB_ID, PARENT_JOB_ID, CHILD_JOB_ID, CHILD_JOB_ID, CHILD_JOB_ID],
        )
        conn.execute(
            "INSERT INTO medallion_audit.capture_session_receipts VALUES (?, ?, ?, 1, 2, now())",
            [SESSION_ID, PARENT_JOB_ID, session_plan_hash],
        )
        batch_key = f"kite:{SESSION_ID}:{segment_name}:{source_hash}"
        conn.execute(
            """
            INSERT INTO bronze.input_artifacts VALUES (?, ?, now(), ?)
            """,
            [source_hash, source_segment, CHILD_JOB_ID],
        )
        conn.execute(
            """
            INSERT INTO bronze.ingest_batches VALUES (?, ?, ?, 2, 2, 0, 0, 2, ?, now())
            """,
            [batch_key, "f" * 64, source_hash, CHILD_JOB_ID],
        )
        conn.execute(
            "INSERT INTO bronze.event_variants VALUES (?, ?), (?, ?)",
            [SESSION_ID, batch_key, SESSION_ID, batch_key],
        )

    return {
        "db_path": db_path,
        "manifest_root": manifest_root,
        "parity_root": parity_root,
        "archive_root": archive_root,
        "session_plan_hash": session_plan_hash,
        "segment_plan_hash": segment_plan_hash,
        "acknowledgement_hash": acknowledgement_hash,
    }


def _plan(paths: dict[str, Any], *, archive: bool = False) -> dict[str, Any]:
    return plan_manifest_lifecycle(
        db_path=paths["db_path"],
        manifest_root=paths["manifest_root"],
        parity_report_root=paths["parity_root"],
        archive_root=paths["archive_root"],
        archive_verified=archive,
    )


def test_verified_session_and_all_referenced_manifests_are_archive_eligible(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)

    report = _plan(paths)

    assert report["database_evidence_available"] is True
    assert report["sessions"][0]["status"] == "READY_TO_ARCHIVE"
    assert report["summary"]["ready_to_archive_count"] == 3
    assert {item["kind"] for item in report["manifests"]} == {
        "SESSION_PLAN",
        "SEGMENT_PLAN",
        "ACKNOWLEDGEMENT",
    }
    assert all(item["action"] == "READY_TO_ARCHIVE" for item in report["manifests"])
    assert report["local_pruning_authorized"] is False
    assert report["canonical_manifests_retained"] is True


def test_missing_parity_report_blocks_the_entire_session_and_its_manifests(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    (paths["parity_root"] / f"{SESSION_ID}.json").unlink()

    report = _plan(paths)

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert "MISSING_PARITY_REPORT" in report["sessions"][0]["reason_codes"]
    assert report["summary"]["ready_to_archive_count"] == 0
    assert all(item["action"] == "BLOCKED" for item in report["manifests"])


def test_failed_parent_audit_job_blocks_archive_even_with_receipt_and_parity(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute(
            """
            INSERT INTO medallion_audit.job_events
            VALUES (?, 4, 'FAILED', now(), 'EXECUTION_ERROR')
            """,
            [PARENT_JOB_ID],
        )

    report = _plan(paths)

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert "SESSION_AUDIT_JOB_NOT_SUCCEEDED_OR_MISMATCHED" in report["sessions"][0]["reason_codes"]
    assert report["summary"]["ready_to_archive_count"] == 0


def test_missing_bronze_artifact_receipt_blocks_archive(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute("DELETE FROM bronze.input_artifacts")

    report = _plan(paths)

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert "BRONZE_INPUT_ARTIFACT_HASH_MISMATCH" in report["sessions"][0]["reason_codes"]


def test_archive_mode_verifies_copy_and_never_removes_canonical_files(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    source_files = sorted(paths["manifest_root"].glob("*.json"))
    source_bytes = {item.name: item.read_bytes() for item in source_files}

    report = _plan(paths, archive=True)

    assert report["summary"]["archived_verified_count"] == 3
    assert all(item["action"] == "ARCHIVED_VERIFIED" for item in report["manifests"])
    assert sorted(item.name for item in paths["manifest_root"].glob("*.json")) == sorted(source_bytes)
    for name, raw in source_bytes.items():
        assert (paths["manifest_root"] / name).read_bytes() == raw
        archive_path = paths["archive_root"] / f"{Path(name).stem}.json.gz"
        assert gzip.decompress(archive_path.read_bytes()) == raw


def _write_bronze_lifecycle_receipt(paths: dict[str, Any], *, action: str = "DONE", include_parity: bool = True) -> tuple[Path, Path]:
    journal_archive_root = paths["archive_root"].parent.parent / "journals"
    archive_dir = journal_archive_root / SESSION_ID
    archive_dir.mkdir(parents=True)
    verified_at = "2027-01-02T10:00:00+00:00"
    pruned_at = "2027-01-02T10:00:30+00:00"
    unlinked_at = "2027-01-02T10:01:00+00:00"
    parity_evidence = {
        "session_id": SESSION_ID,
        "verified_at_utc": verified_at,
        "report": {
            "session_id": SESSION_ID,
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
    archive_manifest: dict[str, Any] = {
        "capture_session_id": SESSION_ID,
        "file_count": 2,
        "segment_count": 1,
        "seal_count": 1,
        "original_bytes": 128,
        "archive_bytes": 32,
        "archive_sha256": "a" * 64,
        "originals_deleted": True,
        "deleted_file_count": 2,
        "bronze_pruned_at_utc": pruned_at,
        "last_unlink_at_utc": unlinked_at,
    }
    if include_parity:
        archive_manifest["parity_evidence"] = parity_evidence
        archive_manifest["parity_evidence_sha256"] = sha256_hex(
            dumps_pretty(parity_evidence, sort_keys=True, indent=2).encode("utf-8")
        )
    archive_manifest_path = archive_dir / "archive_manifest.json"
    archive_manifest_path.write_text(json.dumps(archive_manifest), encoding="utf-8")
    bronze_plan = paths["db_path"].parent / "bronze_lifecycle_plan.json"
    bronze_plan.write_text(
        json.dumps(
            {
                "schema_version": "bronze-lifecycle-plan@2",
                "evidence_contract": "bronze-prune-parity-archive@1",
                "generated_at_utc": "2027-01-02T10:02:00+00:00",
                "sessions": [
                    {
                        "session_id": SESSION_ID,
                        "action": action,
                        "reason": "VERIFIED_ARCHIVE_NO_ORIGINALS" if action == "DONE" else "OFFLOAD_VERIFIED",
                        "sealed": True,
                        "bronze_rows": 0 if action == "DONE" else 100,
                        "silver_rows": 2,
                        "offload_pruned": action == "DONE",
                        "segment_files": 0 if action == "DONE" else 2,
                        "archived": action == "DONE",
                        "journal_archive_manifest_path": str(archive_manifest_path),
                        "journal_archive_manifest_sha256": hashlib.sha256(
                            archive_manifest_path.read_bytes()
                        ).hexdigest(),
                        "journal_archive_tar_sha256": archive_manifest["archive_sha256"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return bronze_plan, journal_archive_root


def test_bronze_receipt_reuse_skips_bronze_tables_and_individual_parity_scans(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    bronze_plan, journal_archive_root = _write_bronze_lifecycle_receipt(paths)
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute("DROP SCHEMA bronze CASCADE")

    report = plan_manifest_lifecycle(
        db_path=paths["db_path"],
        manifest_root=paths["manifest_root"],
        bronze_lifecycle_plan_path=bronze_plan,
        journal_archive_root=journal_archive_root,
    )

    assert report["database_evidence_available"] is True
    assert report["bronze_lifecycle_plan"] == str(bronze_plan.resolve())
    assert report["sessions"][0]["status"] == "READY_TO_ARCHIVE"
    assert report["sessions"][0]["parity_payload_format"] == "kite_decoded_tick_json@1"
    assert report["summary"]["ready_to_archive_count"] == 3


def test_changed_journal_archive_manifest_after_bronze_plan_blocks_reuse(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    bronze_plan, journal_archive_root = _write_bronze_lifecycle_receipt(paths)
    archive_manifest_path = journal_archive_root / SESSION_ID / "archive_manifest.json"
    changed = json.loads(archive_manifest_path.read_text(encoding="utf-8"))
    changed["archive_bytes"] = 99
    archive_manifest_path.write_text(json.dumps(changed), encoding="utf-8")
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute("DROP SCHEMA bronze CASCADE")

    report = plan_manifest_lifecycle(
        db_path=paths["db_path"],
        manifest_root=paths["manifest_root"],
        bronze_lifecycle_plan_path=bronze_plan,
        journal_archive_root=journal_archive_root,
    )

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert report["summary"]["ready_to_archive_count"] == 0

def test_bronze_ready_to_prune_or_missing_archive_parity_blocks_manifest_archive(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    bronze_plan, journal_archive_root = _write_bronze_lifecycle_receipt(
        paths, action="READY_TO_PRUNE", include_parity=False
    )
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute("DROP SCHEMA bronze CASCADE")

    report = plan_manifest_lifecycle(
        db_path=paths["db_path"],
        manifest_root=paths["manifest_root"],
        bronze_lifecycle_plan_path=bronze_plan,
        journal_archive_root=journal_archive_root,
    )

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert "BRONZE_LIFECYCLE_NOT_DONE_OR_ARCHIVE_RECEIPT_INVALID" in report["sessions"][0]["reason_codes"]
    assert report["summary"]["ready_to_archive_count"] == 0

def test_content_address_mismatch_is_blocked(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    original = next(paths["manifest_root"].glob("*.json"))
    original.write_bytes(original.read_bytes() + b" ")

    report = _plan(paths)

    assert any("CONTENT_ADDRESS_FILENAME_MISMATCH" in item["reason_codes"] for item in report["manifests"])
    assert report["summary"]["ready_to_archive_count"] == 0


def test_partial_bronze_prune_is_not_treated_as_verified_receipt_state(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    with duckdb.connect(str(paths["db_path"])) as conn:
        conn.execute("DELETE FROM bronze.event_variants WHERE rowid = (SELECT min(rowid) FROM bronze.event_variants)")

    report = _plan(paths)

    assert report["sessions"][0]["status"] == "BLOCKED"
    assert "BRONZE_FIRST_WRITE_COUNT_MISMATCH" in report["sessions"][0]["reason_codes"]


def test_unreferenced_content_addressed_manifest_is_blocked(tmp_path: Path) -> None:
    paths = _build_fixture(tmp_path)
    orphan = orjson.dumps({"orphan": True}, option=orjson.OPT_SORT_KEYS)
    _write_manifest(paths["manifest_root"], orphan)

    report = _plan(paths)

    orphan_row = next(item for item in report["manifests"] if item["kind"] == "UNKNOWN")
    assert orphan_row["action"] == "BLOCKED"
    assert "UNREFERENCED_MANIFEST" in orphan_row["reason_codes"]

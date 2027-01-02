"""Fail-closed lifecycle planning for content-addressed capture-ingestion manifests.

The planner verifies content identity and the durable Medallion receipt graph. It
can copy verified manifests to a cold archive, but deliberately never removes
canonical manifests: ManifestStore readers still resolve them from the hot root.
"""

from __future__ import annotations

import gzip
import hashlib
import os
import re
import tempfile
import zlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import orjson

from nse_quant.data_platform.json_codec import dumps_pretty, loads_strict_object, sha256_hex

SESSION_COMMAND = "medallion.ingest_kite_session@1"
SEGMENT_COMMAND = "medallion.ingest_kite_segment@1"
_SEGMENT_NAME = re.compile(r"^segment-[0-9]{6}\.jsonl$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SESSION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_PARITY_FLAGS = ("parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe")
_ACK_FIELDS = (
    "ack_sequence",
    "first_record_id",
    "last_record_id",
    "record_count",
    "segments",
    "data_durable_at",
)


class ManifestLifecycleError(RuntimeError):
    """Raised when the lifecycle planner cannot safely inspect its inputs."""


def _has_symlink_component(path: Path) -> bool:
    current = path.expanduser().absolute()
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


def _resolved_directory(path: Path, *, must_exist: bool) -> Path:
    expanded = path.expanduser()
    if _has_symlink_component(expanded):
        raise ManifestLifecycleError(f"SYMLINK_PATH_COMPONENT:{expanded}")
    if must_exist and not expanded.is_dir():
        raise ManifestLifecycleError(f"DIRECTORY_NOT_FOUND:{expanded}")
    if expanded.exists() and not expanded.is_dir():
        raise ManifestLifecycleError(f"PATH_NOT_DIRECTORY:{expanded}")
    return expanded.resolve()


def _assert_disjoint(left: Path, right: Path, *, label: str) -> None:
    if left == right or left in right.parents or right in left.parents:
        raise ManifestLifecycleError(f"OVERLAPPING_PATHS:{label}")


def _load_object(raw: bytes, *, label: str) -> dict[str, Any]:
    try:
        value = loads_strict_object(raw, max_bytes=64 * 1024 * 1024)
    except (ValueError, UnicodeDecodeError, TypeError) as exc:
        raise ValueError(f"INVALID_JSON:{label}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"JSON_OBJECT_REQUIRED:{label}")
    return value


def _classify(payload: dict[str, Any]) -> str:
    if payload.get("command") == SESSION_COMMAND:
        return "SESSION_PLAN"
    if (
        isinstance(payload.get("session_id"), str)
        and isinstance(payload.get("segment"), str)
        and isinstance(payload.get("sha256"), str)
    ):
        return "SEGMENT_PLAN"
    if all(field in payload for field in _ACK_FIELDS):
        return "ACKNOWLEDGEMENT"
    return "UNKNOWN"


def _table_exists(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    row = conn.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, table],
    ).fetchone()
    return row is not None and int(row[0]) == 1

def _aware_datetime(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _verified_archive_parity(
    manifest: dict[str, Any], session_id: str
) -> tuple[dict[str, Any] | None, str | None]:
    evidence = manifest.get("parity_evidence")
    expected = manifest.get("parity_evidence_sha256")
    if not isinstance(evidence, dict) or not isinstance(expected, str) or _SHA256.fullmatch(expected) is None:
        return None, None
    actual = sha256_hex(dumps_pretty(evidence, sort_keys=True, indent=2).encode("utf-8"))
    if actual != expected or evidence.get("session_id") != session_id:
        return None, None
    report = evidence.get("report")
    if not isinstance(report, dict) or report.get("session_id") != session_id:
        return None, None
    if any(report.get(flag) is not True for flag in _PARITY_FLAGS):
        return None, None
    diff = report.get("diff")
    if (
        report.get("payload_format") != "kite_decoded_tick_json@1"
        or not isinstance(diff, dict)
        or diff.get("missing_in_silver_distinct_events") != 0
        or diff.get("extra_in_silver_distinct_events") != 0
    ):
        return None, None
    verified_at = _aware_datetime(evidence.get("verified_at_utc"))
    pruned_at = _aware_datetime(manifest.get("bronze_pruned_at_utc"))
    unlinked_at = _aware_datetime(manifest.get("last_unlink_at_utc"))
    if (
        verified_at is None
        or pruned_at is None
        or unlinked_at is None
        or not (verified_at <= pruned_at <= unlinked_at)
    ):
        return None, None
    return evidence, expected


def _load_bronze_lifecycle_evidence(plan_path: Path, journal_archive_root: Path) -> dict[str, Any]:
    if _has_symlink_component(plan_path) or not plan_path.is_file():
        raise ManifestLifecycleError(f"BRONZE_LIFECYCLE_PLAN_MISSING_OR_UNSAFE:{plan_path}")
    if _has_symlink_component(journal_archive_root) or not journal_archive_root.is_dir():
        raise ManifestLifecycleError(f"JOURNAL_ARCHIVE_ROOT_MISSING_OR_UNSAFE:{journal_archive_root}")
    raw = plan_path.read_bytes()
    plan = _load_object(raw, label=str(plan_path))
    if (
        plan.get("schema_version") != "bronze-lifecycle-plan@2"
        or plan.get("evidence_contract") != "bronze-prune-parity-archive@1"
    ):
        raise ManifestLifecycleError("BRONZE_LIFECYCLE_PLAN_SCHEMA_UNSUPPORTED")
    generated_at = _aware_datetime(plan.get("generated_at_utc"))
    sessions = plan.get("sessions")
    if generated_at is None or not isinstance(sessions, list):
        raise ManifestLifecycleError("BRONZE_LIFECYCLE_PLAN_INVALID")
    by_session: dict[str, dict[str, Any] | None] = {}
    for row in sessions:
        if not isinstance(row, dict) or not isinstance(row.get("session_id"), str):
            raise ManifestLifecycleError("BRONZE_LIFECYCLE_SESSION_ROW_INVALID")
        sid = row["session_id"]
        if _SESSION_ID.fullmatch(sid) is None:
            raise ManifestLifecycleError("BRONZE_LIFECYCLE_SESSION_ID_INVALID")
        if sid in by_session:
            raise ManifestLifecycleError(f"BRONZE_LIFECYCLE_DUPLICATE_SESSION:{sid}")
        by_session[sid] = None
        if row.get("action") != "DONE":
            continue
        if (
            row.get("sealed") is not True
            or row.get("bronze_rows") != 0
            or type(row.get("silver_rows")) is not int
            or row["silver_rows"] <= 0
            or row.get("offload_pruned") is not True
            or row.get("segment_files") != 0
            or row.get("archived") is not True
            or row.get("reason") != "VERIFIED_ARCHIVE_NO_ORIGINALS"
        ):
            continue
        archive_manifest_path = journal_archive_root / sid / "archive_manifest.json"
        if _has_symlink_component(archive_manifest_path) or not archive_manifest_path.is_file():
            continue
        archive_raw = archive_manifest_path.read_bytes()
        try:
            archive_manifest = _load_object(archive_raw, label=str(archive_manifest_path))
        except ValueError:
            continue
        file_count = archive_manifest.get("file_count")
        segment_count = archive_manifest.get("segment_count")
        seal_count = archive_manifest.get("seal_count")
        deleted_count = archive_manifest.get("deleted_file_count")
        archive_bytes = archive_manifest.get("archive_bytes")
        archive_digest = archive_manifest.get("archive_sha256")
        expected_receipt_sha = row.get("journal_archive_manifest_sha256")
        expected_tar_sha = row.get("journal_archive_tar_sha256")
        expected_receipt_path = row.get("journal_archive_manifest_path")
        if (
            archive_manifest.get("capture_session_id") != sid
            or archive_manifest.get("originals_deleted") is not True
            or type(file_count) is not int or file_count <= 0
            or type(segment_count) is not int or type(seal_count) is not int
            or segment_count + seal_count != file_count
            or type(deleted_count) is not int or deleted_count != file_count
            or type(archive_bytes) is not int or archive_bytes <= 0
            or not isinstance(archive_digest, str) or _SHA256.fullmatch(archive_digest) is None
            or not isinstance(expected_receipt_sha, str)
            or hashlib.sha256(archive_raw).hexdigest() != expected_receipt_sha
            or expected_tar_sha != archive_digest
            or expected_receipt_path != str(archive_manifest_path)
        ):
            continue
        parity_evidence, parity_digest = _verified_archive_parity(archive_manifest, sid)
        last_unlink = _aware_datetime(archive_manifest.get("last_unlink_at_utc"))
        if parity_evidence is None or parity_digest is None or last_unlink is None or generated_at < last_unlink:
            continue
        by_session[sid] = {
            "status": "DONE",
            "bronze_plan_sha256": hashlib.sha256(raw).hexdigest(),
            "bronze_plan_generated_at_utc": generated_at.isoformat(),
            "journal_archive_manifest_sha256": hashlib.sha256(archive_raw).hexdigest(),
            "journal_archive_manifest_path": str(archive_manifest_path),
            "parity_evidence_sha256": parity_digest,
            "parity_payload_format": parity_evidence["report"]["payload_format"],
        }
    return {
        "path": str(plan_path.resolve()),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "generated_at_utc": generated_at.isoformat(),
        "sessions": by_session,
    }


def _read_database_evidence(db_path: Path, *, include_bronze_tables: bool = True) -> dict[str, Any]:
    required = [
        ("medallion_audit", "capture_session_receipts"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
    ]
    if include_bronze_tables:
        required.extend([
            ("bronze", "ingest_batches"),
            ("bronze", "input_artifacts"),
            ("bronze", "event_variants"),
        ])
    with duckdb.connect(str(db_path), read_only=True) as conn:
        missing = [f"{schema}.{table}" for schema, table in required if not _table_exists(conn, schema, table)]
        if missing:
            return {"available": False, "missing_tables": missing}

        receipt_rows = conn.execute(
            """
            SELECT capture_session_id, ingestion_job_id, manifest_sha256,
                   segment_count, record_count
            FROM medallion_audit.capture_session_receipts
            """
        ).fetchall()
        receipts = {
            str(row[0]): {
                "ingestion_job_id": str(row[1]),
                "manifest_sha256": str(row[2]),
                "segment_count": int(row[3]),
                "record_count": int(row[4]),
            }
            for row in receipt_rows
            if row[0] is not None
        }

        job_rows = conn.execute(
            """
            WITH latest AS (
                SELECT job_id, state,
                       ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY event_index DESC) AS rn
                FROM medallion_audit.job_events
            )
            SELECT j.job_id, j.parent_job_id, j.command_name, j.scope_ref, latest.state
            FROM medallion_audit.jobs AS j
            LEFT JOIN latest ON latest.job_id = j.job_id AND latest.rn = 1
            WHERE j.command_name IN (?, ?)
            """,
            [SESSION_COMMAND, SEGMENT_COMMAND],
        ).fetchall()
        jobs = [
            {
                "job_id": str(row[0]),
                "parent_job_id": str(row[1]) if row[1] is not None else None,
                "command_name": str(row[2]),
                "scope_ref": str(row[3]),
                "state": str(row[4]) if row[4] is not None else None,
            }
            for row in job_rows
        ]
        return {"available": True, "receipts": receipts, "jobs": jobs}


def _load_parity_report(parity_root: Path, session_id: str) -> tuple[dict[str, Any] | None, str | None, str | None]:
    path = parity_root / f"{session_id}.json"
    if path.is_symlink() or not path.is_file():
        return None, None, "MISSING_PARITY_REPORT"
    try:
        raw = path.read_bytes()
        if len(raw) > 4 * 1024 * 1024:
            return None, None, "PARITY_REPORT_TOO_LARGE"
        report = _load_object(raw, label=str(path))
    except (OSError, ValueError):
        return None, None, "INVALID_PARITY_REPORT"
    if report.get("session_id") != session_id:
        return None, None, "PARITY_SESSION_MISMATCH"
    if any(report.get(flag) is not True for flag in _PARITY_FLAGS):
        return report, hashlib.sha256(raw).hexdigest(), "PARITY_NOT_PASSED"
    payload_format = report.get("payload_format")
    if not isinstance(payload_format, str) or not payload_format.strip():
        return report, hashlib.sha256(raw).hexdigest(), "PARITY_PAYLOAD_FORMAT_MISSING"
    return report, hashlib.sha256(raw).hexdigest(), None


def _inspect_acknowledgement(
    manifest_by_sha: dict[str, dict[str, Any]],
    reference: object,
) -> tuple[str | None, str | None]:
    if not isinstance(reference, dict):
        return None, "ACKNOWLEDGEMENT_REFERENCE_INVALID"
    identity = reference.get("manifest_sha256")
    filename = reference.get("file")
    if not isinstance(identity, str) or _SHA256.fullmatch(identity) is None:
        return None, "ACKNOWLEDGEMENT_HASH_INVALID"
    item = manifest_by_sha.get(identity)
    if item is None or item["kind"] != "ACKNOWLEDGEMENT":
        return identity, "ACKNOWLEDGEMENT_MANIFEST_MISSING"
    payload = item["payload"]
    if not isinstance(filename, str) or not filename.startswith("ack-") or not filename.endswith(".json"):
        return identity, "ACKNOWLEDGEMENT_FILENAME_MISMATCH"
    stored_filename = payload.get("file_name")
    if stored_filename is not None and stored_filename != filename:
        return identity, "ACKNOWLEDGEMENT_FILENAME_MISMATCH"
    if any(reference.get(field) != payload.get(field) for field in _ACK_FIELDS):
        return identity, "ACKNOWLEDGEMENT_CONTENT_MISMATCH"
    return identity, None


def _batch_evidence(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    segment_name: str,
    segment_sha256: str,
    record_count: int,
    child_job_id: str,
) -> str | None:
    batch_key = f"kite:{session_id}:{segment_name}:{segment_sha256}"
    row = conn.execute(
        """
        SELECT b.input_file_hash, b.input_events, b.inserted_variants,
               b.exact_retries, b.conflict_variants, b.job_id,
               sha256(a.artifact_bytes),
               (SELECT COUNT(*) FROM bronze.event_variants AS v
                WHERE v.capture_session_id = ? AND v.first_batch_key = b.batch_key)
        FROM bronze.ingest_batches AS b
        LEFT JOIN bronze.input_artifacts AS a ON a.artifact_hash = b.input_file_hash
        WHERE b.batch_key = ?
        """,
        [session_id, batch_key],
    ).fetchall()
    if len(row) != 1:
        return "BRONZE_BATCH_RECEIPT_MISSING_OR_AMBIGUOUS"
    (
        input_hash,
        input_events,
        inserted,
        retries,
        conflicts,
        job_id,
        artifact_hash,
        first_write_count,
    ) = row[0]
    if input_hash != segment_sha256 or artifact_hash != segment_sha256:
        return "BRONZE_INPUT_ARTIFACT_HASH_MISMATCH"
    if (
        type(input_events) is not int
        or type(inserted) is not int
        or type(retries) is not int
        or type(conflicts) is not int
        or input_events != record_count
        or inserted < 0
        or retries < 0
        or conflicts != 0
        or inserted + retries + conflicts != record_count
    ):
        return "BRONZE_BATCH_COUNTS_INVALID"
    if job_id != child_job_id:
        return "BRONZE_BATCH_JOB_MISMATCH"
    if type(first_write_count) is not int or first_write_count not in (0, inserted):
        return "BRONZE_FIRST_WRITE_COUNT_MISMATCH"
    return None


def _validate_session(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    plan_identity: str,
    plan: dict[str, Any],
    manifest_by_sha: dict[str, dict[str, Any]],
    receipts: dict[str, dict[str, Any]],
    jobs: list[dict[str, Any]],
    parity_root: Path | None,
    bronze_evidence: dict[str, Any] | None = None,
    reuse_bronze_evidence: bool = False,
) -> dict[str, Any]:
    reasons: list[str] = []
    if reuse_bronze_evidence and bronze_evidence is None:
        reasons.append("BRONZE_LIFECYCLE_NOT_DONE_OR_ARCHIVE_RECEIPT_INVALID")
    receipt = receipts.get(session_id)
    if receipt is None:
        reasons.append("DURABLE_SESSION_RECEIPT_MISSING")
    elif receipt["manifest_sha256"] != plan_identity:
        reasons.append("SESSION_RECEIPT_PLAN_HASH_MISMATCH")

    parent_job_id = receipt["ingestion_job_id"] if receipt is not None else None
    parent_matches = [
        job
        for job in jobs
        if job["job_id"] == parent_job_id
        and job["command_name"] == SESSION_COMMAND
        and job["scope_ref"] == f"sha256:{plan_identity}"
    ]
    if len(parent_matches) != 1 or parent_matches[0]["state"] != "SUCCEEDED":
        reasons.append("SESSION_AUDIT_JOB_NOT_SUCCEEDED_OR_MISMATCHED")

    segments = plan.get("segments")
    acknowledgements = plan.get("acknowledgements", [])
    if not isinstance(segments, list) or not segments:
        reasons.append("SESSION_SEGMENT_LIST_INVALID")
        segments = []
    if not isinstance(acknowledgements, list):
        reasons.append("SESSION_ACKNOWLEDGEMENT_LIST_INVALID")
        acknowledgements = []

    valid_segments: list[dict[str, Any]] = []
    segment_manifest_hashes: list[str] = []
    seen_names: set[str] = set()
    for segment in segments:
        if not isinstance(segment, dict):
            reasons.append("SESSION_SEGMENT_REFERENCE_INVALID")
            continue
        name = segment.get("file")
        source_hash = segment.get("sha256")
        records = segment.get("records")
        if (
            not isinstance(name, str)
            or _SEGMENT_NAME.fullmatch(name) is None
            or name in seen_names
            or not isinstance(source_hash, str)
            or _SHA256.fullmatch(source_hash) is None
            or type(records) is not int
            or records < 1
        ):
            reasons.append("SESSION_SEGMENT_REFERENCE_INVALID")
            continue
        seen_names.add(name)
        raw_plan = orjson.dumps(
            {"session_id": session_id, "segment": name, "sha256": source_hash},
            option=orjson.OPT_SORT_KEYS,
        )
        segment_plan_identity = hashlib.sha256(raw_plan).hexdigest()
        segment_manifest_hashes.append(segment_plan_identity)
        manifest_item = manifest_by_sha.get(segment_plan_identity)
        if (
            manifest_item is None
            or manifest_item["kind"] != "SEGMENT_PLAN"
            or manifest_item["_raw"] != raw_plan
        ):
            reasons.append("SEGMENT_PLAN_MANIFEST_MISSING_OR_MISMATCHED")
            continue

        child_matches = [
            job
            for job in jobs
            if job["parent_job_id"] == parent_job_id
            and job["command_name"] == SEGMENT_COMMAND
            and job["scope_ref"] == f"sha256:{segment_plan_identity}"
        ]
        if len(child_matches) != 1 or child_matches[0]["state"] != "SUCCEEDED":
            reasons.append("SEGMENT_AUDIT_JOB_NOT_SUCCEEDED_OR_MISMATCHED")
            continue
        if reuse_bronze_evidence:
            if bronze_evidence is not None:
                valid_segments.append(segment)
            continue
        batch_reason = _batch_evidence(
            conn,
            session_id=session_id,
            segment_name=name,
            segment_sha256=source_hash,
            record_count=records,
            child_job_id=child_matches[0]["job_id"],
        )
        if batch_reason is not None:
            reasons.append(batch_reason)
            continue
        valid_segments.append(segment)

    total_records = sum(int(item["records"]) for item in valid_segments)
    if receipt is not None:
        if receipt["segment_count"] != len(segments):
            reasons.append("SESSION_RECEIPT_SEGMENT_COUNT_MISMATCH")
        if receipt["record_count"] != sum(
            int(item["records"]) for item in segments if isinstance(item, dict) and type(item.get("records")) is int
        ):
            reasons.append("SESSION_RECEIPT_RECORD_COUNT_MISMATCH")

    ack_manifest_hashes: list[str] = []
    for reference in acknowledgements:
        identity, reason = _inspect_acknowledgement(manifest_by_sha, reference)
        if identity is not None:
            ack_manifest_hashes.append(identity)
        if reason is not None:
            reasons.append(reason)

    if reuse_bronze_evidence:
        parity_report = None
        parity_sha256 = bronze_evidence.get("parity_evidence_sha256") if bronze_evidence else None
        parity_reason = None
    else:
        if parity_root is None:
            parity_report, parity_sha256, parity_reason = None, None, "PARITY_REPORT_ROOT_MISSING"
        else:
            parity_report, parity_sha256, parity_reason = _load_parity_report(parity_root, session_id)
    if parity_reason is not None:
        reasons.append(parity_reason)

    return {
        "session_id": session_id,
        "status": "READY_TO_ARCHIVE" if not reasons and len(valid_segments) == len(segments) else "BLOCKED",
        "reason_codes": sorted(set(reasons)),
        "ingestion_job_id": parent_job_id,
        "session_plan_sha256": plan_identity,
        "segment_count": len(segments),
        "verified_segment_count": len(valid_segments),
        "acknowledgement_count": len(acknowledgements),
        "record_count": total_records if len(valid_segments) == len(segments) else None,
        "parity_report_sha256": parity_sha256,
        "parity_payload_format": (
            bronze_evidence.get("parity_payload_format") if bronze_evidence else
            (parity_report.get("payload_format") if parity_report else None)
        ),
        "bronze_plan_sha256": bronze_evidence.get("bronze_plan_sha256") if bronze_evidence else None,
        "bronze_plan_generated_at_utc": bronze_evidence.get("bronze_plan_generated_at_utc") if bronze_evidence else None,
        "journal_archive_manifest_sha256": bronze_evidence.get("journal_archive_manifest_sha256") if bronze_evidence else None,
        "referenced_manifest_sha256": sorted(set([plan_identity, *segment_manifest_hashes, *ack_manifest_hashes])),
    }


def _archive_compressed_manifest(
    archive_root: Path, identity: str, raw: bytes
) -> tuple[Path, str, int, float]:
    if hashlib.sha256(raw).hexdigest() != identity:
        raise ValueError("SOURCE_CONTENT_ADDRESS_MISMATCH")
    archive_root.mkdir(parents=True, exist_ok=True)
    target = archive_root / f"{identity}.json.gz"
    if _has_symlink_component(target):
        raise ValueError("ARCHIVE_TARGET_IS_SYMLINK")
    compressed = gzip.compress(raw, compresslevel=6, mtime=0)
    descriptor, temporary_name = tempfile.mkstemp(prefix=".manifest-", dir=archive_root)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(compressed)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            pass
    finally:
        temporary.unlink(missing_ok=True)
    if _has_symlink_component(target) or not target.is_file():
        raise ValueError("ARCHIVE_TARGET_MISSING_OR_UNSAFE")
    stored = target.read_bytes()
    try:
        restored = gzip.decompress(stored)
    except (OSError, EOFError, zlib.error) as exc:
        raise ValueError("ARCHIVE_GZIP_READBACK_FAILED") from exc
    if restored != raw or hashlib.sha256(restored).hexdigest() != identity:
        raise ValueError("ARCHIVE_READBACK_MISMATCH")
    archive_digest = hashlib.sha256(stored).hexdigest()
    compression_ratio = (len(raw) / len(stored)) if stored else 0.0
    return target, archive_digest, len(stored), round(compression_ratio, 4)

def plan_manifest_lifecycle(
    *,
    db_path: Path,
    manifest_root: Path,
    parity_report_root: Path | None = None,
    archive_root: Path | None = None,
    archive_verified: bool = False,
    bronze_lifecycle_plan_path: Path | None = None,
    journal_archive_root: Path | None = None,
) -> dict[str, Any]:
    """Build a read-only plan, optionally copying only receipt- and parity-verified manifests."""
    if not db_path.is_file() or _has_symlink_component(db_path):
        raise ManifestLifecycleError(f"MEDALLION_DATABASE_MISSING_OR_UNSAFE:{db_path}")
    resolved_manifest_root = _resolved_directory(manifest_root, must_exist=True)
    resolved_parity_root = (
        _resolved_directory(parity_report_root, must_exist=False)
        if parity_report_root is not None else None
    )
    bronze_snapshot = None
    resolved_journal_archive_root: Path | None = None
    if bronze_lifecycle_plan_path is not None:
        if journal_archive_root is None:
            raise ManifestLifecycleError("JOURNAL_ARCHIVE_ROOT_REQUIRED_WITH_BRONZE_PLAN")
        resolved_journal_archive_root = _resolved_directory(journal_archive_root, must_exist=True)
        _assert_disjoint(
            resolved_manifest_root, resolved_journal_archive_root, label="manifest/journal-archive"
        )
        if (
            resolved_journal_archive_root == db_path.resolve()
            or db_path.resolve() in resolved_journal_archive_root.parents
            or resolved_journal_archive_root in db_path.resolve().parents
        ):
            raise ManifestLifecycleError("JOURNAL_ARCHIVE_MUST_NOT_OVERLAP_MEDALLION_DATABASE")
        bronze_snapshot = _load_bronze_lifecycle_evidence(
            bronze_lifecycle_plan_path, resolved_journal_archive_root
        )
    elif parity_report_root is None:
        raise ManifestLifecycleError("PARITY_REPORT_ROOT_REQUIRED_WITHOUT_BRONZE_PLAN")
    resolved_archive_root: Path | None = None
    if archive_verified:
        if archive_root is None:
            raise ManifestLifecycleError("ARCHIVE_ROOT_REQUIRED")
        resolved_archive_root = _resolved_directory(archive_root, must_exist=False)
        _assert_disjoint(resolved_manifest_root, resolved_archive_root, label="manifest/archive")
        if resolved_journal_archive_root is not None:
            _assert_disjoint(
                resolved_archive_root, resolved_journal_archive_root, label="manifest-archive/journal-archive"
            )
        if (
            resolved_archive_root == db_path.resolve()
            or db_path.resolve() in resolved_archive_root.parents
            or resolved_archive_root in db_path.resolve().parents
        ):
            raise ManifestLifecycleError("ARCHIVE_MUST_NOT_OVERLAP_MEDALLION_DATABASE")

    if resolved_parity_root is not None:
        _assert_disjoint(resolved_manifest_root, resolved_parity_root, label="manifest/parity")
        if resolved_archive_root is not None:
            _assert_disjoint(resolved_archive_root, resolved_parity_root, label="archive/parity")

    manifest_items: list[dict[str, Any]] = []
    for path in sorted(resolved_manifest_root.rglob("*")):
        if path.is_symlink():
            raise ManifestLifecycleError(f"MANIFEST_ROOT_CONTAINS_SYMLINK:{path}")
        if not path.is_file():
            continue
        relative_path = path.relative_to(resolved_manifest_root).as_posix()
        item: dict[str, Any] = {
            "relative_path": relative_path,
            "file_name": path.name,
            "size_bytes": path.stat().st_size,
            "manifest_sha256": None,
            "kind": "UNKNOWN",
            "action": "BLOCKED",
            "reason_codes": [],
            "sessions": [],
        }
        if path.suffix.lower() != ".json":
            item["reason_codes"] = ["UNSUPPORTED_NON_JSON_ENTRY"]
            manifest_items.append(item)
            continue
        raw = path.read_bytes()
        identity = hashlib.sha256(raw).hexdigest()
        item["manifest_sha256"] = identity
        if path.stem != identity:
            item["reason_codes"] = ["CONTENT_ADDRESS_FILENAME_MISMATCH"]
            manifest_items.append(item)
            continue
        try:
            payload = _load_object(raw, label=str(path))
        except ValueError as exc:
            item["reason_codes"] = [str(exc).split(":", 1)[0]]
            manifest_items.append(item)
            continue
        kind = _classify(payload)
        item["kind"] = kind
        item["_raw"] = raw
        item["_payload"] = payload
        manifest_items.append(item)

    by_sha: dict[str, dict[str, Any]] = {}
    for item in manifest_items:
        identity = item.get("manifest_sha256")
        if isinstance(identity, str):
            if identity in by_sha:
                item["reason_codes"] = ["DUPLICATE_CONTENT_ADDRESS"]
                item["action"] = "BLOCKED"
            else:
                by_sha[identity] = item

    database_evidence = _read_database_evidence(db_path, include_bronze_tables=bronze_snapshot is None)
    sessions: list[dict[str, Any]] = []
    manifest_owners: dict[str, list[str]] = {}
    if not database_evidence["available"]:
        for item in manifest_items:
            if not item["reason_codes"]:
                item["reason_codes"] = ["RECEIPT_SCHEMA_UNAVAILABLE"]
    else:
        receipts = database_evidence["receipts"]
        jobs = database_evidence["jobs"]
        with duckdb.connect(str(db_path), read_only=True) as conn:
            session_plans = [
                (identity, item)
                for identity, item in by_sha.items()
                if item["kind"] == "SESSION_PLAN" and not item["reason_codes"]
            ]
            plan_sessions: set[str] = set()
            for identity, item in session_plans:
                payload = item["_payload"]
                session_id = payload.get("session_id")
                if not isinstance(session_id, str) or _SESSION_ID.fullmatch(session_id) is None:
                    item["reason_codes"] = ["SESSION_ID_INVALID"]
                    continue
                plan_sessions.add(session_id)
                result = _validate_session(
                    conn,
                    session_id=session_id,
                    plan_identity=identity,
                    plan=payload,
                    manifest_by_sha=by_sha,
                    receipts=receipts,
                    jobs=jobs,
                    parity_root=resolved_parity_root,
                    bronze_evidence=(
                        bronze_snapshot["sessions"].get(session_id) if bronze_snapshot is not None else None
                    ),
                    reuse_bronze_evidence=bronze_snapshot is not None,
                )
                sessions.append(result)
                for referenced_hash in result["referenced_manifest_sha256"]:
                    manifest_owners.setdefault(referenced_hash, []).append(session_id)

            for session_id in sorted(set(receipts) - plan_sessions):
                sessions.append(
                    {
                        "session_id": session_id,
                        "status": "BLOCKED",
                        "reason_codes": ["SESSION_PLAN_MANIFEST_MISSING"],
                        "ingestion_job_id": receipts[session_id]["ingestion_job_id"],
                        "session_plan_sha256": receipts[session_id]["manifest_sha256"],
                        "segment_count": receipts[session_id]["segment_count"],
                        "verified_segment_count": 0,
                        "acknowledgement_count": 0,
                        "record_count": None,
                        "parity_report_sha256": None,
                        "parity_payload_format": None,
                        "referenced_manifest_sha256": [receipts[session_id]["manifest_sha256"]],
                    }
                )

            session_status = {row["session_id"]: row["status"] for row in sessions}
            for identity, item in by_sha.items():
                if item["reason_codes"]:
                    continue
                owners = manifest_owners.get(identity, [])
                if not owners:
                    item["reason_codes"] = ["UNREFERENCED_MANIFEST"]
                    continue
                item["sessions"] = sorted(set(owners))
                if any(session_status.get(owner) != "READY_TO_ARCHIVE" for owner in owners):
                    item["reason_codes"] = ["SESSION_DEPENDENCY_NOT_READY"]
                elif item["kind"] == "UNKNOWN":
                    item["reason_codes"] = ["UNSUPPORTED_MANIFEST_KIND"]
                else:
                    item["action"] = "READY_TO_ARCHIVE"

    if not database_evidence["available"]:
        sessions = [
            {
                "session_id": item["_payload"].get("session_id"),
                "status": "BLOCKED",
                "reason_codes": ["RECEIPT_SCHEMA_UNAVAILABLE"],
                "session_plan_sha256": identity,
                "referenced_manifest_sha256": [identity],
            }
            for identity, item in by_sha.items()
            if item["kind"] == "SESSION_PLAN" and "_payload" in item
        ]

    archived_count = 0
    archive_errors: list[str] = []
    if archive_verified and resolved_archive_root is not None:
        for item in manifest_items:
            if item["action"] != "READY_TO_ARCHIVE":
                continue
            identity = item["manifest_sha256"]
            source_path = resolved_manifest_root / item["relative_path"]
            try:
                raw = source_path.read_bytes()
                if hashlib.sha256(raw).hexdigest() != identity:
                    raise ValueError("SOURCE_CHANGED_AFTER_PLAN")
                archived_path, archive_sha256, archive_bytes, ratio = _archive_compressed_manifest(
                    resolved_archive_root, identity, raw
                )
                item["archive_path"] = str(archived_path)
                item["archive_format"] = "gzip"
                item["archive_sha256"] = archive_sha256
                item["archive_bytes"] = archive_bytes
                item["compression_ratio"] = ratio
                item["source_bytes"] = len(raw)
                item["action"] = "ARCHIVED_VERIFIED"
                item["reason_codes"] = []
                archived_count += 1
            except (OSError, RuntimeError, ValueError) as exc:
                item["action"] = "BLOCKED"
                item["reason_codes"] = ["ARCHIVE_WRITE_OR_VERIFY_FAILED", type(exc).__name__]
                archive_errors.append(f"{identity}:{type(exc).__name__}")

    for item in manifest_items:
        item.pop("_raw", None)
        item.pop("_payload", None)

    blocked_manifests = sum(1 for item in manifest_items if item["action"] == "BLOCKED")
    ready = sum(1 for item in manifest_items if item["action"] == "READY_TO_ARCHIVE")
    archived = sum(1 for item in manifest_items if item["action"] == "ARCHIVED_VERIFIED")
    return {
        "schema_version": "manifest-lifecycle-plan@1",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "database_path": str(db_path.resolve()),
        "manifest_root": str(resolved_manifest_root),
        "parity_report_root": str(resolved_parity_root) if resolved_parity_root is not None else None,
        "bronze_lifecycle_plan": bronze_snapshot["path"] if bronze_snapshot is not None else None,
        "bronze_lifecycle_plan_sha256": bronze_snapshot["sha256"] if bronze_snapshot is not None else None,
        "bronze_lifecycle_plan_generated_at_utc": bronze_snapshot["generated_at_utc"] if bronze_snapshot is not None else None,
        "journal_archive_root": (
            str(resolved_journal_archive_root) if resolved_journal_archive_root is not None else None
        ),
        "archive_root": str(resolved_archive_root) if resolved_archive_root is not None else None,
        "archive_requested": archive_verified,
        "local_pruning_authorized": False,
        "canonical_manifests_retained": True,
        "database_evidence_available": database_evidence["available"],
        "missing_database_tables": database_evidence.get("missing_tables", []),
        "sessions": sorted(sessions, key=lambda row: str(row.get("session_id", ""))),
        "manifests": manifest_items,
        "summary": {
            "manifest_count": len(manifest_items),
            "ready_to_archive_count": ready,
            "archived_verified_count": archived,
            "blocked_manifest_count": blocked_manifests,
            "blocked_session_count": sum(1 for row in sessions if row["status"] != "READY_TO_ARCHIVE"),
            "archive_source_bytes": sum(
                int(item.get("source_bytes", 0)) for item in manifest_items
            ),
            "archive_compressed_bytes": sum(
                int(item.get("archive_bytes", 0)) for item in manifest_items
            ),
            "archive_errors": archive_errors,
        },
    }

"""Unified, fail-closed diagnostics and recovery for Medallion capture journals.

This module does not rewrite event payloads, trim acknowledgements, mark capture
jobs SUCCEEDED, or delete non-empty journal directories. The only automatic
session repair is a verified FAILED/CLOSED -> INTERRUPTED status correction
after the complete sealed-segment and acknowledgement contract passes.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import tarfile
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze_parquet_offload import (
    medallion_store_owner_lock,
    verify_archive_manifest,
)
from nse_quant.data_platform.capture_bronze_reconciliation import reconcile_capture_session
from nse_quant.data_platform.capture_health import CaptureHealth, inspect_capture
from nse_quant.data_platform.json_codec import canonical_hash_bytes, dumps_pretty, loads, sha256_hex
from nse_quant.data_platform.native_kite_capture import CaptureFailure, VerifiedSegment, verify_sealed_session

_CAPTURE_COMMANDS = {
    "capture.kite_raw@1",
    "capture.kite_decoded_ticks@1",
    "capture.kite_source_observations@1",
}
_SESSION_INGEST_COMMAND = "medallion.ingest_kite_session@1"
_TERMINAL_AUDIT_STATES = {"SUCCEEDED", "FAILED", "CANCELLED"}
_NONTERMINAL_AUDIT_STATES = {"PLANNED", "RUNNING"}
_AUDIT_TRANSITIONS = {
    "PLANNED": {"RUNNING", "CANCELLED", "FAILED"},
    "RUNNING": {"STAGED", "SUCCEEDED", "CANCELLED", "FAILED"},
    "STAGED": {"VALIDATED", "CANCELLED", "FAILED"},
    "VALIDATED": {"PUBLISHED", "CANCELLED", "FAILED"},
    "PUBLISHED": {"SUCCEEDED", "FAILED"},
    "SUCCEEDED": set(),
    "FAILED": set(),
    "CANCELLED": set(),
}
_METADATA_LIMIT = 1_048_576
_REPORT_VERSION = "journal-recovery-report@1"
_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_MAX_ARCHIVE_MEMBERS = 8192
_MAX_SEGMENT_BYTES = 8_388_608
_MAX_SEAL_BYTES = 1_048_576
_MAX_ARCHIVE_UNCOMPRESSED_BYTES = 1_073_741_824
_MAX_ARCHIVE_BYTES = 1_073_741_824


class JournalRecoveryError(RuntimeError):
    """Raised when a requested recovery operation cannot be safely applied."""


def _aware(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _read_object(path: Path, *, max_bytes: int = _METADATA_LIMIT) -> tuple[dict[str, Any] | None, str | None]:
    if path.is_symlink():
        return None, "SYMLINK"
    try:
        if not path.is_file():
            return None, "MISSING"
        if path.stat().st_size > max_bytes:
            return None, "SIZE_LIMIT"
        value = loads(path.read_bytes())
    except (OSError, ValueError, TypeError):
        return None, "INVALID_OR_UNREADABLE"
    if not isinstance(value, dict):
        return None, "OBJECT_REQUIRED"
    return value, None


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _has_symlink_component(path: Path) -> bool:
    current = path.expanduser().absolute()
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


def _fsync_directory(path: Path) -> None:
    try:
        directory_fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError:
        # Windows may not allow directory handles to be fsynced.
        pass


def _atomic_write(path: Path, raw: bytes, *, replace: bool) -> None:
    path = path.expanduser().absolute()
    if _has_symlink_component(path):
        raise JournalRecoveryError(f"OUTPUT_PATH_CONTAINS_SYMLINK:{path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    if _has_symlink_component(path.parent):
        raise JournalRecoveryError(f"OUTPUT_PARENT_CONTAINS_SYMLINK:{path.parent}")
    temporary = path.parent / f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp"
    try:
        with temporary.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            # A same-directory hard-link publishes the name atomically without
            # replacing a concurrently-created recovery receipt/backup.
            os.link(temporary, path)
        _fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _canonical_json(value: object) -> bytes:
    return canonical_hash_bytes(value) + b"\n"


def _safe_session_directory(path: Path) -> bool:
    return path.is_dir() and not _has_symlink_component(path) and _SESSION_ID_RE.fullmatch(path.name) is not None


def _safe_session_child(journals_root: Path, session_id: str) -> Path:
    if _SESSION_ID_RE.fullmatch(session_id) is None:
        raise JournalRecoveryError("INVALID_SESSION_ID")
    root = journals_root.expanduser()
    if _has_symlink_component(root) or not root.is_dir():
        raise JournalRecoveryError(f"JOURNAL_ROOT_MISSING_OR_UNSAFE:{root}")
    target = root / session_id
    if _has_symlink_component(target) or not target.is_dir():
        raise JournalRecoveryError(f"SESSION_DIRECTORY_MISSING_OR_UNSAFE:{session_id}")
    if target.resolve().parent != root.resolve():
        raise JournalRecoveryError("SESSION_DIRECTORY_ESCAPES_JOURNAL_ROOT")
    return target


def _file_inventory_fingerprint(
    session_dir: Path,
    *,
    verified_segments: tuple[VerifiedSegment, ...] = (),
) -> str:
    """Fingerprint all session files without redundantly rehashing verified JSONL."""
    verified_by_path = {item.path.resolve(): item.sha256 for item in verified_segments}
    rows: list[dict[str, object]] = []
    for path in sorted(session_dir.rglob("*"), key=lambda item: item.relative_to(session_dir).as_posix()):
        relative = path.relative_to(session_dir).as_posix()
        if path.is_symlink():
            raise JournalRecoveryError(f"SOURCE_CONTAINS_SYMLINK:{relative}")
        before = path.stat()
        row: dict[str, object] = {
            "path": relative,
            "kind": "DIRECTORY" if path.is_dir() else "FILE",
            "bytes": before.st_size,
            "mtime_ns": before.st_mtime_ns,
        }
        if path.is_file():
            if path.resolve() in verified_by_path:
                row["sha256"] = verified_by_path[path.resolve()]
            elif path.name not in {"audit.duckdb", "audit.failed.bak.duckdb"}:
                row["sha256"] = _sha256_path(path)
            after = path.stat()
            if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                raise JournalRecoveryError(f"SOURCE_CHANGED_DURING_INVENTORY:{relative}")
        rows.append(row)
    return sha256_hex(canonical_hash_bytes(rows))


def _validate_stale_after_minutes(value: int) -> None:
    if type(value) is not int or not 0 <= value <= 100_000:
        raise JournalRecoveryError("STALE_AFTER_MINUTES_OUT_OF_RANGE")


def _audit_database_snapshot(audit_path: Path, job_id: str | None) -> dict[str, Any]:
    if audit_path.is_symlink() or not audit_path.is_file():
        return {"status": "MISSING_OR_UNSAFE", "job_id": job_id, "events": []}
    try:
        with duckdb.connect(str(audit_path), read_only=True) as conn:
            tables = {
                str(row[0])
                for row in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema='medallion_audit'"
                ).fetchall()
            }
            if not {"jobs", "job_events"}.issubset(tables):
                return {"status": "AUDIT_SCHEMA_MISSING", "job_id": job_id, "events": []}
            if job_id is None:
                jobs = conn.execute(
                    """
                    SELECT job_id, command_name, created_at
                    FROM medallion_audit.jobs
                    WHERE command_name IN (?, ?, ?)
                    ORDER BY created_at DESC
                    """,
                    sorted(_CAPTURE_COMMANDS),
                ).fetchall()
                if len(jobs) != 1:
                    return {
                        "status": "CAPTURE_JOB_MISSING_OR_AMBIGUOUS",
                        "candidate_jobs": [
                            {"job_id": str(row[0]), "command_name": str(row[1])} for row in jobs
                        ],
                        "events": [],
                    }
                job_id = str(jobs[0][0])
            job = conn.execute(
                """
                SELECT command_name, created_at
                FROM medallion_audit.jobs
                WHERE job_id=?
                """,
                [job_id],
            ).fetchone()
            if job is None:
                return {"status": "CAPTURE_JOB_NOT_FOUND", "job_id": job_id, "events": []}
            events = conn.execute(
                """
                SELECT event_index, state, recorded_at, reason_code
                FROM medallion_audit.job_events
                WHERE job_id=?
                ORDER BY event_index
                """,
                [job_id],
            ).fetchall()
    except duckdb.Error as exc:
        return {
            "status": "AUDIT_BUSY_OR_UNREADABLE",
            "job_id": job_id,
            "error_type": type(exc).__name__,
            "events": [],
        }

    command_name = str(job[0])
    event_rows = [
        {
            "event_index": int(row[0]),
            "state": str(row[1]),
            "recorded_at": _aware(row[2]).isoformat() if _aware(row[2]) else None,
            "reason_code": str(row[3]) if row[3] is not None else None,
        }
        for row in events
    ]
    event_indices = [row["event_index"] for row in event_rows]
    state_history = [row["state"] for row in event_rows]
    contiguous = event_indices == list(range(1, len(event_indices) + 1))
    timestamp_values = [_aware(row[2]) for row in events]
    timestamps_ordered = (
        bool(timestamp_values)
        and all(value is not None for value in timestamp_values)
        and all(
            before is not None and after is not None and before <= after
            for before, after in zip(timestamp_values, timestamp_values[1:])
        )
    )
    transitions_valid = bool(state_history) and state_history[0] == "PLANNED"
    for previous, current in zip(state_history, state_history[1:]):
        if current not in _AUDIT_TRANSITIONS.get(previous, set()):
            transitions_valid = False
            break
    valid_reason_codes = all(
        row["reason_code"] is None
        or (
            isinstance(row["reason_code"], str)
            and 0 < len(row["reason_code"]) <= 64
            and all(character in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for character in row["reason_code"])
        )
        for row in event_rows
    )
    valid_history = (
        command_name in _CAPTURE_COMMANDS
        and bool(event_rows)
        and contiguous
        and timestamps_ordered
        and transitions_valid
        and valid_reason_codes
    )
    return {
        "status": "VALID" if valid_history else "INVALID_HISTORY_OR_COMMAND",
        "job_id": job_id,
        "command_name": command_name,
        "created_at": _aware(job[1]).isoformat() if _aware(job[1]) else None,
        "events": event_rows,
        "event_count": len(event_rows),
        "history": state_history,
        "latest_state": state_history[-1] if state_history else None,
        "latest_reason_code": event_rows[-1]["reason_code"] if event_rows else None,
        "last_recorded_at": event_rows[-1]["recorded_at"] if event_rows else None,
        "history_valid": valid_history,
    }


def _session_audit(session_dir: Path, final: dict[str, Any] | None) -> dict[str, Any]:
    job_id_value = final.get("audit_job_id") if isinstance(final, dict) else None
    job_id = job_id_value if isinstance(job_id_value, str) and job_id_value.strip() else None
    current = _audit_database_snapshot(session_dir / "audit.duckdb", job_id)
    backup_path = session_dir / "audit.failed.bak.duckdb"
    if backup_path.is_symlink():
        current["legacy_audit_backup_mismatch"] = True
        current["legacy_backup_status"] = "SYMLINK"
    elif backup_path.exists():
        backup = _audit_database_snapshot(backup_path, job_id)
        if backup.get("status") != "VALID":
            current["legacy_audit_backup_mismatch"] = True
            current["legacy_backup_status"] = backup.get("status")
        elif (
            current.get("status") != "VALID"
            or backup.get("command_name") != current.get("command_name")
            or backup.get("events") != current.get("events")
        ):
            current["legacy_audit_backup_mismatch"] = True
            current["legacy_backup_state"] = backup.get("latest_state")
    current["legacy_audit_backup_mismatch"] = bool(current.get("legacy_audit_backup_mismatch", False))
    return current


def _inspect_medallion(
    db_path: Path | None,
    session_id: str,
    *,
    deep: bool,
    session_dir: Path,
    manifest_root: Path | None,
    final_status: str | None,
) -> dict[str, Any]:
    if db_path is None:
        return {"status": "NOT_CONFIGURED", "decision_eligibility_asserted": False}
    if _has_symlink_component(db_path) or not db_path.is_file():
        return {"status": "DATABASE_MISSING_OR_UNSAFE", "decision_eligibility_asserted": False}
    try:
        with duckdb.connect(str(db_path), read_only=True) as conn:
            tables = {
                (str(row[0]), str(row[1]))
                for row in conn.execute(
                    """
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_schema IN ('medallion_audit', 'bronze', 'silver')
                    """
                ).fetchall()
            }
            required = {
                ("medallion_audit", "capture_session_receipts"),
                ("medallion_audit", "jobs"),
                ("medallion_audit", "job_events"),
                ("bronze", "ingest_batches"),
                ("bronze", "input_artifacts"),
                ("bronze", "event_variants"),
            }
            missing_tables = sorted(f"{schema}.{table}" for schema, table in required - tables)
            if missing_tables:
                return {
                    "status": "SCHEMA_INCOMPLETE",
                    "missing_tables": missing_tables,
                    "decision_eligibility_asserted": False,
                }
            receipts = conn.execute(
                """
                SELECT ingestion_job_id, manifest_sha256, segment_count, record_count
                FROM medallion_audit.capture_session_receipts
                WHERE capture_session_id=?
                """,
                [session_id],
            ).fetchall()
            batch_rows = conn.execute(
                """
                SELECT batch_key, input_file_hash, input_events, inserted_variants,
                       exact_retries, conflict_variants, job_id
                FROM bronze.ingest_batches
                WHERE starts_with(batch_key, ?)
                ORDER BY batch_key
                """,
                [f"kite:{session_id}:"],
            ).fetchall()
            artifact_count = 0
            if batch_rows:
                hashes = list({str(row[1]) for row in batch_rows if row[1] is not None})
                if hashes:
                    artifact_count = int(
                        conn.execute(
                            "SELECT count(*) FROM bronze.input_artifacts WHERE artifact_hash IN (SELECT unnest(?))",
                            [hashes],
                        ).fetchone()[0]
                    )
            receipt_count = len(receipts)
            batch_conflicts = sum(int(row[5] or 0) for row in batch_rows)
            batch_events = sum(int(row[2] or 0) for row in batch_rows)
            batch_inserted = sum(int(row[3] or 0) for row in batch_rows)
            batch_retries = sum(int(row[4] or 0) for row in batch_rows)
            basic: dict[str, Any] = {
                "status": "NO_SESSION_RECEIPT" if receipt_count == 0 else "SESSION_RECEIPT_PRESENT",
                "session_receipt_count": receipt_count,
                "session_receipt": (
                    {
                        "ingestion_job_id": str(receipts[0][0]),
                        "manifest_sha256": str(receipts[0][1]),
                        "segment_count": int(receipts[0][2]),
                        "record_count": int(receipts[0][3]),
                    }
                    if receipt_count == 1 else None
                ),
                "batch_count": len(batch_rows),
                "batch_input_events": batch_events,
                "batch_inserted_variants": batch_inserted,
                "batch_exact_retries": batch_retries,
                "batch_conflicts": batch_conflicts,
                "input_artifact_count": artifact_count,
                "partial_ingestion_detected": receipt_count == 0 and bool(batch_rows),
                "decision_eligibility_asserted": False,
            }
    except duckdb.Error as exc:
        return {
            "status": "DATABASE_BUSY_OR_UNREADABLE",
            "error_type": type(exc).__name__,
            "decision_eligibility_asserted": False,
        }

    if deep and final_status in {"CLOSED", "INTERRUPTED"} and manifest_root is not None:
        try:
            reconciliation = reconcile_capture_session(
                session_dir=session_dir,
                medallion_db=db_path,
                acknowledgement_manifest_root=manifest_root,
                allow_interrupted_recovery=(final_status == "INTERRUPTED"),
            )
        except Exception as exc:  # report unexpected domain/schema errors without hiding them
            reconciliation = {
                "status": "RECONCILIATION_ERROR",
                "error_type": type(exc).__name__,
                "reason": str(exc)[:512],
                "decision_eligibility_asserted": False,
            }
        basic["reconciliation"] = reconciliation
        if reconciliation.get("status") == "PASS":
            basic["status"] = "INGESTED_AND_RECONCILED"
        else:
            basic["status"] = "INGESTED_BUT_NOT_RECONCILED" if receipt_count else "NOT_INGESTED"
    return basic


def assess_session(
    session_dir: Path,
    *,
    medallion_db: Path | None = None,
    manifest_root: Path | None = None,
    deep: bool = False,
    stale_after_minutes: int = 30,
) -> dict[str, Any]:
    """Read-only assessment of journal, capture audit, Bronze receipts and optional Silver parity."""
    _validate_stale_after_minutes(stale_after_minutes)
    if not _safe_session_directory(session_dir):
        return {
            "session_id": session_dir.name,
            "status": "BLOCKED",
            "action": "BLOCKED_UNSAFE_SESSION_DIRECTORY",
            "issues": ["SESSION_DIRECTORY_MISSING_OR_SYMLINK"],
            "decision_eligibility_asserted": False,
        }
    issues: list[str] = []
    start, start_error = _read_object(session_dir / "session_start.json")
    final, final_error = _read_object(session_dir / "session_final.json")
    if start_error:
        issues.append(f"SESSION_START_{start_error}")
    if final_error:
        issues.append(f"SESSION_FINAL_{final_error}")
    session_id = None
    if start is not None:
        candidate = start.get("capture_session_id")
        if isinstance(candidate, str) and candidate.strip():
            session_id = candidate
        else:
            issues.append("SESSION_START_IDENTITY_INVALID")
    if session_id is not None and session_id != session_dir.name:
        issues.append("SESSION_DIRECTORY_IDENTITY_MISMATCH")
    final_status_value = final.get("status") if final else None
    final_status = str(final_status_value) if isinstance(final_status_value, str) else None
    if final_status not in {"CLOSED", "INTERRUPTED", "FAILED"}:
        issues.append("SESSION_NOT_FINALIZED_OR_UNSUPPORTED_STATUS")

    manifest_root_ready = (
        manifest_root is not None
        and not _has_symlink_component(manifest_root)
        and manifest_root.is_dir()
    )
    if not manifest_root_ready:
        issues.append("ACKNOWLEDGEMENT_MANIFEST_ROOT_MISSING_OR_UNSAFE")
    try:
        health: CaptureHealth | None = inspect_capture(session_dir)
        issues.extend(health.issues)
    except Exception as exc:
        health = None
        issues.append(f"CAPTURE_HEALTH_ERROR:{type(exc).__name__}")

    audit = _session_audit(session_dir, final)
    if audit.get("status") != "VALID":
        issues.append(f"CAPTURE_AUDIT_{audit.get('status')}")
    if audit.get("legacy_audit_backup_mismatch"):
        issues.append("LEGACY_AUDIT_SUCCESS_REWRITE_DETECTED")

    segments: tuple[VerifiedSegment, ...] = ()
    sealed_verification: dict[str, Any] = {
        "status": "NOT_ATTEMPTED",
        "segment_count": 0,
        "record_count": 0,
    }
    if manifest_root_ready and final is not None and final_status in {"CLOSED", "INTERRUPTED", "FAILED"}:
        try:
            segments = verify_sealed_session(
                session_dir,
                acknowledgement_manifest_root=manifest_root,
                allow_failed_status=True,
            )
            sealed_verification = {
                "status": "PASS",
                "segment_count": len(segments),
                "record_count": sum(segment.records for segment in segments),
                "segments": [
                    {"file": segment.path.name, "sha256": segment.sha256, "records": segment.records}
                    for segment in segments
                ],
            }
        except (CaptureFailure, OSError, ValueError, KeyError, TypeError) as exc:
            sealed_verification = {
                "status": "FAIL",
                "error_type": type(exc).__name__,
                "reason": str(exc)[:512],
            }
            issues.append(f"SEALED_JOURNAL_{type(exc).__name__}:{str(exc)[:160]}")

    if not manifest_root_ready:
        action = "BLOCKED_ACKNOWLEDGEMENT_MANIFEST_ROOT"
    elif sealed_verification["status"] != "PASS":
        action = "BLOCKED_SOURCE_OR_ACKNOWLEDGEMENT_INTEGRITY"
    elif audit.get("legacy_audit_backup_mismatch"):
        action = "BLOCKED_LEGACY_AUDIT_REWRITE"
    elif audit.get("status") != "VALID":
        action = "BLOCKED_CAPTURE_AUDIT"
    else:
        audit_state = audit.get("latest_state")
        capture_issues = set(health.issues) if health is not None else set()
        non_audit_issues = capture_issues - {"AUDIT_NOT_SUCCEEDED"}
        last_recorded = _aware(audit.get("last_recorded_at"))
        stale_cutoff = datetime.now(UTC) - timedelta(minutes=max(stale_after_minutes, 0))
        audit_stale = last_recorded is not None and last_recorded <= stale_cutoff
        if non_audit_issues:
            action = "BLOCKED_CAPTURE_HEALTH"
        elif final_status == "INTERRUPTED" and audit_state in _TERMINAL_AUDIT_STATES:
            action = "READY_FOR_INGESTION"
        elif final_status == "CLOSED" and audit_state == "SUCCEEDED":
            action = "READY_FOR_INGESTION"
        elif final_status in {"FAILED", "CLOSED"} and audit_state in {"FAILED", "CANCELLED", "SUCCEEDED"}:
            action = "RECOVERABLE_TO_INTERRUPTED"
        elif final_status in {"FAILED", "CLOSED", "INTERRUPTED"} and audit_state in _NONTERMINAL_AUDIT_STATES:
            action = "RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION" if audit_stale else "WAIT_FOR_CAPTURE_AUDIT_TO_STOP"
        else:
            action = "BLOCKED_CAPTURE_AUDIT_STATE"

    medallion = (
        _inspect_medallion(
            medallion_db,
            session_id or session_dir.name,
            deep=deep,
            session_dir=session_dir,
            manifest_root=manifest_root,
            final_status=final_status,
        )
        if session_id is not None else {"status": "SESSION_ID_UNAVAILABLE"}
    )
    inventory_fingerprint = _file_inventory_fingerprint(session_dir, verified_segments=segments)
    report = {
        "session_id": session_id or session_dir.name,
        "session_directory": str(session_dir.resolve()),
        "status": "PASS" if action == "READY_FOR_INGESTION" else "REVIEW_REQUIRED",
        "action": action,
        "source_status": final_status,
        "capture_health": {
            "status": health.status if health is not None else "ERROR",
            "audit_state": health.audit_state if health is not None else None,
            "issues": list(health.issues) if health is not None else [],
            "automatic_ingestion_allowed": health.automatic_ingestion_allowed if health is not None else False,
            "source_fingerprint": health.source_fingerprint if health is not None else None,
        },
        "capture_audit": audit,
        "sealed_journal_verification": sealed_verification,
        "medallion": medallion,
        "source_inventory_fingerprint": inventory_fingerprint,
        "issues": sorted(set(issues)),
        "decision_eligibility_asserted": False,
        "live_trading_authority": False,
    }
    return report


def inspect_journal_root(
    journals_dir: Path,
    *,
    medallion_db: Path | None = None,
    manifest_root: Path | None = None,
    deep: bool = False,
    stale_after_minutes: int = 30,
) -> dict[str, Any]:
    root = journals_dir.expanduser()
    if _has_symlink_component(root) or not root.is_dir():
        raise JournalRecoveryError(f"JOURNAL_ROOT_MISSING_OR_UNSAFE:{root}")
    session_reports: list[dict[str, Any]] = []
    skipped_entries: list[dict[str, str]] = []
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if path.is_symlink():
            skipped_entries.append({"name": path.name, "reason": "SYMLINK"})
            continue
        if not path.is_dir():
            continue
        try:
            session_reports.append(
                assess_session(
                    path,
                    medallion_db=medallion_db,
                    manifest_root=manifest_root,
                    deep=deep,
                    stale_after_minutes=stale_after_minutes,
                )
            )
        except Exception as exc:
            session_reports.append(
                {
                    "session_id": path.name,
                    "status": "ERROR",
                    "action": "BLOCKED_UNEXPECTED_INSPECTION_ERROR",
                    "issues": [f"{type(exc).__name__}:{str(exc)[:240]}"],
                    "decision_eligibility_asserted": False,
                }
            )
    counts: dict[str, int] = {}
    for row in session_reports:
        action = str(row.get("action", "UNKNOWN"))
        counts[action] = counts.get(action, 0) + 1
    return {
        "schema_version": _REPORT_VERSION,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "journals_root": str(root.resolve()),
        "medallion_db": str(medallion_db.resolve()) if medallion_db is not None else None,
        "manifest_root": str(manifest_root.resolve()) if manifest_root is not None else None,
        "deep_bronze_silver_reconciliation": deep,
        "session_count": len(session_reports),
        "action_counts": counts,
        "skipped_entries": skipped_entries,
        "sessions": session_reports,
        "summary": {
            "ready_for_ingestion": counts.get("READY_FOR_INGESTION", 0),
            "recoverable_to_interrupted": counts.get("RECOVERABLE_TO_INTERRUPTED", 0),
            "needs_stale_audit_terminalization": counts.get("RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION", 0),
            "blocked": sum(
                count for name, count in counts.items()
                if name.startswith("BLOCKED_") or name == "WAIT_FOR_CAPTURE_AUDIT_TO_STOP"
            ),
        },
        "decision_eligibility_asserted": False,
        "live_trading_authority": False,
    }


def _write_report(report: dict[str, Any], path: Path) -> Path:
    target = path.expanduser().absolute()
    parent = target.parent
    if parent.is_symlink():
        raise JournalRecoveryError(f"REPORT_DIRECTORY_SYMLINK:{parent}")
    parent.mkdir(parents=True, exist_ok=True)
    _atomic_write(target, _canonical_json(report), replace=True)
    return target


_ARCHIVED_SEGMENT_RE = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")


def rehydrate_archived_segments(
    session_dir: Path,
    *,
    archive_root: Path,
    manifest_root: Path | None,
    apply: bool = False,
    owner_stopped: bool = False,
) -> dict[str, Any]:
    """Verify an archived journal, then restore only missing segment/seal files.

    A valid archive is reconstructed in a temporary directory and passed through
    the canonical sealed-session verifier, including acknowledgement coverage.
    Existing files are never overwritten: an identical file is retained, while
    a conflicting file blocks the entire operation.
    """
    if apply and not owner_stopped:
        raise JournalRecoveryError("OWNER_STOPPED_CONFIRMATION_REQUIRED")
    if not _safe_session_directory(session_dir):
        raise JournalRecoveryError("SESSION_DIRECTORY_MISSING_OR_UNSAFE")
    session_dir = session_dir.expanduser()
    session_id = session_dir.name
    final, final_error = _read_object(session_dir / "session_final.json")
    if final_error or final is None:
        raise JournalRecoveryError(f"SESSION_FINAL_UNAVAILABLE:{final_error}")
    if final.get("capture_session_id") != session_id:
        raise JournalRecoveryError("SESSION_DIRECTORY_IDENTITY_MISMATCH")
    if final.get("status") not in {"CLOSED", "INTERRUPTED", "FAILED"}:
        raise JournalRecoveryError("SESSION_STATUS_NOT_REHYDRATABLE")
    if (
        manifest_root is None
        or _has_symlink_component(manifest_root)
        or not manifest_root.is_dir()
    ):
        raise JournalRecoveryError("ACKNOWLEDGEMENT_MANIFEST_ROOT_MISSING_OR_UNSAFE")
    start, start_error = _read_object(session_dir / "session_start.json")
    if start_error or start is None or start.get("capture_session_id") != session_id:
        raise JournalRecoveryError(f"SESSION_START_UNAVAILABLE_OR_MISMATCHED:{start_error}")
    audit_path = session_dir / "audit.duckdb"
    if audit_path.is_symlink() or not audit_path.is_file():
        raise JournalRecoveryError("SESSION_CAPTURE_AUDIT_MISSING_OR_UNSAFE")
    ack_paths = sorted(session_dir.glob("ack-*.json"))
    if not ack_paths or any(path.is_symlink() or not path.is_file() for path in ack_paths):
        raise JournalRecoveryError("SESSION_ACKNOWLEDGEMENTS_MISSING_OR_UNSAFE")
    source_ack_hashes = {path.name: _sha256_path(path) for path in ack_paths}

    archive_dir = archive_root.expanduser() / session_id
    archive_manifest_path = archive_dir / "archive_manifest.json"
    archive_path = archive_dir / "segments.tar.gz"
    if _has_symlink_component(archive_dir) or not archive_dir.is_dir():
        raise JournalRecoveryError("JOURNAL_ARCHIVE_DIRECTORY_MISSING_OR_UNSAFE")
    archive_manifest, manifest_error = _read_object(archive_manifest_path, max_bytes=4_194_304)
    if manifest_error or archive_manifest is None:
        raise JournalRecoveryError(f"JOURNAL_ARCHIVE_MANIFEST_UNAVAILABLE:{manifest_error}")
    if archive_manifest.get("capture_session_id") != session_id:
        raise JournalRecoveryError("JOURNAL_ARCHIVE_SESSION_ID_MISMATCH")
    archive_manifest_sha = archive_manifest.get("manifest_sha256")
    if not isinstance(archive_manifest_sha, str) or len(archive_manifest_sha) != 64:
        raise JournalRecoveryError("JOURNAL_ARCHIVE_MANIFEST_HASH_MISSING_OR_INVALID")
    unsigned_archive_manifest = dict(archive_manifest)
    unsigned_archive_manifest.pop("manifest_sha256", None)
    actual_archive_manifest_sha = sha256_hex(
        dumps_pretty(unsigned_archive_manifest, sort_keys=True, indent=2).encode("utf-8")
    )
    if actual_archive_manifest_sha != archive_manifest_sha:
        raise JournalRecoveryError("JOURNAL_ARCHIVE_MANIFEST_HASH_MISMATCH")
    if (
        _has_symlink_component(archive_path)
        or not archive_path.is_file()
        or archive_path.stat().st_size <= 0
        or archive_path.stat().st_size > _MAX_ARCHIVE_BYTES
        or not isinstance(archive_manifest.get("archive_file"), str)
        or Path(str(archive_manifest.get("archive_file"))).resolve() != archive_path.resolve()
    ):
        raise JournalRecoveryError("JOURNAL_ARCHIVE_PATH_INVALID_OR_SIZE_LIMIT")
    required_control_pins = {
        "capture_audit_job_id": final.get("audit_job_id"),
        "capture_audit_sha256": _sha256_path(audit_path),
        "session_start_sha256": _sha256_path(session_dir / "session_start.json"),
        "session_final_sha256": sha256_hex((session_dir / "session_final.json").read_bytes()),
        "acknowledgement_sha256s": source_ack_hashes,
    }
    for key, expected in required_control_pins.items():
        if archive_manifest.get(key) != expected:
            raise JournalRecoveryError(f"JOURNAL_ARCHIVE_CONTROL_PIN_MISMATCH:{key}")
    members = archive_manifest.get("members")
    file_count = archive_manifest.get("file_count")
    segment_count = archive_manifest.get("segment_count")
    seal_count = archive_manifest.get("seal_count")
    if (
        not isinstance(members, list)
        or not members
        or any(not isinstance(name, str) or _ARCHIVED_SEGMENT_RE.fullmatch(name) is None for name in members)
        or len(members) != len(set(members))
        or type(file_count) is not int
        or file_count != len(members)
        or type(segment_count) is not int
        or type(seal_count) is not int
        or segment_count + seal_count != file_count
    ):
        raise JournalRecoveryError("JOURNAL_ARCHIVE_MEMBER_INVENTORY_INVALID")
    valid_archive, archive_reason = verify_archive_manifest(archive_dir, expected_names=set(members))
    if not valid_archive:
        raise JournalRecoveryError(f"JOURNAL_ARCHIVE_VERIFICATION_FAILED:{archive_reason}")

    original_final = (session_dir / "session_final.json").read_bytes()
    original_final_sha = sha256_hex(original_final)
    temporary_context = tempfile.TemporaryDirectory(prefix=f"journal-rehydrate-{session_id}-")
    restored: list[dict[str, Any]] = []
    try:
        scratch_session = Path(temporary_context.name) / session_id
        scratch_session.mkdir(parents=True)
        control_names = {"session_start.json", "session_final.json", "instrument_manifest.json"}
        for control_path in sorted(session_dir.iterdir(), key=lambda item: item.name):
            is_control = control_path.name in control_names or control_path.name.startswith("ack-")
            if not is_control:
                continue
            if control_path.is_symlink() or not control_path.is_file():
                raise JournalRecoveryError(f"SESSION_CONTROL_FILE_UNSAFE:{control_path.name}")
            shutil.copyfile(control_path, scratch_session / control_path.name)

        with tarfile.open(archive_path, mode="r:gz") as archive:
            archive_members = archive.getmembers()
            if len(archive_members) > _MAX_ARCHIVE_MEMBERS:
                raise JournalRecoveryError("JOURNAL_ARCHIVE_MEMBER_COUNT_LIMIT")
            archive_names: set[str] = set()
            total_uncompressed_bytes = 0
            for member in archive_members:
                name = member.name
                member_limit = _MAX_SEAL_BYTES if name.endswith(".seal.json") else _MAX_SEGMENT_BYTES
                if (
                    not member.isfile()
                    or Path(name).name != name
                    or name.startswith(("/", "\\"))
                    or _ARCHIVED_SEGMENT_RE.fullmatch(name) is None
                    or name in archive_names
                    or type(member.size) is not int
                    or member.size < 0
                    or member.size > member_limit
                ):
                    raise JournalRecoveryError("JOURNAL_ARCHIVE_CONTAINS_UNSAFE_OR_OVERSIZE_MEMBER")
                total_uncompressed_bytes += member.size
                if total_uncompressed_bytes > _MAX_ARCHIVE_UNCOMPRESSED_BYTES:
                    raise JournalRecoveryError("JOURNAL_ARCHIVE_UNCOMPRESSED_SIZE_LIMIT")
                archive_names.add(name)
                source = archive.extractfile(member)
                if source is None:
                    raise JournalRecoveryError(f"JOURNAL_ARCHIVE_MEMBER_UNREADABLE:{name}")
                target = scratch_session / name
                with source, target.open("xb") as output:
                    shutil.copyfileobj(source, output, length=1024 * 1024)
                if target.stat().st_size != member.size:
                    raise JournalRecoveryError(f"JOURNAL_ARCHIVE_MEMBER_SIZE_MISMATCH:{name}")
            if archive_names != set(members):
                raise JournalRecoveryError("JOURNAL_ARCHIVE_MEMBER_SET_MISMATCH")

        verified = verify_sealed_session(
            scratch_session,
            acknowledgement_manifest_root=manifest_root,
            allow_failed_status=True,
        )
        verified_by_name = {item.path.name: item for item in verified}
        expected_member_names = set(members)
        if set(verified_by_name) - expected_member_names:
            raise JournalRecoveryError("VERIFIED_SEGMENTS_NOT_PRESENT_IN_ARCHIVE")
        seal_names = {
            f"{item.path.name}.seal.json"
            for item in verified
        }
        if set(verified_by_name) | seal_names != expected_member_names:
            raise JournalRecoveryError("ARCHIVE_DOES_NOT_MATCH_VERIFIED_SEGMENT_SEALS")
        verified_segment_pins = [
            {"file": item.path.name, "sha256": item.sha256, "records": item.records}
            for item in verified
        ]
        if (
            archive_manifest.get("verified_segments") != verified_segment_pins
            or archive_manifest.get("verified_segment_count") != len(verified)
            or archive_manifest.get("verified_record_count") != sum(item.records for item in verified)
            or archive_manifest.get("segment_count") != len(verified)
            or archive_manifest.get("seal_count") != len(verified)
        ):
            raise JournalRecoveryError("ARCHIVE_VERIFIED_SEGMENT_PINS_MISMATCH")

        missing: list[str] = []
        for name in sorted(members):
            source_path = scratch_session / name
            target_path = session_dir / name
            if _has_symlink_component(target_path):
                raise JournalRecoveryError(f"SESSION_TARGET_PATH_UNSAFE:{name}")
            if target_path.exists():
                if not target_path.is_file() or _sha256_path(target_path) != _sha256_path(source_path):
                    raise JournalRecoveryError(f"EXISTING_SESSION_FILE_CONFLICT:{name}")
            else:
                missing.append(name)
            restored.append({
                "file": name,
                "sha256": _sha256_path(source_path),
                "bytes": source_path.stat().st_size,
                "already_present": target_path.exists(),
            })

        if sha256_hex((session_dir / "session_final.json").read_bytes()) != original_final_sha:
            raise JournalRecoveryError("SESSION_FINAL_CHANGED_DURING_REHYDRATION")
        deleted_file_count = archive_manifest.get("deleted_file_count")
        originals_deleted = archive_manifest.get("originals_deleted")
        if type(deleted_file_count) is not int or not 0 <= deleted_file_count <= len(members):
            raise JournalRecoveryError("JOURNAL_ARCHIVE_DELETED_FILE_COUNT_INVALID")
        if type(originals_deleted) is not bool or originals_deleted != (deleted_file_count == len(members)):
            raise JournalRecoveryError("JOURNAL_ARCHIVE_DELETION_RECEIPT_INCONSISTENT")
        if len(missing) != deleted_file_count:
            raise JournalRecoveryError("JOURNAL_ARCHIVE_MISSING_FILE_COUNT_MISMATCH")

        if not missing:
            return {
                "status": "ALREADY_PRESENT_VERIFIED",
                "session_id": session_id,
                "archive_manifest_sha256": sha256_hex(archive_manifest_path.read_bytes()),
                "archive_sha256": archive_manifest.get("archive_sha256"),
                "segment_count": len(verified),
                "restored_file_count": 0,
                "verified_files": restored,
                "decision_eligibility_asserted": False,
            }
        if not apply:
            return {
                "status": "DRY_RUN_READY_TO_REHYDRATE",
                "session_id": session_id,
                "archive_manifest_sha256": sha256_hex(archive_manifest_path.read_bytes()),
                "archive_sha256": archive_manifest.get("archive_sha256"),
                "segment_count": len(verified),
                "missing_files": missing,
                "verified_files": restored,
                "decision_eligibility_asserted": False,
            }

        restored_files: list[str] = []
        for name in missing:
            source_path = scratch_session / name
            raw = source_path.read_bytes()
            target_path = session_dir / name
            _atomic_write(target_path, raw, replace=False)
            if (
                not target_path.is_file()
                or target_path.is_symlink()
                or sha256_hex(target_path.read_bytes()) != sha256_hex(raw)
            ):
                raise JournalRecoveryError(f"REHYDRATED_FILE_READBACK_FAILED:{name}")
            restored_files.append(name)

        final_after = (session_dir / "session_final.json").read_bytes()
        if final_after != original_final:
            raise JournalRecoveryError("SESSION_FINAL_CHANGED_DURING_REHYDRATION")
        post_verified = verify_sealed_session(
            session_dir,
            acknowledgement_manifest_root=manifest_root,
            allow_failed_status=True,
        )
        if [
            (item.path.name, item.sha256, item.records) for item in post_verified
        ] != [
            (item.path.name, item.sha256, item.records) for item in verified
        ]:
            raise JournalRecoveryError("REHYDRATED_SESSION_VERIFICATION_MISMATCH")

        receipt = {
            "schema_version": "journal-rehydration-receipt@1",
            "recovery_id": str(uuid4()),
            "session_id": session_id,
            "action": "RESTORED_FROM_VERIFIED_JOURNAL_ARCHIVE",
            "archive_manifest_sha256": sha256_hex(archive_manifest_path.read_bytes()),
            "archive_sha256": archive_manifest.get("archive_sha256"),
            "original_session_final_sha256": original_final_sha,
            "restored_files": restored_files,
            "verified_segments": [
                {"file": item.path.name, "sha256": item.sha256, "records": item.records}
                for item in post_verified
            ],
            "restored_at_utc": datetime.now(UTC).isoformat(),
            "existing_files_overwritten": False,
            "acknowledgements_mutated": False,
            "decision_eligibility_asserted": False,
        }
        recovery_dir = session_dir / "recovery"
        if _has_symlink_component(recovery_dir):
            raise JournalRecoveryError("RECOVERY_DIRECTORY_IS_SYMLINK")
        receipt_path = recovery_dir / f"rehydration-{receipt['recovery_id']}.json"
        _atomic_write(receipt_path, _canonical_json(receipt), replace=False)
        return {
            "status": "REHYDRATED_FROM_VERIFIED_ARCHIVE",
            "session_id": session_id,
            "receipt_path": str(receipt_path),
            "restored_file_count": len(restored_files),
            "recovery_receipt": receipt,
            "decision_eligibility_asserted": False,
        }
    finally:
        temporary_context.cleanup()


def repair_failed_session(
    session_dir: Path,
    *,
    manifest_root: Path | None,
    owner_stopped: bool,
    terminalize_stale_audit: bool = False,
    stale_after_minutes: int = 30,
) -> dict[str, Any]:
    """Safely promote a fully verified FAILED/CLOSED journal to INTERRUPTED.

    Original source payloads and acknowledgement files are never edited. The
    audit job is never changed to SUCCEEDED. A stale PLANNED/RUNNING capture job
    can only be terminalized as CANCELLED/INTERRUPTED after the caller confirms
    the capture owner is stopped.
    """
    if not owner_stopped:
        raise JournalRecoveryError("OWNER_STOPPED_CONFIRMATION_REQUIRED")
    before = assess_session(
        session_dir,
        manifest_root=manifest_root,
        deep=False,
        stale_after_minutes=stale_after_minutes,
    )
    if before["action"] not in {
        "RECOVERABLE_TO_INTERRUPTED",
        "RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION",
    }:
        raise JournalRecoveryError(f"SESSION_NOT_RECOVERABLE:{before['action']}")
    if before["action"] == "RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION" and not terminalize_stale_audit:
        raise JournalRecoveryError("STALE_CAPTURE_AUDIT_REQUIRES_EXPLICIT_TERMINALIZATION")
    _validate_stale_after_minutes(stale_after_minutes)
    session_dir = session_dir.expanduser()
    final_path = session_dir / "session_final.json"
    final, final_error = _read_object(final_path)
    if final_error or final is None:
        raise JournalRecoveryError(f"SESSION_FINAL_UNAVAILABLE:{final_error}")
    old_final_bytes = final_path.read_bytes()
    old_final_sha256 = sha256_hex(old_final_bytes)
    audit = before["capture_audit"]
    audit_db_path = session_dir / "audit.duckdb"
    audit_state = audit.get("latest_state")
    audit_job_id = audit.get("job_id")
    audit_transition: dict[str, Any] | None = None
    if audit.get("legacy_audit_backup_mismatch"):
        raise JournalRecoveryError("LEGACY_AUDIT_SUCCESS_REWRITE_DETECTED")
    verified_segments = verify_sealed_session(
        session_dir,
        acknowledgement_manifest_root=manifest_root,
        allow_failed_status=True,
    )
    if not verified_segments:
        raise JournalRecoveryError("EMPTY_SEALED_SESSION_CANNOT_BE_RECOVERED")
    if before["source_inventory_fingerprint"] != _file_inventory_fingerprint(
        session_dir, verified_segments=verified_segments
    ):
        raise JournalRecoveryError("SOURCE_CHANGED_AFTER_RECOVERY_PLAN")
    current_audit = _audit_database_snapshot(audit_db_path, str(audit_job_id))
    if current_audit.get("status") != "VALID" or current_audit.get("events") != audit.get("events"):
        raise JournalRecoveryError("CAPTURE_AUDIT_CHANGED_AFTER_RECOVERY_PLAN")
    if audit_state in _NONTERMINAL_AUDIT_STATES:
        if not terminalize_stale_audit:
            raise JournalRecoveryError("CAPTURE_AUDIT_IS_NONTERMINAL")
        last_recorded = _aware(audit.get("last_recorded_at"))
        if last_recorded is None or last_recorded > datetime.now(UTC) - timedelta(minutes=stale_after_minutes):
            raise JournalRecoveryError("CAPTURE_AUDIT_NOT_STALE")
        conn = duckdb.connect(str(audit_db_path))
        try:
            ledger = AuditLedger(conn)
            ledger.transition(str(audit_job_id), JobState.CANCELLED, reason_code="INTERRUPTED")
            conn.execute("CHECKPOINT")
        finally:
            conn.close()
        audit_transition = {
            "from": audit_state,
            "to": "CANCELLED",
            "reason_code": "INTERRUPTED",
        }
        audit = _audit_database_snapshot(audit_db_path, str(audit_job_id))
        if audit.get("latest_state") != "CANCELLED" or audit.get("status") != "VALID":
            raise JournalRecoveryError("CAPTURE_AUDIT_TERMINALIZATION_READBACK_FAILED")
    if old_final_sha256 != sha256_hex(final_path.read_bytes()):
        raise JournalRecoveryError("SESSION_FINAL_CHANGED_DURING_RECOVERY")

    recovery_dir = session_dir / "recovery"
    if recovery_dir.is_symlink():
        raise JournalRecoveryError("RECOVERY_DIRECTORY_IS_SYMLINK")
    backup_path = recovery_dir / f"session_final.{old_final_sha256}.json"
    if not backup_path.exists():
        _atomic_write(backup_path, old_final_bytes, replace=False)
    elif backup_path.read_bytes() != old_final_bytes:
        raise JournalRecoveryError("RECOVERY_BACKUP_CONTENT_MISMATCH")

    updated = dict(final)
    previous_status = str(updated.get("status"))
    updated["status"] = "INTERRUPTED"
    updated_bytes = _canonical_json(updated)
    updated_sha256 = sha256_hex(updated_bytes)
    _atomic_write(final_path, updated_bytes, replace=True)

    try:
        post_segments = verify_sealed_session(
            session_dir,
            acknowledgement_manifest_root=manifest_root,
        )
    except Exception:
        _atomic_write(final_path, old_final_bytes, replace=True)
        raise
    if [
        (item.path.name, item.sha256, item.records) for item in post_segments
    ] != [
        (item.path.name, item.sha256, item.records) for item in verified_segments
    ]:
        _atomic_write(final_path, old_final_bytes, replace=True)
        raise JournalRecoveryError("POST_RECOVERY_SEGMENT_CONTENT_MISMATCH")
    if sha256_hex(final_path.read_bytes()) != updated_sha256:
        _atomic_write(final_path, old_final_bytes, replace=True)
        raise JournalRecoveryError("RECOVERED_SESSION_FINAL_READBACK_MISMATCH")

    receipt = {
        "schema_version": "journal-recovery-receipt@1",
        "recovery_id": str(uuid4()),
        "session_id": session_dir.name,
        "action": "PROMOTED_TO_INTERRUPTED",
        "previous_status": previous_status,
        "new_status": "INTERRUPTED",
        "original_session_final_sha256": old_final_sha256,
        "recovered_session_final_sha256": updated_sha256,
        "capture_audit_job_id": audit_job_id,
        "capture_audit_state_after_recovery": audit.get("latest_state"),
        "capture_audit_transition": audit_transition,
        "verified_segments": [
            {"file": item.path.name, "sha256": item.sha256, "records": item.records}
            for item in verified_segments
        ],
        "source_inventory_fingerprint": before["source_inventory_fingerprint"],
        "recovered_at_utc": datetime.now(UTC).isoformat(),
        "source_payloads_mutated": False,
        "acknowledgements_mutated": False,
        "capture_audit_marked_succeeded": False,
        "decision_eligibility_asserted": False,
    }
    receipt_path = recovery_dir / f"recovery-{receipt['recovery_id']}.json"
    try:
        _atomic_write(receipt_path, _canonical_json(receipt), replace=False)
    except BaseException:
        _atomic_write(final_path, old_final_bytes, replace=True)
        raise
    return {
        "status": "RECOVERED_TO_INTERRUPTED",
        "session_id": session_dir.name,
        "receipt_path": str(receipt_path),
        "recovery_receipt": receipt,
        "decision_eligibility_asserted": False,
    }


@contextmanager

def _load_session_plan_from_scope(
    manifest_root: Path | None,
    scope_ref: str,
) -> tuple[dict[str, Any] | None, str]:
    if manifest_root is None:
        return None, "MANIFEST_ROOT_NOT_CONFIGURED"
    if _has_symlink_component(manifest_root) or not manifest_root.is_dir():
        return None, "MANIFEST_ROOT_MISSING_OR_UNSAFE"
    if not scope_ref.startswith("sha256:"):
        return None, "SCOPE_REF_NOT_CONTENT_ADDRESSED"
    digest = scope_ref.removeprefix("sha256:")
    if (
        len(digest) != 64
        or any(character not in "0123456789abcdef" for character in digest)
    ):
        return None, "SCOPE_REF_SHA256_INVALID"
    path = manifest_root / f"{digest}.json"
    if _has_symlink_component(path) or not path.is_file():
        return None, "SESSION_PLAN_MISSING_OR_UNSAFE"
    try:
        if path.stat().st_size > 4_194_304:
            return None, "SESSION_PLAN_SIZE_LIMIT"
        raw = path.read_bytes()
        if sha256_hex(raw) != digest:
            return None, "SESSION_PLAN_HASH_MISMATCH"
        plan = loads(raw)
    except (OSError, ValueError, TypeError):
        return None, "SESSION_PLAN_UNREADABLE_OR_INVALID"
    if not isinstance(plan, dict) or plan.get("command") != _SESSION_INGEST_COMMAND:
        return None, "SESSION_PLAN_COMMAND_MISMATCH"
    session_id = plan.get("session_id")
    segments = plan.get("segments")
    acknowledgements = plan.get("acknowledgements")
    if (
        not isinstance(session_id, str)
        or _SESSION_ID_RE.fullmatch(session_id) is None
        or not isinstance(segments, list)
        or not segments
        or not isinstance(acknowledgements, list)
        or not acknowledgements
    ):
        return None, "SESSION_PLAN_IDENTITY_OR_INVENTORY_INVALID"
    segment_names: set[str] = set()
    for segment in segments:
        if (
            not isinstance(segment, dict)
            or not isinstance(segment.get("file"), str)
            or re.fullmatch(r"segment-[0-9]{6}\.jsonl", str(segment["file"])) is None
            or segment["file"] in segment_names
            or not isinstance(segment.get("sha256"), str)
            or len(segment["sha256"]) != 64
            or any(character not in "0123456789abcdef" for character in segment["sha256"])
            or type(segment.get("records")) is not int
            or segment["records"] <= 0
        ):
            return None, "SESSION_PLAN_SEGMENT_INVENTORY_INVALID"
        segment_names.add(str(segment["file"]))
    acknowledgement_names: set[str] = set()
    for acknowledgement in acknowledgements:
        if (
            not isinstance(acknowledgement, dict)
            or not isinstance(acknowledgement.get("file"), str)
            or Path(acknowledgement["file"]).name != acknowledgement["file"]
            or not acknowledgement["file"].startswith("ack-")
            or not acknowledgement["file"].endswith(".json")
            or acknowledgement["file"] in acknowledgement_names
            or not isinstance(acknowledgement.get("manifest_sha256"), str)
            or len(acknowledgement["manifest_sha256"]) != 64
            or any(character not in "0123456789abcdef" for character in acknowledgement["manifest_sha256"])
        ):
            return None, "SESSION_PLAN_ACKNOWLEDGEMENT_INVENTORY_INVALID"
        acknowledgement_names.add(str(acknowledgement["file"]))
    return plan, "VALID"


def inspect_medallion_orphan_attempts(
    db_path: Path,
    *,
    manifest_root: Path | None = None,
    stale_after_minutes: int = 30,
) -> dict[str, Any]:
    if _has_symlink_component(db_path) or not db_path.is_file():
        raise JournalRecoveryError(f"MEDALLION_DATABASE_MISSING_OR_UNSAFE:{db_path}")
    _validate_stale_after_minutes(stale_after_minutes)
    cutoff = datetime.now(UTC) - timedelta(minutes=stale_after_minutes)
    with duckdb.connect(str(db_path), read_only=True) as conn:
        required = {
            ("medallion_audit", "jobs"),
            ("medallion_audit", "job_events"),
            ("bronze", "ingest_batches"),
            ("medallion_audit", "capture_session_receipts"),
        }
        present = {
            (str(row[0]), str(row[1]))
            for row in conn.execute(
                """
                SELECT table_schema, table_name
                FROM information_schema.tables
                WHERE table_schema IN ('medallion_audit', 'bronze')
                """
            ).fetchall()
        }
        missing = sorted(f"{schema}.{table}" for schema, table in required - present)
        if missing:
            raise JournalRecoveryError("MEDALLION_AUDIT_SCHEMA_MISSING:" + ",".join(missing))
        rows = conn.execute(
            """
            SELECT j.job_id, j.parent_job_id, j.created_at, j.scope_ref,
                   count(e.event_index) AS event_count,
                   max(e.event_index) AS max_event_index,
                   arg_max(e.state, e.event_index) AS latest_state,
                   max(e.recorded_at) AS latest_recorded_at
            FROM medallion_audit.jobs AS j
            LEFT JOIN medallion_audit.job_events AS e ON e.job_id=j.job_id
            WHERE j.command_name=?
            GROUP BY 1,2,3,4
            ORDER BY j.created_at,j.job_id
            """,
            [_SESSION_INGEST_COMMAND],
        ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            job_id = str(row[0])
            events = conn.execute(
                """
                SELECT event_index, state, recorded_at, reason_code
                FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index
                """,
                [job_id],
            ).fetchall()
            event_history = [str(item[1]) for item in events]
            timestamps = [_aware(item[2]) for item in events]
            history_valid = (
                len(events) == 2
                and [int(item[0]) for item in events] == [1, 2]
                and event_history == ["PLANNED", "RUNNING"]
                and all(item[3] is None for item in events)
                and all(
                    before is not None and after is not None and before <= after
                    for before, after in zip(timestamps, timestamps[1:])
                )
            )
            latest = _aware(row[7])
            stale = latest is not None and latest <= cutoff
            receipt_count = int(
                conn.execute(
                    "SELECT count(*) FROM medallion_audit.capture_session_receipts WHERE ingestion_job_id=?",
                    [job_id],
                ).fetchone()[0]
            )
            batch_info = conn.execute(
                """
                SELECT count(*), coalesce(sum(input_events),0), coalesce(sum(inserted_variants),0)
                FROM bronze.ingest_batches WHERE job_id=?
                """,
                [job_id],
            ).fetchone()
            child_state_rows = conn.execute(
                """
                WITH latest AS (
                    SELECT job_id, state,
                           row_number() OVER (PARTITION BY job_id ORDER BY event_index DESC) AS rn
                    FROM medallion_audit.job_events
                )
                SELECT c.job_id, latest.state
                FROM medallion_audit.jobs AS c
                LEFT JOIN latest ON latest.job_id=c.job_id AND latest.rn=1
                WHERE c.parent_job_id=?
                ORDER BY c.job_id
                """,
                [job_id],
            ).fetchall()
            nonterminal_children = [
                str(child[0])
                for child in child_state_rows
                if child[1] not in _TERMINAL_AUDIT_STATES
            ]
            same_scope_attempts = int(
                conn.execute(
                    """
                    SELECT count(*) FROM medallion_audit.jobs
                    WHERE scope_ref=? AND job_id<>? AND command_name=?
                    """,
                    [str(row[3]), job_id, _SESSION_INGEST_COMMAND],
                ).fetchone()[0]
            )
            scope_ref = str(row[3])
            scope_plan, scope_plan_status = _load_session_plan_from_scope(manifest_root, scope_ref)
            scope_valid = scope_plan is not None
            eligible = (
                history_valid
                and row[1] is None
                and stale
                and receipt_count == 0
                and not nonterminal_children
                and same_scope_attempts == 0
                and scope_valid
            )
            action = "SAFE_TO_CANCEL_STALE_PARENT_ATTEMPT" if eligible else "BLOCKED_OR_NOT_AN_ORPHAN"
            result.append(
                {
                    "job_id": job_id,
                    "parent_job_id": str(row[1]) if row[1] is not None else None,
                    "created_at": _aware(row[2]).isoformat() if _aware(row[2]) else None,
                    "scope_ref": scope_ref,
                    "scope_identity_valid": scope_valid,
                    "scope_plan_status": scope_plan_status,
                    "session_id": scope_plan.get("session_id") if scope_plan is not None else None,
                    "event_count": int(row[4]),
                    "latest_state": str(row[6]) if row[6] is not None else None,
                    "latest_recorded_at": latest.isoformat() if latest else None,
                    "history": event_history,
                    "history_valid": history_valid,
                    "stale": stale,
                    "session_receipt_count": receipt_count,
                    "child_job_count": len(child_state_rows),
                    "nonterminal_child_jobs": nonterminal_children,
                    "same_scope_attempt_count": same_scope_attempts,
                    "batch_count": int(batch_info[0] or 0),
                    "batch_input_events": int(batch_info[1] or 0),
                    "batch_inserted_variants": int(batch_info[2] or 0),
                    "action": action,
                }
            )
    return {
        "schema_version": "medallion-orphan-attempt-plan@1",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "database_path": str(db_path.resolve()),
        "manifest_root": str(manifest_root.resolve()) if manifest_root is not None else None,
        "stale_after_minutes": stale_after_minutes,
        "candidates": result,
        "decision_eligibility_asserted": False,
    }


def repair_medallion_orphan_attempt(
    db_path: Path,
    job_id: str,
    *,
    manifest_root: Path | None,
    owner_stopped: bool,
    stale_after_minutes: int = 30,
) -> dict[str, Any]:
    if not owner_stopped:
        raise JournalRecoveryError("OWNER_STOPPED_CONFIRMATION_REQUIRED")
    _validate_stale_after_minutes(stale_after_minutes)
    if _has_symlink_component(db_path) or not db_path.is_file():
        raise JournalRecoveryError(f"MEDALLION_DATABASE_MISSING_OR_UNSAFE:{db_path}")

    # The lock is held across both the final re-plan and mutation so a normal
    # Medallion owner cannot start between the safety check and the audit write.
    with medallion_store_owner_lock(db_path):
        plan = inspect_medallion_orphan_attempts(
            db_path, manifest_root=manifest_root, stale_after_minutes=stale_after_minutes
        )
        candidates = [row for row in plan["candidates"] if row["job_id"] == job_id]
        if len(candidates) != 1 or candidates[0]["action"] != "SAFE_TO_CANCEL_STALE_PARENT_ATTEMPT":
            raise JournalRecoveryError("JOB_NOT_A_SAFE_STALE_PARENT_ATTEMPT")
        candidate = candidates[0]
        conn = duckdb.connect(str(db_path))
        try:
            conn.execute("BEGIN TRANSACTION")
            try:
                job_row = conn.execute(
                    """
                    SELECT command_name, parent_job_id, scope_ref
                    FROM medallion_audit.jobs WHERE job_id=?
                    """,
                    [job_id],
                ).fetchone()
                if (
                    job_row is None
                    or job_row[0] != _SESSION_INGEST_COMMAND
                    or job_row[1] is not None
                    or job_row[2] != candidate["scope_ref"]
                ):
                    raise JournalRecoveryError("CENTRAL_AUDIT_JOB_IDENTITY_CHANGED_AFTER_PLAN")
                existing = conn.execute(
                    """
                    SELECT event_index, state, recorded_at, reason_code
                    FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index
                    """,
                    [job_id],
                ).fetchall()
                if not (
                    len(existing) == 2
                    and (existing[0][0], existing[0][1], existing[0][3]) == (1, "PLANNED", None)
                    and (existing[1][0], existing[1][1], existing[1][3]) == (2, "RUNNING", None)
                    and _aware(existing[0][2]) is not None
                    and _aware(existing[1][2]) is not None
                    and _aware(existing[0][2]) <= _aware(existing[1][2])
                ):
                    raise JournalRecoveryError("CENTRAL_AUDIT_JOB_CHANGED_AFTER_PLAN")
                latest_recorded = _aware(existing[-1][2])
                if (
                    latest_recorded is None
                    or latest_recorded > datetime.now(UTC) - timedelta(minutes=stale_after_minutes)
                ):
                    raise JournalRecoveryError("CENTRAL_AUDIT_ATTEMPT_NO_LONGER_STALE")
                receipt_count = int(
                    conn.execute(
                        "SELECT count(*) FROM medallion_audit.capture_session_receipts WHERE ingestion_job_id=?",
                        [job_id],
                    ).fetchone()[0]
                )
                if receipt_count:
                    raise JournalRecoveryError("SESSION_RECEIPT_APPEARED_AFTER_PLAN")
                same_scope_attempts = int(
                    conn.execute(
                        """
                        SELECT count(*) FROM medallion_audit.jobs
                        WHERE scope_ref=? AND job_id<>? AND command_name=?
                        """,
                        [candidate["scope_ref"], job_id, _SESSION_INGEST_COMMAND],
                    ).fetchone()[0]
                )
                if same_scope_attempts:
                    raise JournalRecoveryError("DUPLICATE_SCOPE_ATTEMPT_APPEARED_AFTER_PLAN")
                active_child_count = int(
                    conn.execute(
                        """
                        WITH latest AS (
                            SELECT job_id, state,
                                   row_number() OVER (PARTITION BY job_id ORDER BY event_index DESC) AS rn
                            FROM medallion_audit.job_events
                        )
                        SELECT count(*)
                        FROM medallion_audit.jobs AS child
                        LEFT JOIN latest ON latest.job_id=child.job_id AND latest.rn=1
                        WHERE child.parent_job_id=?
                          AND (latest.state IS NULL OR latest.state NOT IN ('SUCCEEDED','FAILED','CANCELLED'))
                        """,
                        [job_id],
                    ).fetchone()[0]
                )
                if active_child_count:
                    raise JournalRecoveryError("ACTIVE_CHILD_INGESTION_JOBS_REMAIN")
                ledger = AuditLedger(conn)
                ledger.transition(job_id, JobState.CANCELLED, reason_code="INTERRUPTED")
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    return {
        "status": "CENTRAL_AUDIT_ATTEMPT_CANCELLED",
        "job_id": job_id,
        "terminal_state": "CANCELLED",
        "reason_code": "INTERRUPTED",
        "owner_lock_held_during_write": True,
        "decision_eligibility_asserted": False,
    }


def _manifest_references_session(manifest_root: Path, session_id: str) -> bool:
    if _has_symlink_component(manifest_root) or not manifest_root.is_dir():
        raise JournalRecoveryError(f"MANIFEST_ROOT_MISSING_OR_UNSAFE:{manifest_root}")
    for path in sorted(manifest_root.rglob("*.json")):
        if _has_symlink_component(path) or not path.is_file():
            raise JournalRecoveryError(f"MANIFEST_ENTRY_UNSAFE:{path}")
        if path.stat().st_size > 4_194_304:
            raise JournalRecoveryError(f"MANIFEST_ENTRY_SIZE_LIMIT:{path}")
        try:
            payload = loads(path.read_bytes())
        except (OSError, ValueError, TypeError) as exc:
            raise JournalRecoveryError(f"MANIFEST_ENTRY_UNREADABLE:{path}:{type(exc).__name__}") from exc
        def references(value: object) -> bool:
            if isinstance(value, dict):
                return any(
                    references(key) or references(item)
                    for key, item in value.items()
                )
            if isinstance(value, list):
                return any(references(item) for item in value)
            if isinstance(value, str):
                return value == session_id or value.startswith(f"kite:{session_id}:")
            return False
        if references(payload):
            return True
    return False


def plan_empty_directory_cleanup(
    journals_dir: Path,
    *,
    medallion_db: Path | None = None,
    manifest_root: Path | None = None,
) -> dict[str, Any]:
    root = journals_dir.expanduser()
    if _has_symlink_component(root) or not root.is_dir():
        raise JournalRecoveryError(f"JOURNAL_ROOT_MISSING_OR_UNSAFE:{root}")
    references: set[str] = set()
    if medallion_db is None:
        raise JournalRecoveryError("MEDALLION_DATABASE_REQUIRED_FOR_JOURNAL_CLEANUP")
    if _has_symlink_component(medallion_db) or not medallion_db.is_file():
        raise JournalRecoveryError(f"MEDALLION_DATABASE_MISSING_OR_UNSAFE:{medallion_db}")
    with duckdb.connect(str(medallion_db), read_only=True) as conn:
        present = {
            (str(row[0]), str(row[1]))
            for row in conn.execute(
                "SELECT table_schema,table_name FROM information_schema.tables"
            ).fetchall()
        }
        required = {
            ("medallion_audit", "capture_session_receipts"),
            ("bronze", "ingest_batches"),
        }
        missing = sorted(f"{schema}.{table}" for schema, table in required - present)
        if missing:
            raise JournalRecoveryError("CLEANUP_REFERENCE_SCHEMA_INCOMPLETE:" + ",".join(missing))
        references.update(
            str(row[0])
            for row in conn.execute(
                "SELECT capture_session_id FROM medallion_audit.capture_session_receipts"
            ).fetchall()
            if row[0] is not None
        )
        for row in conn.execute("SELECT DISTINCT batch_key FROM bronze.ingest_batches").fetchall():
            key = str(row[0])
            parts = key.split(":")
            if len(parts) >= 3 and parts[0] == "kite":
                references.add(parts[1])
    if manifest_root is None:
        raise JournalRecoveryError("MANIFEST_ROOT_REQUIRED_FOR_JOURNAL_CLEANUP")
    if _has_symlink_component(manifest_root) or not manifest_root.is_dir():
        raise JournalRecoveryError(f"MANIFEST_ROOT_MISSING_OR_UNSAFE:{manifest_root}")

    medallion_root = medallion_db.parent
    archive_root = medallion_root / "archive" / "journals"
    offload_root = medallion_root / "bronze_parquet" / "event_variants"
    offload_references: set[str] = set()
    if _has_symlink_component(archive_root):
        raise JournalRecoveryError(f"COLD_ARCHIVE_ROOT_UNSAFE:{archive_root}")
    if _has_symlink_component(offload_root):
        raise JournalRecoveryError(f"BRONZE_PARQUET_OFFLOAD_ROOT_UNSAFE:{offload_root}")
    if offload_root.exists():
        if not offload_root.is_dir():
            raise JournalRecoveryError(f"BRONZE_PARQUET_OFFLOAD_ROOT_NOT_DIRECTORY:{offload_root}")
        for manifest_path in sorted(offload_root.rglob("_offload_manifest.json")):
            if _has_symlink_component(manifest_path) or not manifest_path.is_file():
                raise JournalRecoveryError(f"OFFLOAD_MANIFEST_UNSAFE:{manifest_path}")
            payload, manifest_error = _read_object(manifest_path, max_bytes=4_194_304)
            if manifest_error or payload is None:
                raise JournalRecoveryError(
                    f"OFFLOAD_MANIFEST_UNREADABLE:{manifest_path}:{manifest_error}"
                )
            offload_session_id = payload.get("session_id")
            if not isinstance(offload_session_id, str) or _SESSION_ID_RE.fullmatch(offload_session_id) is None:
                raise JournalRecoveryError(f"OFFLOAD_MANIFEST_SESSION_ID_INVALID:{manifest_path}")
            offload_references.add(offload_session_id)

    candidates: list[dict[str, Any]] = []
    for session_dir in sorted(root.iterdir(), key=lambda item: item.name):
        if session_dir.is_symlink() or not session_dir.is_dir():
            continue
        try:
            entries = list(session_dir.iterdir())
        except OSError as exc:
            candidates.append(
                {"session_id": session_dir.name, "action": "BLOCKED_UNREADABLE", "reason": type(exc).__name__}
            )
            continue
        reasons: list[str] = []
        if entries:
            reasons.append("DIRECTORY_NOT_EMPTY")
        if session_dir.name in references:
            reasons.append("MEDALLION_RECEIPT_OR_BATCH_REFERENCE")
        if manifest_root is not None and _manifest_references_session(manifest_root, session_dir.name):
            reasons.append("CONTENT_ADDRESSED_MANIFEST_REFERENCE")
        archive_session_dir = archive_root / session_dir.name
        if archive_session_dir.exists() or archive_session_dir.is_symlink():
            reasons.append("COLD_JOURNAL_ARCHIVE_REFERENCE")
        if session_dir.name in offload_references:
            reasons.append("BRONZE_PARQUET_OFFLOAD_REFERENCE")
        candidates.append(
            {
                "session_id": session_dir.name,
                "action": "KEEP" if reasons else "READY_TO_REMOVE_EMPTY_DIRECTORY",
                "reason_codes": reasons or ["EMPTY_UNREFERENCED_DIRECTORY"],
                "entry_count": len(entries),
            }
        )
    return {
        "schema_version": "empty-journal-directory-cleanup@1",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "journals_root": str(root.resolve()),
        "candidates": candidates,
        "ready_count": sum(row["action"] == "READY_TO_REMOVE_EMPTY_DIRECTORY" for row in candidates),
        "decision_eligibility_asserted": False,
    }


def apply_empty_directory_cleanup(
    journals_dir: Path,
    session_ids: set[str],
    *,
    medallion_db: Path | None = None,
    manifest_root: Path | None = None,
    owner_stopped: bool,
) -> dict[str, Any]:
    if not owner_stopped:
        raise JournalRecoveryError("OWNER_STOPPED_CONFIRMATION_REQUIRED")
    if not session_ids:
        raise JournalRecoveryError("EXPLICIT_EMPTY_SESSION_SELECTION_REQUIRED")
    if medallion_db is None:
        raise JournalRecoveryError("MEDALLION_DATABASE_REQUIRED_FOR_JOURNAL_CLEANUP")

    # Serialize cleanup with the same owner lock used for database publication.
    with medallion_store_owner_lock(medallion_db):
        plan = plan_empty_directory_cleanup(
            journals_dir,
            medallion_db=medallion_db,
            manifest_root=manifest_root,
        )
        selected = [row for row in plan["candidates"] if row["session_id"] in session_ids]
        if len(selected) != len(session_ids) or any(
            row["action"] != "READY_TO_REMOVE_EMPTY_DIRECTORY" for row in selected
        ):
            raise JournalRecoveryError("SELECTED_DIRECTORY_NOT_SAFE_TO_REMOVE")
        root = journals_dir.expanduser()
        removed: list[str] = []
        for row in selected:
            session_dir = _safe_session_child(root, str(row["session_id"]))
            if any(session_dir.iterdir()):
                raise JournalRecoveryError(f"SESSION_DIRECTORY_CHANGED_AFTER_PLAN:{row['session_id']}")
            session_dir.rmdir()
            removed.append(str(row["session_id"]))
        return {
            "status": "EMPTY_DIRECTORIES_REMOVED",
            "removed_session_ids": removed,
            "deleted_file_count": 0,
            "owner_lock_held_during_cleanup": True,
            "decision_eligibility_asserted": False,
        }


def print_progress(report: dict[str, Any]) -> None:
    print(f"Journal sessions: {report['session_count']}")
    for action, count in sorted(report["action_counts"].items()):
        print(f"  {action:<46} {count:>7,}")
    for row in report["sessions"]:
        print(
            f"{str(row.get('session_id','')):<42} "
            f"{str(row.get('source_status') or '-'):>12} "
            f"{str(row.get('action') or '-'):>46}"
        )


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Unified, fail-closed Medallion journal diagnostics and recovery.")
    sub = parser.add_subparsers(dest="command", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    common.add_argument("--medallion-db", type=Path, default=Path("data/medallion/medallion.duckdb"))
    common.add_argument("--manifest-root", type=Path, default=Path("data/medallion/manifests/capture_ingestion"))
    common.add_argument("--report", type=Path, default=None)

    inspect_parser = sub.add_parser("inspect", parents=[common], help="Read-only full journal and Bronze inventory")
    inspect_parser.add_argument(
        "--deep",
        action="store_true",
        help="Also run journal-to-Bronze/Silver full reconciliation",
    )
    inspect_parser.add_argument("--stale-after-minutes", type=int, default=30)

    failed_parser = sub.add_parser(
        "failed",
        parents=[common],
        help="Read-only list of incomplete, failed, recoverable and blocked sessions",
    )
    failed_parser.add_argument("--deep", action="store_true")

    reconcile_parser = sub.add_parser(
        "reconcile",
        parents=[common],
        help="Strict read-only journal-to-Bronze/Silver reconciliation for selected sessions",
    )
    reconcile_parser.add_argument("--session", action="append", default=[])
    reconcile_parser.add_argument("--all", action="store_true")
    reconcile_parser.add_argument("--allow-interrupted-recovery", action="store_true")

    rehydrate_parser = sub.add_parser(
        "rehydrate",
        parents=[common],
        help="Verify a cold journal archive and restore missing segment/seal files",
    )
    rehydrate_parser.add_argument("--session", required=True)
    rehydrate_parser.add_argument("--archive-root", type=Path, default=None)
    rehydrate_parser.add_argument("--apply", action="store_true")
    rehydrate_parser.add_argument("--owner-stopped", action="store_true")

    recover_parser = sub.add_parser("recover", parents=[common], help="Plan/apply safe FAILED-to-INTERRUPTED recovery")
    recover_parser.add_argument("--session", action="append", required=True)
    recover_parser.add_argument("--apply", action="store_true")
    recover_parser.add_argument("--owner-stopped", action="store_true")
    recover_parser.add_argument("--terminalize-stale-audit", action="store_true")
    recover_parser.add_argument("--stale-after-minutes", type=int, default=30)

    audit_parser = sub.add_parser("audit", help="Read-only inventory of orphaned Medallion session-attempt jobs")
    audit_parser.add_argument("--db-path", type=Path, default=Path("data/medallion/medallion.duckdb"))
    audit_parser.add_argument("--manifest-root", type=Path, default=Path("data/medallion/manifests/capture_ingestion"))
    audit_parser.add_argument("--stale-after-minutes", type=int, default=30)

    repair_audit_parser = sub.add_parser("repair-audit", help="Cancel one explicitly selected stale parent attempt")
    repair_audit_parser.add_argument("--db-path", type=Path, default=Path("data/medallion/medallion.duckdb"))
    repair_audit_parser.add_argument(
        "--manifest-root",
        type=Path,
        default=Path("data/medallion/manifests/capture_ingestion"),
    )
    repair_audit_parser.add_argument("--job-id", required=True)
    repair_audit_parser.add_argument("--apply", action="store_true")
    repair_audit_parser.add_argument("--owner-stopped", action="store_true")
    repair_audit_parser.add_argument("--stale-after-minutes", type=int, default=30)

    cleanup_parser = sub.add_parser(
        "cleanup",
        parents=[common],
        help="Plan/remove only truly empty unreferenced directories",
    )
    cleanup_parser.add_argument("--session", action="append", default=[])
    cleanup_parser.add_argument("--apply", action="store_true")
    cleanup_parser.add_argument("--owner-stopped", action="store_true")

    progress_parser = sub.add_parser("progress", parents=[common], help="Accurate lock-free progress summary")
    progress_parser.add_argument("--deep", action="store_true")

    args = parser.parse_args(argv)
    try:
        if args.command == "inspect":
            report = inspect_journal_root(
                args.journals_dir,
                medallion_db=args.medallion_db,
                manifest_root=args.manifest_root,
                deep=args.deep,
                stale_after_minutes=args.stale_after_minutes,
            )
            output = args.report or Path("reports/medallion/journal-recovery/inspect.json")
            report_path = _write_report(report, output)
            print_progress(report)
            print(f"Report written: {report_path}")
            return 0

        if args.command == "failed":
            report = inspect_journal_root(
                args.journals_dir,
                medallion_db=args.medallion_db,
                manifest_root=args.manifest_root,
                deep=args.deep,
            )
            failures = [
                row for row in report["sessions"]
                if (
                    row.get("action") != "READY_FOR_INGESTION"
                    or (
                        args.deep
                        and (
                            not isinstance(row.get("medallion"), dict)
                            or row["medallion"].get("status") != "INGESTED_AND_RECONCILED"
                        )
                    )
                )
            ]
            filtered_counts: dict[str, int] = {}
            for row in failures:
                action = str(row.get("action", "UNKNOWN"))
                filtered_counts[action] = filtered_counts.get(action, 0) + 1
            filtered = {
                **report,
                "session_count": len(failures),
                "action_counts": filtered_counts,
                "filtered_view": "NOT_READY_FOR_INGESTION",
                "failed_or_blocked_count": len(failures),
                "sessions": failures,
            }
            report_path = _write_report(
                filtered,
                args.report or Path("reports/medallion/journal-recovery/failed.json"),
            )
            print_progress(filtered)
            print(f"Failed / incomplete sessions: {len(failures)}")
            print(f"Report written: {report_path}")
            return 0

        if args.command == "reconcile":
            if args.all and args.session:
                raise JournalRecoveryError("USE_EITHER_RECONCILE_ALL_OR_EXPLICIT_SESSIONS")
            if not args.all and not args.session:
                raise JournalRecoveryError("RECONCILE_REQUIRES_SESSION_OR_ALL")
            if args.all and (_has_symlink_component(args.journals_dir) or not args.journals_dir.is_dir()):
                raise JournalRecoveryError("JOURNAL_ROOT_MISSING_OR_UNSAFE")
            selected = (
                sorted(
                    path for path in args.journals_dir.iterdir()
                    if path.is_dir() and not path.is_symlink()
                )
                if args.all else [_safe_session_child(args.journals_dir, session_id) for session_id in args.session]
            )
            rows: list[dict[str, Any]] = []
            for session_dir in selected:
                final, final_error = _read_object(session_dir / "session_final.json")
                if final_error or final is None:
                    rows.append({
                        "session_id": session_dir.name,
                        "status": "SESSION_FINAL_UNAVAILABLE",
                        "reason": final_error,
                        "decision_eligibility_asserted": False,
                    })
                    continue
                final_status = final.get("status")
                if final_status == "FAILED":
                    rows.append({
                        "session_id": session_dir.name,
                        "status": "FAILED_SESSION_REQUIRES_INTERRUPTED_RECOVERY",
                        "decision_eligibility_asserted": False,
                    })
                    continue
                if final_status == "INTERRUPTED" and not args.allow_interrupted_recovery:
                    rows.append({
                        "session_id": session_dir.name,
                        "status": "INTERRUPTED_RECOVERY_FLAG_REQUIRED",
                        "decision_eligibility_asserted": False,
                    })
                    continue
                try:
                    result = reconcile_capture_session(
                        session_dir=session_dir,
                        medallion_db=args.medallion_db,
                        acknowledgement_manifest_root=args.manifest_root,
                        allow_interrupted_recovery=(
                            final_status == "INTERRUPTED" and args.allow_interrupted_recovery
                        ),
                    )
                except Exception as exc:
                    result = {
                        "session_id": session_dir.name,
                        "status": "RECONCILIATION_ERROR",
                        "error_type": type(exc).__name__,
                        "reason": str(exc)[:512],
                        "decision_eligibility_asserted": False,
                    }
                rows.append(result)
            report = {
                "schema_version": "journal-bronze-reconciliation@1",
                "generated_at_utc": datetime.now(UTC).isoformat(),
                "sessions": rows,
                "summary": {
                    "pass": sum(row.get("status") == "PASS" for row in rows),
                    "blocked": sum(row.get("status") != "PASS" for row in rows),
                },
                "decision_eligibility_asserted": False,
                "live_trading_authority": False,
            }
            report_path = _write_report(
                report,
                args.report or Path("reports/medallion/journal-recovery/reconcile.json"),
            )
            for row in rows:
                print(f"{row.get('session_id','-')}: {row.get('status','UNKNOWN')}")
            print(f"Report written: {report_path}")
            return 0 if report["summary"]["blocked"] == 0 else 2

        if args.command == "rehydrate":
            archive_root = args.archive_root or (args.medallion_db.parent / "archive" / "journals")
            result = rehydrate_archived_segments(
                _safe_session_child(args.journals_dir, args.session),
                archive_root=archive_root,
                manifest_root=args.manifest_root,
                apply=args.apply,
                owner_stopped=args.owner_stopped,
            )
            report_path = _write_report(
                result,
                args.report or Path("reports/medallion/journal-recovery/rehydrate.json"),
            )
            print(f"{result['session_id']}: {result['status']}")
            if result.get("restored_file_count") is not None:
                print(f"  restored files: {result['restored_file_count']}")
            print(f"Report written: {report_path}")
            return 0 if result["status"] in {
                "ALREADY_PRESENT_VERIFIED",
                "DRY_RUN_READY_TO_REHYDRATE",
                "REHYDRATED_FROM_VERIFIED_ARCHIVE",
            } else 2

        if args.command == "recover":
            for session_id in args.session:
                if _SESSION_ID_RE.fullmatch(session_id) is None:
                    raise JournalRecoveryError("INVALID_SESSION_ID")
            if args.apply and not args.owner_stopped:
                raise JournalRecoveryError("--apply requires --owner-stopped")
            rows: list[dict[str, Any]] = []
            for session_id in args.session:
                try:
                    session_dir = _safe_session_child(args.journals_dir, session_id)
                    if args.apply:
                        row = repair_failed_session(
                            session_dir,
                            manifest_root=args.manifest_root,
                            owner_stopped=args.owner_stopped,
                            terminalize_stale_audit=args.terminalize_stale_audit,
                            stale_after_minutes=args.stale_after_minutes,
                        )
                    else:
                        row = assess_session(
                            session_dir,
                            medallion_db=args.medallion_db,
                            manifest_root=args.manifest_root,
                            stale_after_minutes=args.stale_after_minutes,
                        )
                except (JournalRecoveryError, OSError, duckdb.Error, ValueError) as exc:
                    row = {
                        "session_id": session_id,
                        "status": "BLOCKED",
                        "action": "BLOCKED_RECOVERY_ERROR",
                        "error_type": type(exc).__name__,
                        "reason": str(exc)[:512],
                        "decision_eligibility_asserted": False,
                    }
                rows.append(row)
            report = {
                "schema_version": _REPORT_VERSION,
                "mode": "APPLY" if args.apply else "DRY_RUN",
                "sessions": rows,
            }
            output = args.report or Path("reports/medallion/journal-recovery/recover.json")
            report_path = _write_report(report, output)
            for row in rows:
                print(f"{row.get('session_id','-')}: {row.get('action') or row.get('status')}")
            print(f"Report written: {report_path}")
            all_recovered = all(
                row.get("status") == "RECOVERED_TO_INTERRUPTED"
                or row.get("action") == "READY_FOR_INGESTION"
                for row in rows
            )
            return 0 if all_recovered else 2

        if args.command == "audit":
            report = inspect_medallion_orphan_attempts(
                args.db_path, manifest_root=args.manifest_root, stale_after_minutes=args.stale_after_minutes
            )
            output = Path("reports/medallion/journal-recovery/audit.json")
            report_path = _write_report(report, output)
            targets = [row for row in report["candidates"] if row["action"] == "SAFE_TO_CANCEL_STALE_PARENT_ATTEMPT"]
            print(f"Stale eligible parent attempts: {len(targets)}")
            print(f"Report written: {report_path}")
            return 0

        if args.command == "repair-audit":
            if not args.apply:
                report = inspect_medallion_orphan_attempts(
                    args.db_path, manifest_root=args.manifest_root, stale_after_minutes=args.stale_after_minutes
                )
                selected = [row for row in report["candidates"] if row["job_id"] == args.job_id]
                output = {"mode": "DRY_RUN", "selected": selected}
            else:
                output = repair_medallion_orphan_attempt(
                    args.db_path,
                    args.job_id,
                    manifest_root=args.manifest_root,
                    owner_stopped=args.owner_stopped,
                    stale_after_minutes=args.stale_after_minutes,
                )
            report_path = _write_report(
                output,
                Path("reports/medallion/journal-recovery/repair-audit.json"),
            )
            print(output.get("status", "DRY_RUN"))
            print(f"Report written: {report_path}")
            return 0 if output.get("status") in {"CENTRAL_AUDIT_ATTEMPT_CANCELLED"} or args.apply is False else 2

        if args.command == "cleanup":
            if not args.apply:
                report = plan_empty_directory_cleanup(
                    args.journals_dir,
                    medallion_db=args.medallion_db,
                    manifest_root=args.manifest_root,
                )
                output = report
                output["mode"] = "DRY_RUN"
            else:
                if not args.owner_stopped or not args.session:
                    raise JournalRecoveryError("--apply requires --owner-stopped and explicit --session selection")
                output = apply_empty_directory_cleanup(
                    args.journals_dir,
                    set(args.session),
                    medallion_db=args.medallion_db,
                    manifest_root=args.manifest_root,
                    owner_stopped=True,
                )
                output["mode"] = "APPLY"
            report_path = _write_report(
                output,
                args.report or Path("reports/medallion/journal-recovery/cleanup.json"),
            )
            action_count = (
                len(output.get("removed_session_ids", []))
                if args.apply
                else output.get("ready_count", 0)
            )
            print(f"Action count: {action_count}")
            print(f"Report written: {report_path}")
            return 0

        if args.command == "progress":
            report = inspect_journal_root(
                args.journals_dir,
                medallion_db=args.medallion_db,
                manifest_root=args.manifest_root,
                deep=args.deep,
            )
            print_progress(report)
            return 0
    except (JournalRecoveryError, OSError, duckdb.Error, ValueError) as exc:
        parser.exit(2, f"Journal recovery blocked: {type(exc).__name__}: {exc}\n")
    return 2

"""Exact-pinned native option-chain replay from unified Medallion Bronze."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.data_platform.native_option_chain_snapshot import (
    VERSION as CODEC_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    derive_records,
    replay_snapshot,
)

VERSION = "medallion-native-option-chain-bronze-reader@1"
SOURCE = "kite_websocket"
PAYLOAD_FORMAT = CODEC_VERSION
SESSION_COMMAND = "medallion.ingest_kite_session@1"
SEGMENT_COMMAND = "medallion.ingest_kite_segment@1"
IST = ZoneInfo("Asia/Kolkata")


class NativeBronzeRejected(ValueError):
    """Unified Bronze observation or its retained ingestion lineage is invalid."""


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _aware(value: object) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise NativeBronzeRejected("NATIVE_BRONZE_AWARE_CLOCK_REQUIRED")
    return value.astimezone(UTC)


def _job_history(conn: Any, job_id: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        """
        SELECT event_index, state, recorded_at, reason_code
        FROM medallion_audit.job_events
        WHERE job_id = ?
        ORDER BY event_index
        """,
        [job_id],
    ).fetchall()


def _segment_cache_key(session_id: str, batch_key: str) -> tuple[str, str]:
    """Scope cached segment validation to its session as well as batch key."""
    return session_id, batch_key


def _verify_job(conn: Any, job_id: str, *, command: str, parent_job_id: str | None) -> tuple[Any, ...]:
    rows = conn.execute(
        """
        SELECT job_id, parent_job_id, command_name, actor_id, scope_ref,
               code_revision, config_hash, created_at
        FROM medallion_audit.jobs
        WHERE job_id = ?
        """,
        [job_id],
    ).fetchall()
    if len(rows) != 1:
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_MISSING_OR_AMBIGUOUS")
    row = rows[0]
    history = _job_history(conn, job_id)
    if (
        row[1] != parent_job_id
        or row[2] != command
        or not all(isinstance(value, str) and value for value in (row[3], row[4], row[5], row[6]))
        or [(item[0], item[1], item[3]) for item in history]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_NOT_SUCCEEDED")
    clocks = [_aware(row[7]), *(_aware(item[2]) for item in history)]
    if clocks != sorted(clocks):
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_CLOCK_ORDER_INVALID")
    return row


def _verify_session_attempt_job(
    conn: Any,
    job_id: str,
) -> tuple[tuple[Any, ...], datetime, datetime]:
    """Verify a terminal session attempt that may have committed valid segments.

    Recovery attempts have their own immutable plan manifests. Their scope pins
    must be well-formed, but must not be compared with the final receipt's
    manifest pin, which identifies only the final successful attempt.
    """
    rows = conn.execute(
        """
        SELECT job_id, parent_job_id, command_name, actor_id, scope_ref,
               code_revision, config_hash, created_at
        FROM medallion_audit.jobs
        WHERE job_id = ?
        """,
        [job_id],
    ).fetchall()
    if len(rows) != 1:
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_MISSING_OR_AMBIGUOUS")
    row = rows[0]
    history = _job_history(conn, job_id)
    if (
        row[1] is not None
        or row[2] != SESSION_COMMAND
        or not all(isinstance(value, str) and value for value in (row[3], row[4], row[5], row[6]))
        or not isinstance(row[4], str)
        or not row[4].startswith("sha256:")
        or len(row[4]) != 71
        or any(char not in "0123456789abcdef" for char in row[4][7:])
        or len(history) != 3
        or (history[0][0], history[0][1], history[0][3]) != (1, "PLANNED", None)
        or (history[1][0], history[1][1], history[1][3]) != (2, "RUNNING", None)
        or history[2][0] != 3
        or history[2][1] not in {"SUCCEEDED", "FAILED", "CANCELLED"}
        or (
            history[2][1] == "SUCCEEDED" and history[2][3] is not None
        )
        or (
            history[2][1] == "FAILED" and history[2][3] != "EXECUTION_ERROR"
        )
        or (
            history[2][1] == "CANCELLED" and history[2][3] != "INTERRUPTED"
        )
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_NOT_TERMINAL")
    clocks = [_aware(row[7]), _aware(history[0][2]), _aware(history[1][2]), _aware(history[2][2])]
    if clocks != sorted(clocks):
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_CLOCK_ORDER_INVALID")
    return row, clocks[1], clocks[3]


def _read_migrated_sidecar_recording(
    conn: Any,
    row: tuple[Any, ...],
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
) -> tuple[str, bytes]:
    """Verify a legacy sidecar import using its immutable migration receipt."""
    (
        event_id,
        stored_envelope_hash,
        ingest_sequence,
        source,
        session_id,
        source_record_id,
        received_at,
        recorded_at,
        exchange_ts,
        payload_value,
        payload_hash,
        payload_format,
        origin_kind,
        envelope_json,
        batch_key,
        job_id,
    ) = row
    if (
        source != "native_option_chain_snapshot_artifact"
        or payload_format != CODEC_VERSION
        or origin_kind not in {"live_provider", "historical_import"}
        or not isinstance(session_id, str)
        or not session_id
        or not isinstance(source_record_id, str)
        or not source_record_id
        or type(ingest_sequence) is not int
        or ingest_sequence < 1
        or not isinstance(payload_value, (bytes, bytearray))
        or not isinstance(envelope_json, str)
        or _sha(envelope_json.encode("utf-8")) != envelope_hash
        or _sha(bytes(payload_value)) != payload_hash
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_SOURCE_CONTRACT_INVALID")
    payload = bytes(payload_value)
    try:
        envelope = json.loads(envelope_json)
        document = replay_snapshot(payload, expected_snapshot_id=snapshot_id)
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_CODEC_REJECTED") from exc
    snapshot = document.get("snapshot")
    if not isinstance(snapshot, dict):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_SNAPSHOT_REQUIRED")
    expected_event_id = _sha(_canonical([source, session_id, source_record_id]))
    if (
        _canonical(envelope).decode("utf-8") != envelope_json
        or envelope.get("envelope_version") != 1
        or _aware(received_at) != _aware(datetime.fromisoformat(str(envelope["received_at"])))
        or (
            exchange_ts is not None
            and _aware(exchange_ts) != _aware(datetime.fromisoformat(str(envelope["exchange_ts"])))
        )
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_ENVELOPE_CLOCK_MISMATCH")
    if (
        event_id != expected_event_id
        or document.get("source_label") != source_label
        or envelope.get("source") != source
        or envelope.get("capture_session_id") != session_id
        or envelope.get("source_record_id") != source_record_id
        or envelope.get("payload_hash") != payload_hash
        or envelope.get("payload_format") != payload_format
        or envelope.get("origin_kind") != origin_kind
        or envelope.get("instrument_ref")
        not in (
            None,
            f"{snapshot['underlying']}:{snapshot['expiry']}",
        )
        or _aware(received_at) != _aware(datetime.fromisoformat(str(snapshot["ts"])))
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_SOURCE_IDENTITY_MISMATCH")
    receipts = conn.execute(
        """
        SELECT source_database_sha256, source_recording_fingerprint,
               source_batch_fingerprint, target_batch_key, target_batch_fingerprint,
               target_first_job_id, migration_job_id, status
        FROM medallion_audit.native_iv30_bronze_migrations
        WHERE source_capture_event_id=? AND source_envelope_hash=?
        """,
        [capture_event_id, envelope_hash],
    ).fetchall()
    if len(receipts) != 1:
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATION_RECEIPT_MISSING_OR_AMBIGUOUS")
    (
        source_database_sha256,
        fingerprint,
        source_batch_fingerprint,
        receipt_batch_key,
        batch_fingerprint,
        target_job_id,
        migration_job_id,
        status,
    ) = receipts[0]
    if not isinstance(migration_job_id, str) or not isinstance(target_job_id, str):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATION_AUDIT_ID_INVALID")
    migration_job = _verify_job(
        conn,
        migration_job_id,
        command="migration.native_iv30_bronze@1",
        parent_job_id=None,
    )
    target_job = _verify_job(
        conn,
        target_job_id,
        command="migration.native_iv30_bronze@1",
        parent_job_id=None,
    )
    expected_migration_config = _sha(_canonical([source_database_sha256, fingerprint, source_batch_fingerprint]))
    if (
        status != "MIGRATED"
        or receipt_batch_key != batch_key
        or target_job_id != job_id
        or not isinstance(source_database_sha256, str)
        or len(source_database_sha256) != 64
        or any(char not in "0123456789abcdef" for char in source_database_sha256)
        or not isinstance(fingerprint, str)
        or len(fingerprint) != 64
        or migration_job[0] != migration_job_id
        or target_job[0] != target_job_id
        or migration_job[6] != expected_migration_config
        or target_job[6] != expected_migration_config
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATION_RECEIPT_INVALID")
    batch = conn.execute(
        "SELECT batch_fingerprint, job_id FROM bronze.ingest_batches WHERE batch_key=?",
        [batch_key],
    ).fetchall()
    if batch != [(batch_fingerprint, job_id)]:
        raise NativeBronzeRejected("NATIVE_BRONZE_MIGRATED_BATCH_RECEIPT_MISMATCH")
    return fingerprint, payload


def _read_recording_bytes_unchecked(
    conn: Any,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    validation_cache: dict[str, Any] | None = None,
    event_row: tuple[Any, ...] | None = None,
) -> tuple[str, bytes]:
    """Read one native snapshot and verify unified Bronze, session, segment and audit pins."""

    for value in (source_label, snapshot_id, capture_event_id, envelope_hash):
        if not isinstance(value, str) or not value.strip():
            raise NativeBronzeRejected("NATIVE_BRONZE_EXACT_PINS_REQUIRED")
    if any(
        len(value) != 64 or any(char not in "0123456789abcdef" for char in value)
        for value in (snapshot_id, capture_event_id, envelope_hash)
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_HASH_PIN_INVALID")

    if event_row is None:
        rows = conn.execute(
            """
            SELECT capture_event_id, envelope_hash, ingest_sequence, source,
                   capture_session_id, source_record_id, received_at, recorded_at,
                   exchange_ts, payload, payload_hash, payload_format, origin_kind,
                   envelope_json, first_batch_key, first_job_id
            FROM bronze.event_variants
            WHERE capture_event_id = ?
            """,
            [capture_event_id],
        ).fetchall()
        if len(rows) != 1:
            raise NativeBronzeRejected("NATIVE_BRONZE_EVENT_MISSING_OR_CONFLICTED")
        row = rows[0]
    else:
        if len(event_row) != 16 or event_row[0] != capture_event_id:
            raise NativeBronzeRejected("NATIVE_BRONZE_EVENT_MISSING_OR_CONFLICTED")
        row = event_row
    (
        event_id,
        stored_envelope_hash,
        ingest_sequence,
        source,
        session_id,
        source_record_id,
        received_at,
        recorded_at,
        exchange_ts,
        payload_value,
        payload_hash,
        payload_format,
        origin_kind,
        envelope_json,
        batch_key,
        child_job_id,
    ) = row
    if stored_envelope_hash != envelope_hash:
        raise NativeBronzeRejected("NATIVE_BRONZE_EVENT_ENVELOPE_INVALID")
    if source == "native_option_chain_snapshot_artifact":
        return _read_migrated_sidecar_recording(
            conn,
            row,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
        )
    if (
        source != SOURCE
        or not isinstance(session_id, str)
        or not session_id
        or not isinstance(source_record_id, str)
        or not source_record_id
        or type(ingest_sequence) is not int
        or ingest_sequence <= 0
        or payload_format != PAYLOAD_FORMAT
        or origin_kind != "live_provider"
        or not isinstance(payload_value, (bytes, bytearray))
        or not isinstance(envelope_json, str)
        or _sha(envelope_json.encode("utf-8")) != envelope_hash
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_EVENT_ENVELOPE_INVALID")
    payload = bytes(payload_value)
    if not payload or _sha(payload) != payload_hash:
        raise NativeBronzeRejected("NATIVE_BRONZE_PAYLOAD_HASH_MISMATCH")
    try:
        envelope = json.loads(envelope_json)
        snapshot_doc = replay_snapshot(payload, expected_snapshot_id=snapshot_id)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
        raise NativeBronzeRejected("NATIVE_BRONZE_NATIVE_CODEC_REJECTED") from exc
    if not isinstance(envelope, dict) or _canonical(envelope).decode("utf-8") != envelope_json:
        raise NativeBronzeRejected("NATIVE_BRONZE_ENVELOPE_NOT_CANONICAL")
    expected_event_id = _sha(_canonical([source, session_id, source_record_id]))
    snapshot = snapshot_doc.get("snapshot")
    if not isinstance(snapshot, dict):
        raise NativeBronzeRejected("NATIVE_BRONZE_SNAPSHOT_REQUIRED")
    expected_source_label = f"kite_live_option_chain:{session_id}:{snapshot.get('ts')}:{snapshot.get('expiry')}"
    source_time = _aware(datetime.fromisoformat(str(snapshot.get("ts"))))
    if (
        event_id != expected_event_id
        or snapshot_doc.get("source_label") != source_label
        or source_label != expected_source_label
        or envelope.get("source") != source
        or envelope.get("capture_session_id") != session_id
        or envelope.get("source_record_id") != source_record_id
        or envelope.get("payload_hash") != payload_hash
        or envelope.get("payload_format") != payload_format
        or envelope.get("origin_kind") != origin_kind
        or envelope.get("instrument_ref") != f"{snapshot.get('underlying')}:{snapshot.get('expiry')}"
        or _aware(received_at) != source_time
        or (exchange_ts is not None and _aware(exchange_ts) != source_time)
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_SOURCE_IDENTITY_MISMATCH")

    cache = validation_cache if validation_cache is not None else {}
    sessions = cache.setdefault("sessions", {})
    segments = cache.setdefault("segments", {})
    cache_stats = cache.setdefault(
        "stats",
        {
            "session_cache_hits": 0,
            "session_cache_misses": 0,
            "segment_cache_hits": 0,
            "segment_cache_misses": 0,
        },
    )

    session_entry = sessions.get(session_id)
    if session_entry is None:
        cache_stats["session_cache_misses"] += 1
    else:
        cache_stats["session_cache_hits"] += 1
    if session_entry is not None and "error" in session_entry:
        raise NativeBronzeRejected(str(session_entry["error"]))
    if session_entry is None:
        try:
            receipts = conn.execute(
                """
                SELECT ingestion_job_id, manifest_sha256, segment_count, record_count, ingested_at
                FROM medallion_audit.capture_session_receipts
                WHERE capture_session_id = ?
                """,
                [session_id],
            ).fetchall()
            if len(receipts) != 1:
                raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_RECEIPT_MISSING_OR_AMBIGUOUS")
            parent_job_id, plan_hash, segment_count, record_count, ingested_at = receipts[0]
            if (
                not isinstance(plan_hash, str)
                or len(plan_hash) != 64
                or type(segment_count) is not int
                or segment_count < 1
                or type(record_count) is not int
                or record_count < 1
            ):
                raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_RECEIPT_INVALID")
            session_counts = conn.execute(
                """
                SELECT count(DISTINCT first_batch_key), count(*)
                FROM bronze.event_variants
                WHERE capture_session_id = ?
                  AND source = ?
                """,
                [session_id, SOURCE],
            ).fetchone()
            if session_counts != (segment_count, record_count):
                raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_COUNTS_MISMATCH")
            parent = _verify_job(conn, parent_job_id, command=SESSION_COMMAND, parent_job_id=None)
            if parent[4] != "sha256:" + plan_hash:
                raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_PLAN_PIN_MISMATCH")
            parent_history = _job_history(conn, parent_job_id)
            if len(parent_history) != 3:
                raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_NOT_SUCCEEDED")
            session_entry = {
                "parent_job_id": parent_job_id,
                "plan_hash": plan_hash,
                "segment_count": segment_count,
                "record_count": record_count,
                "ingested_at": _aware(ingested_at),
                "parent": parent,
                "parent_succeeded_at": _aware(parent_history[2][2]),
            }
            sessions[session_id] = session_entry
        except NativeBronzeRejected as exc:
            sessions[session_id] = {"error": str(exc)}
            raise

    parent_job_id = session_entry["parent_job_id"]
    plan_hash = session_entry["plan_hash"]
    segment_count = session_entry["segment_count"]
    record_count = session_entry["record_count"]
    ingested_at = session_entry["ingested_at"]
    parent = session_entry["parent"]
    parent_succeeded_at = session_entry["parent_succeeded_at"]

    if parent[4] != "sha256:" + plan_hash:
        raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_PLAN_PIN_MISMATCH")

    # Cache keys include both session and batch. A malformed row that points
    # across sessions must never reuse another session's verified segment.
    segment_cache_key = _segment_cache_key(session_id, batch_key)
    segment_entry = segments.get(segment_cache_key)
    if segment_entry is None:
        cache_stats["segment_cache_misses"] += 1
    else:
        cache_stats["segment_cache_hits"] += 1
    if segment_entry is not None and "error" in segment_entry:
        raise NativeBronzeRejected(str(segment_entry["error"]))
    if segment_entry is None:
        try:
            if not isinstance(batch_key, str) or not batch_key.startswith(f"kite:{session_id}:"):
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_IDENTITY_INVALID")
            segment_identity = batch_key.removeprefix(f"kite:{session_id}:")
            if ":" not in segment_identity:
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_IDENTITY_INVALID")
            segment_name, segment_hash = segment_identity.rsplit(":", 1)
            if len(segment_hash) != 64 or any(char not in "0123456789abcdef" for char in segment_hash):
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_IDENTITY_INVALID")
            # A session can require multiple ingestion attempts after a partial
            # segment commit. The attempt that first wrote an immutable segment
            # may subsequently fail while processing a later segment. Validate
            # its terminal audit history and sealed-manifest pin, while the
            # segment child job and its committed batch must independently
            # prove successful completion.
            segment_parent_rows = conn.execute(
                "SELECT parent_job_id FROM medallion_audit.jobs WHERE job_id = ?",
                [child_job_id],
            ).fetchall()
            if len(segment_parent_rows) != 1 or not isinstance(segment_parent_rows[0][0], str):
                raise NativeBronzeRejected("NATIVE_BRONZE_SEGMENT_PARENT_JOB_MISSING_OR_AMBIGUOUS")
            segment_parent_job_id = segment_parent_rows[0][0]
            (
                segment_parent,
                segment_parent_running_at,
                segment_parent_terminal_at,
            ) = _verify_session_attempt_job(
                conn,
                segment_parent_job_id,
            )
            child = _verify_job(
                conn,
                child_job_id,
                command=SEGMENT_COMMAND,
                parent_job_id=segment_parent_job_id,
            )
            expected_child_scope = "sha256:" + _sha(
                _canonical(
                    {
                        "session_id": session_id,
                        "segment": segment_name,
                        "sha256": segment_hash,
                    }
                )
            )
            if child[4] != expected_child_scope:
                raise NativeBronzeRejected("NATIVE_BRONZE_SEGMENT_AUDIT_SCOPE_MISMATCH")

            batch_rows = conn.execute(
                """
                SELECT batch_fingerprint, input_file_hash, input_events, inserted_variants,
                       exact_retries, conflict_variants, last_sequence, job_id, committed_at
                FROM bronze.ingest_batches
                WHERE batch_key = ?
                """,
                [batch_key],
            ).fetchall()
            if len(batch_rows) != 1:
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_RECEIPT_MISSING_OR_AMBIGUOUS")
            batch = batch_rows[0]
            batch_events = conn.execute(
                """
                SELECT capture_event_id, envelope_hash, ingest_sequence, first_job_id
                FROM bronze.event_variants
                WHERE first_batch_key = ?
                ORDER BY ingest_sequence
                """,
                [batch_key],
            ).fetchall()
            artifacts = conn.execute(
                """
                SELECT artifact_bytes, first_job_id, recorded_at
                FROM bronze.input_artifacts
                WHERE artifact_hash = ?
                """,
                [batch[1]],
            ).fetchall()
            if (
                batch[1] != segment_hash
                or batch[7] != child_job_id
                or child[1] != segment_parent_job_id
                or type(batch[2]) is not int
                or batch[2] != len(batch_events)
                or batch[3] != len(batch_events)
                or batch[4] != 0
                or batch[5] != 0
                or not batch_events
                or any(item[3] != child_job_id for item in batch_events)
                or len(artifacts) != 1
                or _sha(bytes(artifacts[0][0])) != batch[1]
                or artifacts[0][1] != child_job_id
            ):
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_LINEAGE_INVALID")
            expected_batch_fingerprint = _sha(
                _canonical(
                    {
                        "input_file_hash": batch[1],
                        "events": [(item[0], item[1]) for item in batch_events],
                    }
                )
            )
            if batch[0] != expected_batch_fingerprint:
                raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_FINGERPRINT_MISMATCH")
            child_history = _job_history(conn, child_job_id)
            if len(child_history) != 3:
                raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_JOB_NOT_SUCCEEDED")
            segment_entry = {
                "segment_parent": segment_parent,
                "segment_parent_running_at": segment_parent_running_at,
                "segment_parent_terminal_at": segment_parent_terminal_at,
                "child": child,
                "batch": batch,
                "batch_events": batch_events,
                "event_ids": {item[0] for item in batch_events},
                "batch_committed_at": _aware(batch[8]),
                "artifact_sha256": _sha(bytes(artifacts[0][0])),
                "artifact_first_job_id": artifacts[0][1],
                "artifact_recorded_at": _aware(artifacts[0][2]),
                "child_running_at": _aware(child_history[1][2]),
                "child_succeeded_at": _aware(child_history[2][2]),
            }
            segments[segment_cache_key] = segment_entry
        except NativeBronzeRejected as exc:
            segments[segment_cache_key] = {"error": str(exc)}
            raise

    child = segment_entry["child"]
    batch = segment_entry["batch"]
    batch_events = segment_entry["batch_events"]
    if event_id not in segment_entry["event_ids"]:
        raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_FINGERPRINT_MISMATCH")
    segment_parent = segment_entry["segment_parent"]
    segment_parent_running_at = segment_entry["segment_parent_running_at"]
    segment_parent_terminal_at = segment_entry["segment_parent_terminal_at"]
    if batch[7] != child_job_id or child[1] != segment_parent[0]:
        raise NativeBronzeRejected("NATIVE_BRONZE_BATCH_LINEAGE_INVALID")

    event_recorded_at = _aware(recorded_at)
    batch_committed_at = segment_entry["batch_committed_at"]
    artifact_recorded_at = segment_entry["artifact_recorded_at"]
    child_running_at = segment_entry["child_running_at"]
    child_succeeded_at = segment_entry["child_succeeded_at"]
    session_ingested_at = ingested_at
    if not (
        segment_parent_running_at <= child_running_at
        and child_running_at <= event_recorded_at <= batch_committed_at <= child_succeeded_at
        and child_succeeded_at <= segment_parent_terminal_at
        and artifact_recorded_at <= batch_committed_at
        and parent_succeeded_at <= session_ingested_at
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_AUDIT_DATA_CLOCK_ORDER_INVALID")
    if record_count < 1 or segment_count < 1:
        raise NativeBronzeRejected("NATIVE_BRONZE_SESSION_COUNTS_INVALID")

    metadata = {
        "version": VERSION,
        "event": [
            event_id,
            envelope_hash,
            ingest_sequence,
            source,
            session_id,
            source_record_id,
            _aware(received_at).isoformat(),
            _aware(recorded_at).isoformat(),
            _aware(exchange_ts).isoformat() if exchange_ts is not None else None,
            payload_hash,
            payload_format,
            origin_kind,
            envelope_json,
        ],
        "snapshot_id": snapshot_id,
        "session_receipt": [parent_job_id, plan_hash, segment_count, record_count, _aware(ingested_at).isoformat()],
        "parent_job": [parent[0], parent[2], parent[4], parent[5], parent[6]],
        "segment_parent_job": [
            segment_parent[0], segment_parent[2], segment_parent[4], segment_parent[5], segment_parent[6]
        ],
        "child_job": [child[0], child[1], child[2], child[4], child[5], child[6]],
        "batch": [*batch[:8], _aware(batch[8]).isoformat()],
        "batch_events": [(item[0], item[1], item[2]) for item in batch_events],
        "artifact": [
            batch[1],
            segment_entry["artifact_sha256"],
            segment_entry["artifact_first_job_id"],
            artifact_recorded_at.isoformat(),
        ],
    }
    return _sha(_canonical(metadata)), payload


def read_recording_bytes(
    conn: Any,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
) -> tuple[str, bytes]:
    """Read one exact recording in a read-only, transactionally consistent snapshot."""
    readonly = conn.execute("SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()").fetchall()
    if readonly != [(True,)]:
        raise NativeBronzeRejected("NATIVE_BRONZE_READONLY_READER_REQUIRED")
    conn.execute("BEGIN TRANSACTION")
    try:
        result = _read_recording_bytes_unchecked(
            conn,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
        )
        conn.execute("COMMIT")
        return result
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def read_option_chain_snapshot_bronze(
    conn: Any,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    expected_recording_fingerprint: str,
) -> tuple[bytes, ...]:
    """Return canonical option records only when all unified Bronze pins match."""
    if (
        not isinstance(expected_recording_fingerprint, str)
        or len(expected_recording_fingerprint) != 64
        or any(char not in "0123456789abcdef" for char in expected_recording_fingerprint)
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_RECORDING_FINGERPRINT_REQUIRED")
    fingerprint, payload = read_recording_bytes(
        conn,
        source_label=source_label,
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
    )
    if fingerprint != expected_recording_fingerprint:
        raise NativeBronzeRejected("NATIVE_BRONZE_RECORDING_FINGERPRINT_MISMATCH")
    return derive_records(
        payload,
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
    )


def read_option_chain_snapshot_bronze_owner(
    conn: Any,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    expected_recording_fingerprint: str,
) -> tuple[bytes, ...]:
    """Verify exact native Bronze pins through the sole owner's writable connection.

    The Medallion owner serializes all writes, so this reader does not manage
    transaction boundaries or open a competing database connection.
    """
    if (
        not isinstance(expected_recording_fingerprint, str)
        or len(expected_recording_fingerprint) != 64
        or any(char not in "0123456789abcdef" for char in expected_recording_fingerprint)
    ):
        raise NativeBronzeRejected("NATIVE_BRONZE_RECORDING_FINGERPRINT_REQUIRED")
    fingerprint, payload = _read_recording_bytes_unchecked(
        conn,
        source_label=source_label,
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
    )
    if fingerprint != expected_recording_fingerprint:
        raise NativeBronzeRejected("NATIVE_BRONZE_RECORDING_FINGERPRINT_MISMATCH")
    return derive_records(
        payload,
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
    )


def latest_snapshot_cohort_pins_owner(conn: Any, *, underlying: str, session_day: date) -> dict[str, Any] | None:
    """Return exact owner-verified pins for the newest complete timestamp cohort.

    Only snapshots already committed through a closed, audited capture session
    are eligible. The helper never reads operational market_data or chooses
    across different observation timestamps.
    """
    if (
        not isinstance(underlying, str)
        or not underlying.strip()
        or underlying.strip() != underlying
        or not isinstance(session_day, date)
        or isinstance(session_day, datetime)
    ):
        raise ValueError("NATIVE_BRONZE_COHORT_IDENTITY_REQUIRED")
    start = datetime.combine(session_day, time.min, tzinfo=IST).astimezone(UTC)
    end = start + timedelta(days=1)
    latest_row = conn.execute(
        """
        SELECT max(received_at)
        FROM bronze.event_variants
        WHERE source=? AND payload_format=? AND origin_kind='live_provider'
          AND received_at>=? AND received_at<?
          AND json_extract_string(decode(payload), '$.snapshot.underlying')=?
        """,
        [SOURCE, PAYLOAD_FORMAT, start, end, underlying],
    ).fetchone()
    if latest_row is None or latest_row[0] is None:
        return None
    latest_received_at = _aware(latest_row[0])
    rows = conn.execute(
        """
        SELECT capture_event_id, envelope_hash, payload
        FROM bronze.event_variants
        WHERE source=? AND payload_format=? AND origin_kind='live_provider'
          AND received_at=?
          AND json_extract_string(decode(payload), '$.snapshot.underlying')=?
        ORDER BY ingest_sequence
        """,
        [SOURCE, PAYLOAD_FORMAT, latest_received_at, underlying],
    ).fetchall()
    pins: dict[str, dict[str, str]] = {}
    market_open_for_cohort: bool | None = None
    for capture_event_id, envelope_hash, payload_value in rows:
        if not isinstance(payload_value, (bytes, bytearray)):
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_PAYLOAD_INVALID")
        payload = bytes(payload_value)
        snapshot_digest = _sha(payload)
        try:
            document = replay_snapshot(payload, expected_snapshot_id=snapshot_digest)
        except (TypeError, ValueError) as exc:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_CODEC_REJECTED") from exc
        snapshot = document.get("snapshot")
        if not isinstance(snapshot, dict) or snapshot.get("underlying") != underlying:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_SNAPSHOT_REQUIRED")
        try:
            snapshot_at = datetime.fromisoformat(str(snapshot["ts"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_CLOCK_INVALID") from exc
        if snapshot_at.tzinfo is None or snapshot_at.utcoffset() is None:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_CLOCK_INVALID")
        snapshot_at = snapshot_at.astimezone(UTC)
        if snapshot_at != latest_received_at or snapshot_at.astimezone(IST).date() != session_day:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_CLOCK_MISMATCH")
        expiry = snapshot.get("expiry")
        source_label = document.get("source_label")
        market_open = snapshot.get("is_market_open")
        if not isinstance(expiry, str) or not isinstance(source_label, str) or type(market_open) is not bool:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_SOURCE_IDENTITY_INVALID")
        fingerprint, retained = _read_recording_bytes_unchecked(
            conn,
            source_label=source_label,
            snapshot_id=snapshot_digest,
            capture_event_id=str(capture_event_id),
            envelope_hash=str(envelope_hash),
        )
        if retained != payload:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_RETAINED_BYTES_MISMATCH")
        if market_open_for_cohort is not None and market_open_for_cohort is not market_open:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_SESSION_FLAG_MISMATCH")
        market_open_for_cohort = market_open
        if expiry in pins:
            raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_DUPLICATE_EXPIRY")
        pins[expiry] = {
            "source_label": source_label,
            "snapshot_id": snapshot_digest,
            "capture_event_id": str(capture_event_id),
            "envelope_hash": str(envelope_hash),
            "expected_recording_fingerprint": fingerprint,
        }
    if not 1 <= len(pins) <= 16 or market_open_for_cohort is None:
        raise NativeBronzeRejected("NATIVE_BRONZE_COHORT_EXPIRY_BOUND")
    return {
        "underlying": underlying,
        "as_of": latest_received_at.isoformat(),
        "is_market_open": market_open_for_cohort,
        "pins": [pins[key] for key in sorted(pins)],
        "decision_eligibility_asserted": False,
    }


def read_recording_owner(
    conn: Any,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    validation_cache: dict[str, Any] | None = None,
    event_row: tuple[Any, ...] | None = None,
) -> tuple[str, bytes]:
    """Verify and return an exact native recording using the owner connection.

    The returned fingerprint is computed from the complete Bronze/session/
    segment/audit lineage; callers must retain it with their Silver lineage.
    """
    return _read_recording_bytes_unchecked(
        conn,
        source_label=source_label,
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
        validation_cache=validation_cache,
        event_row=event_row,
    )

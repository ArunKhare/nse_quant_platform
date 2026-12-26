"""Owner-controlled import of immutable native Kite option-chain artifacts."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform import medallion_native_option_chain_silver
from nse_quant.data_platform.json_codec import (
    loads,
    sha256_hex,
)
from nse_quant.data_platform.native_option_chain_snapshot import replay_snapshot, snapshot_id
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    CODEC_VERSION as NATIVE_ARTIFACT_PAYLOAD_FORMAT,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    COMMAND as NATIVE_ARTIFACT_COMMAND,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    SOURCE as NATIVE_ARTIFACT_SOURCE,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    capture_option_chain_snapshot,
    preserve_option_chain_snapshot,
    read_recording_bytes,
    scope_id,
)

MANIFEST_FORMAT = "kite_native_iv30_option_chain_raw_artifact_handoff"
MANIFEST_MODE = "immutable_raw_payload_export"
PROVENANCE_TABLE = "medallion_audit.native_option_chain_handoff_provenance"


def _sha(raw: bytes) -> str:
    return sha256_hex(raw)


def _aware(value: object, *, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"NATIVE_HANDOFF_{field}_CLOCK_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"NATIVE_HANDOFF_{field}_CLOCK_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"NATIVE_HANDOFF_{field}_CLOCK_INVALID")
    return parsed.astimezone(UTC)


def _preflight(manifest_path: Path) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], bytes, str, datetime]]]:
    if manifest_path.is_symlink() or manifest_path.parent.is_symlink():
        raise ValueError("NATIVE_HANDOFF_MANIFEST_SYMLINK_REJECTED")
    resolved_manifest = manifest_path.resolve(strict=True)
    root = resolved_manifest.parent
    if root.is_symlink():
        raise ValueError("NATIVE_HANDOFF_ROOT_SYMLINK_REJECTED")
    manifest = json.loads(resolved_manifest.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or manifest.get("format") != MANIFEST_FORMAT
        or manifest.get("mode") != MANIFEST_MODE
        or manifest.get("hash_algorithm") != "SHA-256"
        or manifest.get("source_database_modified") is not False
        or manifest.get("destination_database_modified") is not False
        or not isinstance(manifest.get("artifacts"), list)
        or type(manifest.get("artifact_count")) is not int
        or manifest["artifact_count"] < 1
        or manifest["artifact_count"] != len(manifest["artifacts"])
        or type(manifest.get("total_bytes")) is not int
        or manifest["total_bytes"] < 0
    ):
        raise ValueError("NATIVE_HANDOFF_MANIFEST_CONTRACT_INVALID")
    prepared: list[tuple[dict[str, Any], bytes, str, datetime]] = []
    seen_hashes: set[str] = set()
    seen_labels: set[str] = set()
    seen_batch_keys: set[str] = set()
    total_bytes = 0
    for entry in manifest["artifacts"]:
        if not isinstance(entry, dict):
            raise ValueError("NATIVE_HANDOFF_ENTRY_INVALID")
        digest = entry.get("artifact_hash")
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("NATIVE_HANDOFF_ARTIFACT_HASH_INVALID")
        if digest in seen_hashes or entry.get("sha256") != digest:
            raise ValueError("NATIVE_HANDOFF_DUPLICATE_OR_MISMATCHED_HASH")
        seen_hashes.add(digest)
        relative = entry.get("relative_path")
        if not isinstance(relative, str):
            raise ValueError("NATIVE_HANDOFF_RELATIVE_PATH_REQUIRED")
        relative_path = Path(relative)
        if relative_path.is_absolute() or len(relative_path.parts) != 1 or relative_path.name in {"", ".", ".."}:
            raise ValueError("NATIVE_HANDOFF_PATH_ESCAPE_REJECTED")
        artifact_path = root / relative_path
        if artifact_path.is_symlink():
            raise ValueError("NATIVE_HANDOFF_ARTIFACT_SYMLINK_REJECTED")
        resolved_artifact = artifact_path.resolve(strict=True)
        if resolved_artifact.parent != root:
            raise ValueError("NATIVE_HANDOFF_PATH_ESCAPE_REJECTED")
        if type(entry.get("bytes")) is not int or entry["bytes"] < 0:
            raise ValueError("NATIVE_HANDOFF_ARTIFACT_BYTE_COUNT_INVALID")
        raw = resolved_artifact.read_bytes()
        if len(raw) != entry["bytes"] or _sha(raw) != digest:
            raise ValueError("NATIVE_HANDOFF_ARTIFACT_INTEGRITY_FAILED")
        try:
            document = loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("NATIVE_HANDOFF_ARTIFACT_JSON_INVALID") from exc
        source_label = document.get("source_label") if isinstance(document, dict) else None
        if not isinstance(source_label, str) or not source_label.strip() or source_label in seen_labels:
            raise ValueError("NATIVE_HANDOFF_SOURCE_LABEL_INVALID_OR_DUPLICATE")
        seen_labels.add(source_label)
        canonical_payload = capture_option_chain_snapshot(raw, source_label=source_label)
        if canonical_payload != raw or snapshot_id(canonical_payload) != digest:
            raise ValueError("NATIVE_HANDOFF_CANONICAL_SNAPSHOT_IDENTITY_FAILED")
        decoded = replay_snapshot(raw, expected_snapshot_id=digest)
        snapshot = decoded["snapshot"]
        imported_at = _aware(snapshot.get("ts"), field="SNAPSHOT")
        for required in ("first_job_id", "source_batch_key", "source_input_file_hash", "source_job_id"):
            if not isinstance(entry.get(required), str) or not entry[required]:
                raise ValueError(f"NATIVE_HANDOFF_{required.upper()}_MISSING")
        if entry["source_batch_key"] in seen_batch_keys:
            raise ValueError("NATIVE_HANDOFF_DUPLICATE_SOURCE_BATCH_KEY")
        seen_batch_keys.add(entry["source_batch_key"])
        if entry["source_input_file_hash"] != digest:
            raise ValueError("NATIVE_HANDOFF_SOURCE_INPUT_HASH_MISMATCH")
        for field in (
            "source_input_events",
            "source_inserted_variants",
            "source_exact_retries",
            "source_conflict_variants",
            "source_last_sequence",
        ):
            if type(entry.get(field)) is not int or entry[field] < 0:
                raise ValueError(f"NATIVE_HANDOFF_{field.upper()}_INVALID")
        _aware(entry.get("recorded_at"), field="RECORDED_AT")
        _aware(entry.get("source_batch_committed_at"), field="BATCH_COMMITTED_AT")
        total_bytes += len(raw)
        prepared.append((entry, raw, source_label, imported_at))
    if total_bytes != manifest.get("total_bytes"):
        raise ValueError("NATIVE_HANDOFF_TOTAL_BYTES_MISMATCH")
    return manifest["artifacts"], prepared


def _ensure_provenance_table(conn: Any) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {PROVENANCE_TABLE} (
            artifact_hash VARCHAR PRIMARY KEY,
            source_label VARCHAR NOT NULL,
            source_recorded_at VARCHAR NOT NULL,
            source_first_job_id VARCHAR NOT NULL,
            source_batch_key VARCHAR NOT NULL,
            source_input_file_hash VARCHAR NOT NULL,
            source_input_events BIGINT NOT NULL,
            source_inserted_variants BIGINT NOT NULL,
            source_exact_retries BIGINT NOT NULL,
            source_conflict_variants BIGINT NOT NULL,
            source_last_sequence BIGINT NOT NULL,
            source_job_id VARCHAR NOT NULL,
            source_batch_committed_at VARCHAR NOT NULL,
            destination_capture_event_id VARCHAR NOT NULL,
            destination_envelope_hash VARCHAR NOT NULL,
            destination_job_id VARCHAR NOT NULL,
            destination_recording_fingerprint VARCHAR NOT NULL,
            imported_at TIMESTAMPTZ NOT NULL
        )
        """
    )


def _preflight_destination(
    conn: Any,
    prepared: list[tuple[dict[str, Any], bytes, str, datetime]],
) -> dict[str, tuple[str, str, str, str]]:
    """Validate every pre-existing destination scope before the first write."""
    existing_by_hash: dict[str, tuple[str, str, str, str]] = {}
    for entry, raw, source_label, _imported_at in prepared:
        digest = entry["artifact_hash"]
        scope = scope_id(source_label)
        events = conn.execute(
            """
            SELECT capture_event_id, envelope_hash, payload_hash, first_job_id, origin_kind,
                   source, payload_format
            FROM bronze.event_variants
            WHERE capture_session_id=?
            """,
            [scope],
        ).fetchall()
        jobs = conn.execute(
            """
            SELECT job_id, parent_job_id, command_name
            FROM medallion_audit.jobs
            WHERE scope_ref=?
            """,
            ["sha256:" + scope],
        ).fetchall()
        batches = conn.execute(
            """
            SELECT batch_key, input_file_hash, input_events, inserted_variants,
                   exact_retries, conflict_variants, last_sequence, job_id
            FROM bronze.ingest_batches WHERE batch_key=?
            """,
            [scope],
        ).fetchall()
        artifacts = conn.execute(
            """
            SELECT artifact_hash, artifact_bytes, first_job_id
            FROM bronze.input_artifacts WHERE artifact_hash=?
            """,
            [digest],
        ).fetchall()
        present = bool(events or jobs or batches or artifacts)
        if not present:
            continue
        if len(events) != 1 or len(jobs) != 1 or len(batches) != 1 or len(artifacts) != 1:
            raise ValueError("NATIVE_HANDOFF_DESTINATION_PARTIAL_FIRST_WRITE")
        event_id, envelope_hash, payload_hash, event_job_id, origin_kind, event_source, payload_format = events[0]
        job_id, parent_job_id, command_name = jobs[0]
        batch_key, input_hash, input_events, inserted, retries, conflicts, last_sequence, batch_job_id = batches[0]
        artifact_hash, artifact_bytes, artifact_job_id = artifacts[0]
        if (
            payload_hash != digest
            or origin_kind != "historical_import"
            or event_source != NATIVE_ARTIFACT_SOURCE
            or payload_format != NATIVE_ARTIFACT_PAYLOAD_FORMAT
            or not isinstance(event_job_id, str)
            or job_id != event_job_id
            or parent_job_id is not None
            or command_name != NATIVE_ARTIFACT_COMMAND
            or batch_key != scope
            or input_hash != digest
            or input_events != 1
            or inserted != 1
            or retries != 0
            or conflicts != 0
            or type(last_sequence) is not int
            or last_sequence <= 0
            or batch_job_id != job_id
            or artifact_hash != digest
            or bytes(artifact_bytes) != raw
            or artifact_job_id != job_id
        ):
            raise ValueError("NATIVE_HANDOFF_DESTINATION_SCOPE_CONFLICT")
        fingerprint, stored = read_recording_bytes(
            conn,
            source_label=source_label,
            snapshot_id=digest,
            capture_event_id=str(event_id),
            envelope_hash=str(envelope_hash),
        )
        if stored != raw:
            raise ValueError("NATIVE_HANDOFF_DESTINATION_PAYLOAD_CONFLICT")
        existing_by_hash[digest] = (str(event_id), str(envelope_hash), str(job_id), fingerprint)
    return existing_by_hash


def _preflight_provenance(
    conn: Any,
    prepared: list[tuple[dict[str, Any], bytes, str, datetime]],
    existing_by_hash: dict[str, tuple[str, str, str, str]],
) -> None:
    """Reject orphaned or mismatched provenance before any Bronze/Silver write."""
    for entry, _raw, source_label, imported_at in prepared:
        digest = entry["artifact_hash"]
        existing = conn.execute(
            f"SELECT * FROM {PROVENANCE_TABLE} WHERE artifact_hash=?",
            [digest],
        ).fetchone()
        if existing is None:
            continue
        destination = existing_by_hash.get(digest)
        if destination is None:
            raise ValueError("NATIVE_HANDOFF_ORPHANED_PROVENANCE")
        event_id, envelope_hash, bronze_job_id, fingerprint = destination
        expected = (
            digest,
            source_label,
            entry["recorded_at"],
            entry["first_job_id"],
            entry["source_batch_key"],
            entry["source_input_file_hash"],
            entry["source_input_events"],
            entry["source_inserted_variants"],
            entry["source_exact_retries"],
            entry["source_conflict_variants"],
            entry["source_last_sequence"],
            entry["source_job_id"],
            entry["source_batch_committed_at"],
            event_id,
            envelope_hash,
            bronze_job_id,
            fingerprint,
            imported_at,
        )
        if existing != expected:
            raise ValueError("NATIVE_HANDOFF_PROVENANCE_CONFLICT")


def import_native_option_chain_handoff(
    conn: Any,
    *,
    manifest_path: Path,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    """Preflight the complete handoff, then import each artifact under the caller's owner lock."""
    if not actor_id.strip() or not code_revision.strip():
        raise ValueError("NATIVE_HANDOFF_OWNER_IDENTITY_REQUIRED")
    _manifest_entries, prepared = _preflight(manifest_path)
    existing_by_hash = _preflight_destination(conn, prepared)
    _ensure_provenance_table(conn)
    _preflight_provenance(conn, prepared, existing_by_hash)
    imported = 0
    exact_retries = 0
    silver_exact_retries = 0
    silver_snapshots = 0
    silver_quotes = 0
    for entry, raw, source_label, imported_at in prepared:
        digest = entry["artifact_hash"]
        scope = scope_id(source_label)
        existing_recording = existing_by_hash.get(digest)
        if existing_recording is None:
            bronze_result = preserve_option_chain_snapshot(
                conn,
                source_label=source_label,
                payload=raw,
                expected_snapshot_id=digest,
                imported_at=imported_at,
                actor_id=actor_id,
                code_revision=code_revision,
                origin_kind="historical_import",
            )
            event_id = str(bronze_result["capture_event_id"])
            envelope_hash = str(bronze_result["envelope_hash"])
            bronze_job_id = str(bronze_result["job_id"])
            fingerprint = str(bronze_result["recording_fingerprint"])
            imported += 1
        else:
            event_id, envelope_hash, bronze_job_id, fingerprint = existing_recording
            exact_retries += 1
        if not medallion_native_option_chain_silver.native_option_chain_session_normalized(
            conn,
            capture_session_id=scope,
            parent_job_id=str(bronze_job_id),
        ):
            silver_result = medallion_native_option_chain_silver.normalize_native_option_chain_session(
                conn,
                capture_session_id=scope,
                parent_job_id=str(bronze_job_id),
                actor_id=actor_id,
                code_revision=code_revision,
                origin_kind="historical_import",
            )
            if silver_result.get("status") != "NORMALIZED":
                raise ValueError("NATIVE_HANDOFF_SILVER_NORMALIZATION_FAILED")
            silver_snapshots += int(silver_result.get("inserted_snapshots", 0))
            silver_quotes += int(silver_result.get("inserted_observations", 0))
        else:
            silver_exact_retries += 1
        source_values = (
            digest,
            source_label,
            entry["recorded_at"],
            entry["first_job_id"],
            entry["source_batch_key"],
            entry["source_input_file_hash"],
            entry["source_input_events"],
            entry["source_inserted_variants"],
            entry["source_exact_retries"],
            entry["source_conflict_variants"],
            entry["source_last_sequence"],
            entry["source_job_id"],
            entry["source_batch_committed_at"],
            str(event_id),
            str(envelope_hash),
            str(bronze_job_id),
            fingerprint,
            imported_at,
        )
        existing_provenance = conn.execute(
            f"SELECT * FROM {PROVENANCE_TABLE} WHERE artifact_hash=?",
            [digest],
        ).fetchone()
        if existing_provenance is not None:
            if existing_provenance != source_values:
                raise ValueError("NATIVE_HANDOFF_PROVENANCE_CONFLICT")
        else:
            conn.execute(
                f"INSERT INTO {PROVENANCE_TABLE} VALUES ({','.join('?' for _ in source_values)})",
                list(source_values),
            )
    return {
        "status": "PASS",
        "manifest_artifact_count": len(prepared),
        "bronze_inserted": imported,
        "bronze_exact_retries": exact_retries,
        "silver_exact_retries": silver_exact_retries,
        "silver_snapshots_inserted": silver_snapshots,
        "silver_quotes_inserted": silver_quotes,
        "provenance_rows_verified": len(prepared),
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
    }

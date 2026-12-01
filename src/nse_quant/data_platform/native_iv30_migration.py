"""Controlled migration of legacy native IV30 sidecars into unified Medallion.

The source Bronze and Silver databases are read-only. Source recording fingerprints
and audited Silver bodies are preserved; migrated Bronze observations retain
capture IDs, envelope hashes, payload bytes and source clocks. A migration receipt
allows exact native surface replay against the unified Bronze store without
pretending the historical sidecar was a live capture-journal session.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform import medallion_native_option_chain_bronze as medallion_bronze
from nse_quant.data_platform import native_option_chain_snapshot_bronze as snapshot_bronze
from nse_quant.data_platform import native_surface_recording as surface
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.native_option_chain_snapshot import replay_snapshot, snapshot_id

MIGRATION_COMMAND = "migration.native_iv30_bronze@1"
BRONZE_RECEIPTS = "medallion_audit.native_iv30_bronze_migrations"
SURFACE_RECEIPTS = "medallion_audit.native_iv30_surface_migrations"
SOURCE = snapshot_bronze.SOURCE
PAYLOAD_FORMAT = snapshot_bronze.CODEC_VERSION


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _ensure_receipts(conn: Any) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS medallion_audit")
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_RECEIPTS} (
            source_database_sha256 VARCHAR NOT NULL,
            source_capture_event_id VARCHAR NOT NULL,
            source_envelope_hash VARCHAR NOT NULL,
            source_recording_fingerprint VARCHAR NOT NULL,
            source_batch_key VARCHAR NOT NULL,
            source_batch_fingerprint VARCHAR NOT NULL,
            source_first_job_id VARCHAR NOT NULL,
            source_recorded_at TIMESTAMPTZ NOT NULL,
            source_ingest_sequence BIGINT NOT NULL,
            source_batch_committed_at TIMESTAMPTZ NOT NULL,
            target_batch_key VARCHAR NOT NULL,
            target_batch_fingerprint VARCHAR NOT NULL,
            target_first_job_id VARCHAR NOT NULL,
            migration_job_id VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            migrated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (source_capture_event_id, source_envelope_hash)
        )
        """
    )
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {SURFACE_RECEIPTS} (
            source_silver_database_sha256 VARCHAR NOT NULL,
            source_observation_id VARCHAR NOT NULL,
            source_surface_sha256 VARCHAR NOT NULL,
            source_job_id VARCHAR NOT NULL,
            target_surface_sha256 VARCHAR NOT NULL,
            target_job_id VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            migrated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (source_observation_id, source_surface_sha256)
        )
        """
    )


def _source_events(source: Any) -> list[tuple[Any, ...]]:
    tables = source.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema='bronze' AND table_name='event_variants'"
    ).fetchone()
    if tables != (1,):
        raise ValueError("NATIVE_IV30_SOURCE_BRONZE_SCHEMA_MISSING")
    total_rows = source.execute("SELECT count(*) FROM bronze.event_variants").fetchone()
    if total_rows is None:
        raise ValueError("NATIVE_IV30_SOURCE_BRONZE_COUNT_UNAVAILABLE")
    rows = source.execute(
        """
        SELECT capture_event_id, envelope_hash, source, capture_session_id,
               source_record_id, received_at, recorded_at, exchange_ts,
               payload, payload_hash, payload_format, origin_kind, envelope_json,
               first_batch_key, first_job_id, ingest_sequence
        FROM bronze.event_variants
        WHERE source=?
        ORDER BY ingest_sequence, capture_event_id, envelope_hash
        """,
        [SOURCE],
    ).fetchall()
    if len(rows) != total_rows[0]:
        raise ValueError("NATIVE_IV30_SOURCE_BRONZE_HAS_UNCLASSIFIED_EVENT_FAMILIES")
    return rows


def _surface_rows(source: Any) -> list[tuple[Any, ...]]:
    tables = source.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema='silver' AND table_name='s2_surface_variants'"
    ).fetchone()
    if tables != (1,):
        raise ValueError("NATIVE_IV30_SOURCE_SURFACE_SCHEMA_MISSING")
    return source.execute(
        "SELECT scope, digest, body, job_id FROM silver.s2_surface_variants "
        "ORDER BY scope, digest"
    ).fetchall()


def _migrate_bronze_event(
    source: Any,
    target: Any,
    *,
    source_database_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    rows = _source_events(source)
    target_store = BronzeEventStore(target)
    ledger = AuditLedger(target)
    migrated = exact_retries = 0
    for row in rows:
        (
            event_id, envelope_hash, event_source, session_id, record_id,
            received_at, recorded_at, exchange_ts, payload_value, payload_hash,
            payload_format, origin_kind, envelope_json, source_batch_key,
            source_job_id, source_sequence,
        ) = row
        if not isinstance(payload_value, (bytes, bytearray)):
            raise ValueError("NATIVE_IV30_SOURCE_PAYLOAD_INVALID")
        payload = bytes(payload_value)
        if (
            event_source != SOURCE
            or payload_format != PAYLOAD_FORMAT
            or origin_kind not in snapshot_bronze.ORIGIN_KINDS
            or hashlib.sha256(payload).hexdigest() != payload_hash
            or not isinstance(envelope_json, str)
            or hashlib.sha256(envelope_json.encode()).hexdigest() != envelope_hash
            or type(source_sequence) is not int
            or source_sequence < 1
        ):
            raise ValueError("NATIVE_IV30_SOURCE_EVENT_CONTRACT_INVALID")
        envelope = json.loads(envelope_json)
        document = replay_snapshot(payload, expected_snapshot_id=snapshot_id(payload))
        source_label = document.get("source_label")
        if not isinstance(source_label, str):
            raise ValueError("NATIVE_IV30_SOURCE_LABEL_MISSING")
        fingerprint, verified_payload = snapshot_bronze.read_recording_bytes(
            source,
            source_label=source_label,
            snapshot_id=snapshot_id(payload),
            capture_event_id=event_id,
            envelope_hash=envelope_hash,
        )
        if verified_payload != payload:
            raise ValueError("NATIVE_IV30_SOURCE_REPLAY_BYTES_MISMATCH")
        event = BronzeEvent(
            source=event_source,
            capture_session_id=session_id,
            source_record_id=record_id,
            received_at=received_at,
            payload=payload,
            payload_format=payload_format,
            origin_kind=origin_kind,
            exchange_ts=exchange_ts,
            provider_event_id=envelope.get("provider_event_id"),
            instrument_ref=envelope.get("instrument_ref"),
        )
        if event.capture_event_id != event_id or event.envelope_hash != envelope_hash:
            raise ValueError("NATIVE_IV30_SOURCE_IDENTITY_NOT_REPRODUCIBLE")
        source_batch = source.execute(
            "SELECT batch_fingerprint, committed_at FROM bronze.ingest_batches WHERE batch_key=?",
            [source_batch_key],
        ).fetchall()
        if len(source_batch) != 1:
            raise ValueError("NATIVE_IV30_SOURCE_BATCH_MISSING")
        source_batch_fingerprint, source_batch_committed_at = source_batch[0]
        existing = target.execute(
            "SELECT source_database_sha256, source_recording_fingerprint, target_batch_key, status "
            f"FROM {BRONZE_RECEIPTS} WHERE source_capture_event_id=? AND source_envelope_hash=?",
            [event_id, envelope_hash],
        ).fetchall()
        if existing:
            if len(existing) != 1 or existing[0] != (
                source_database_sha256, fingerprint,
                f"native-iv30:{event_id}:{envelope_hash}", "MIGRATED",
            ):
                raise ValueError("NATIVE_IV30_EXISTING_MIGRATION_RECEIPT_CONFLICT")
            exact_retries += 1
            continue
        batch_key = f"native-iv30:{event_id}:{envelope_hash}"
        existing_target = target.execute(
            "SELECT envelope_hash, first_batch_key FROM bronze.event_variants "
            "WHERE capture_event_id=?",
            [event_id],
        ).fetchall()
        if existing_target and existing_target != [(envelope_hash, batch_key)]:
            raise ValueError("NATIVE_IV30_TARGET_EVENT_ALREADY_OWNED_BY_ANOTHER_BATCH")
        job = ledger.plan_job(
            command_name=MIGRATION_COMMAND,
            actor_id=actor_id,
            code_revision=code_revision,
            scope_ref=f"sha256:{event_id}:{envelope_hash}",
            config_hash=hashlib.sha256(
                json.dumps(
                    [source_database_sha256, fingerprint, source_batch_fingerprint],
                    separators=(",", ":"),
                ).encode()
            ).hexdigest(),
        )
        with ledger.execution(job):
            receipt = target_store.append_batch(
                (event,),
                batch_key=batch_key,
                input_artifact=payload,
                job_id=job,
                max_events=1,
            )
            target_batch = target.execute(
                "SELECT batch_fingerprint, job_id FROM bronze.ingest_batches WHERE batch_key=?",
                [batch_key],
            ).fetchall()
            if len(target_batch) != 1 or target_batch[0][0] != receipt.batch_fingerprint:
                raise ValueError("NATIVE_IV30_TARGET_BATCH_RECEIPT_INVALID")
            target_first_job_id = target_batch[0][1]
            target.execute(
                f"INSERT INTO {BRONZE_RECEIPTS} VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    source_database_sha256, event_id, envelope_hash, fingerprint,
                    source_batch_key, source_batch_fingerprint, source_job_id,
                    recorded_at, source_sequence, source_batch_committed_at,
                    batch_key, receipt.batch_fingerprint, target_first_job_id, job, "MIGRATED",
                    datetime.now(UTC),
                ],
            )
        migrated += 1
    return {
        "source_event_count": len(rows),
        "migrated_event_count": migrated,
        "exact_retry_count": exact_retries,
    }


def _migrate_surface_records(
    source_bronze: Any,
    source_silver: Any,
    target: Any,
    *,
    source_silver_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    rows = _surface_rows(source_silver)
    migrated = exact_retries = 0
    for observation_id, digest, body_value, source_job_id in rows:
        if not isinstance(body_value, (bytes, bytearray)):
            raise ValueError("NATIVE_IV30_SOURCE_SURFACE_BODY_INVALID")
        document, verified_job = surface.read_recording_metadata(
            source_silver,
            observation_id=observation_id,
            expected_sha256=digest,
        )
        if verified_job != source_job_id or document.get("version") != surface.VERSION:
            raise ValueError("NATIVE_IV30_SOURCE_SURFACE_AUDIT_OR_VERSION_INVALID")
        result = surface.replay(
            source_bronze,
            source_silver,
            observation_id=observation_id,
            expected_sha256=digest,
        )
        artifacts = {
            key: (bytes.fromhex(value[0]), value[1])
            for key, value in document["artifacts"].items()
        }
        receipt = surface.persist_medallion(
            target,
            observation_id=observation_id,
            expected_sha256=digest,
            actor_id=actor_id,
            code_revision=code_revision,
            snapshots=document["snapshots"],
            artifacts=artifacts,
            policy=document["policy"],
            session_freeze=document.get("session_freeze"),
        )
        if receipt.get("conflicted") is not False:
            raise ValueError("NATIVE_IV30_TARGET_SURFACE_CONFLICTED")
        replayed = surface.replay_medallion_owner(
            target,
            observation_id=observation_id,
            expected_sha256=digest,
        )
        if replayed != result:
            raise ValueError("NATIVE_IV30_SURFACE_REPLAY_PARITY_FAILED")
        metadata, target_job_id = surface.read_recording_metadata_owner(
            target,
            observation_id=observation_id,
            expected_sha256=digest,
        )
        if surface.bundle.sha256(surface.common.canonical(metadata)) != digest:
            raise ValueError("NATIVE_IV30_TARGET_SURFACE_DIGEST_MISMATCH")
        existing = target.execute(
            f"SELECT source_silver_database_sha256, source_job_id, target_surface_sha256 "
            f"FROM {SURFACE_RECEIPTS} WHERE source_observation_id=? AND source_surface_sha256=?",
            [observation_id, digest],
        ).fetchall()
        if existing:
            if existing != [(source_silver_sha256, source_job_id, digest)]:
                raise ValueError("NATIVE_IV30_SURFACE_MIGRATION_RECEIPT_CONFLICT")
            exact_retries += 1
            continue
        target.execute(
            f"INSERT INTO {SURFACE_RECEIPTS} VALUES (?,?,?,?,?,?,?,?)",
            [
                source_silver_sha256, observation_id, digest, source_job_id,
                digest, target_job_id, "MIGRATED", datetime.now(UTC),
            ],
        )
        migrated += 1
    return {
        "source_surface_count": len(rows),
        "migrated_surface_count": migrated,
        "exact_retry_count": exact_retries,
    }


def migrate_native_iv30_sidecars(
    source_bronze_path: Path,
    source_silver_path: Path,
    target: Any,
    *,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Migrate audited native IV30 Bronze and S2 Silver sidecars under owner connection."""
    for path in (source_bronze_path, source_silver_path):
        if path.is_symlink() or not path.is_file():
            raise ValueError("NATIVE_IV30_SOURCE_DATABASE_MISSING_OR_UNSAFE")
    bronze_path = source_bronze_path.resolve()
    silver_path = source_silver_path.resolve()
    if bronze_path == silver_path:
        raise ValueError("NATIVE_IV30_SOURCE_DATABASES_MUST_BE_DISTINCT")
    database_row = target.execute("PRAGMA database_list").fetchone()
    if database_row is None or not isinstance(database_row[2], str) or not database_row[2]:
        raise ValueError("NATIVE_IV30_TARGET_MUST_BE_FILE_BACKED")
    target_path = Path(database_row[2]).resolve()
    if target_path in (bronze_path, silver_path):
        raise ValueError("NATIVE_IV30_TARGET_MUST_BE_DISTINCT_FROM_SIDECARS")
    target_store = BronzeEventStore(target)
    target_store.verify_target()
    required_tables = target.execute(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE (table_schema='silver' AND table_name='s2_surface_variants')
           OR (table_schema='medallion_audit' AND table_name IN ('jobs', 'job_events'))
        """
    ).fetchall()
    if set(required_tables) != {
        ("silver", "s2_surface_variants"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
    }:
        raise ValueError("NATIVE_IV30_UNIFIED_OWNER_SCHEMA_NOT_INITIALIZED")
    _ensure_receipts(target)
    bronze_sha = _sha_file(bronze_path)
    silver_sha = _sha_file(silver_path)
    with duckdb.connect(str(bronze_path), read_only=True) as source_bronze, duckdb.connect(
        str(silver_path), read_only=True
    ) as source_silver:
        bronze_result = _migrate_bronze_event(
            source_bronze,
            target,
            source_database_sha256=bronze_sha,
            actor_id=actor_id,
            code_revision=code_revision,
        )
        surface_result = _migrate_surface_records(
            source_bronze,
            source_silver,
            target,
            source_silver_sha256=silver_sha,
            actor_id=actor_id,
            code_revision=code_revision,
        )
        if _sha_file(bronze_path) != bronze_sha or _sha_file(silver_path) != silver_sha:
            raise ValueError("NATIVE_IV30_SOURCE_CHANGED_DURING_MIGRATION")
    report = {
        "schema_version": "native-iv30-sidecar-migration@1",
        "source_bronze_database_sha256": bronze_sha,
        "source_silver_database_sha256": silver_sha,
        "bronze": bronze_result,
        "silver": surface_result,
        "status": "PASS",
        "source_files_unchanged": True,
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return report


def reconcile_native_iv30_sidecars(
    source_bronze_path: Path,
    source_silver_path: Path,
    owner_db_path: Path,
) -> dict[str, Any]:
    """Read-only exact source/target reconciliation and old/new surface replay."""
    paths = (source_bronze_path, source_silver_path, owner_db_path)
    if any(path.is_symlink() or not path.is_file() for path in paths):
        raise ValueError("NATIVE_IV30_RECONCILIATION_DATABASE_MISSING_OR_UNSAFE")
    resolved = tuple(path.resolve() for path in paths)
    if len(set(resolved)) != 3:
        raise ValueError("NATIVE_IV30_RECONCILIATION_DATABASES_MUST_BE_DISTINCT")
    bronze_sha = _sha_file(resolved[0])
    silver_sha = _sha_file(resolved[1])
    missing_events: list[str] = []
    event_mismatches: list[str] = []
    missing_surfaces: list[str] = []
    surface_mismatches: list[str] = []
    with (
        duckdb.connect(str(resolved[0]), read_only=True) as source_bronze,
        duckdb.connect(str(resolved[1]), read_only=True) as source_silver,
        duckdb.connect(str(resolved[2]), read_only=True) as owner,
    ):
        source_events = _source_events(source_bronze)
        for row in source_events:
            event_id, envelope_hash = row[0], row[1]
            payload = bytes(row[8])
            source_label = replay_snapshot(
                payload, expected_snapshot_id=snapshot_id(payload)
            ).get("source_label")
            try:
                source_fingerprint, source_payload = snapshot_bronze.read_recording_bytes(
                    source_bronze,
                    source_label=source_label,
                    snapshot_id=snapshot_id(payload),
                    capture_event_id=event_id,
                    envelope_hash=envelope_hash,
                )
                target_fingerprint, target_payload = medallion_bronze.read_recording_bytes(
                    owner,
                    source_label=source_label,
                    snapshot_id=snapshot_id(payload),
                    capture_event_id=event_id,
                    envelope_hash=envelope_hash,
                )
            except (ValueError, KeyError, TypeError) as exc:
                event_mismatches.append(f"{event_id}:{type(exc).__name__}")
                continue
            if source_payload != target_payload or source_fingerprint != target_fingerprint:
                event_mismatches.append(event_id)
            receipt = owner.execute(
                f"SELECT source_database_sha256, source_recording_fingerprint, status "
                f"FROM {BRONZE_RECEIPTS} WHERE source_capture_event_id=? "
                "AND source_envelope_hash=?",
                [event_id, envelope_hash],
            ).fetchall()
            if receipt != [(bronze_sha, source_fingerprint, "MIGRATED")]:
                missing_events.append(event_id)

        source_surfaces = _surface_rows(source_silver)
        for observation_id, digest, _body, source_job_id in source_surfaces:
            try:
                source_result = surface.replay(
                    source_bronze,
                    source_silver,
                    observation_id=observation_id,
                    expected_sha256=digest,
                )
                target_result = surface.replay_medallion_owner(
                    owner,
                    observation_id=observation_id,
                    expected_sha256=digest,
                )
                target_metadata, target_job_id = surface.read_recording_metadata_owner(
                    owner,
                    observation_id=observation_id,
                    expected_sha256=digest,
                )
                target_receipt = owner.execute(
                    f"SELECT source_silver_database_sha256, source_job_id, target_surface_sha256, "
                    f"target_job_id, status FROM {SURFACE_RECEIPTS} "
                    "WHERE source_observation_id=? AND source_surface_sha256=?",
                    [observation_id, digest],
                ).fetchall()
                if not target_receipt:
                    missing_surfaces.append(observation_id)
                if (
                    source_result != target_result
                    or target_metadata.get("version") != surface.VERSION
                    or target_receipt
                    != [(silver_sha, source_job_id, digest, target_job_id, "MIGRATED")]
                ):
                    surface_mismatches.append(observation_id)
            except (ValueError, KeyError, TypeError) as exc:
                surface_mismatches.append(f"{observation_id}:{type(exc).__name__}")

        target_event_receipt_row = owner.execute(
            f"SELECT count(*) FROM {BRONZE_RECEIPTS} WHERE source_database_sha256=?",
            [bronze_sha],
        ).fetchone()
        target_surface_receipt_row = owner.execute(
            f"SELECT count(*) FROM {SURFACE_RECEIPTS} WHERE source_silver_database_sha256=?",
            [silver_sha],
        ).fetchone()
        if target_event_receipt_row is None or target_surface_receipt_row is None:
            raise ValueError("NATIVE_IV30_RECONCILIATION_COUNT_UNAVAILABLE")
        target_event_receipts = target_event_receipt_row[0]
        target_surface_receipts = target_surface_receipt_row[0]
    source_stable = _sha_file(resolved[0]) == bronze_sha and _sha_file(resolved[1]) == silver_sha
    complete = (
        source_stable
        and not missing_events
        and not event_mismatches
        and not missing_surfaces
        and not surface_mismatches
        and target_event_receipts == len(source_events)
        and target_surface_receipts == len(source_surfaces)
    )
    report = {
        "schema_version": "native-iv30-sidecar-reconciliation@1",
        "source_bronze_database_sha256": bronze_sha,
        "source_silver_database_sha256": silver_sha,
        "source_bronze_event_count": len(source_events),
        "source_surface_record_count": len(source_surfaces),
        "target_bronze_migration_receipt_count": target_event_receipts,
        "target_surface_migration_receipt_count": target_surface_receipts,
        "missing_bronze_receipts": sorted(missing_events),
        "bronze_replay_mismatches": sorted(event_mismatches),
        "missing_surface_receipts": sorted(missing_surfaces),
        "surface_replay_mismatches": sorted(surface_mismatches),
        "source_stable_during_reconciliation": source_stable,
        "status": "PASS" if complete else "FAIL",
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return report

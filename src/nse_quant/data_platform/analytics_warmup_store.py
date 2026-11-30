"""Medallion-owned durable analytics warmup checkpoints.

Only the single Medallion store owner initializes and writes these tables.
Checkpoint payloads are immutable; a compare-and-swap head identifies the
restorable checkpoint for each policy/family/instrument/timeframe scope.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.analytics_warmup import (
    WarmupCheckpoint,
    WarmupRejected,
    WarmupState,
    validate_warmup_checkpoint,
)

VERSION = "analytics-warmup-store@1"
COMMAND = "medallion.record_analytics_warmup_checkpoint@1"


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _scope_key(checkpoint: WarmupCheckpoint) -> str:
    return _sha256(
        _canonical(
            [
                VERSION,
                checkpoint.policy_id,
                checkpoint.analytics_family,
                checkpoint.instrument,
                checkpoint.timeframe,
            ]
        )
    )


def _validate_checkpoint(checkpoint: WarmupCheckpoint) -> str:
    if not isinstance(checkpoint, WarmupCheckpoint):
        raise WarmupRejected("WARMUP_CHECKPOINT_REQUIRED")
    if checkpoint.checkpoint_version != "analytics-warmup-checkpoint@1":
        raise WarmupRejected("WARMUP_CHECKPOINT_VERSION_UNSUPPORTED")
    for value in (
        checkpoint.policy_id,
        checkpoint.policy_version,
        checkpoint.analytics_family,
        checkpoint.instrument,
        checkpoint.timeframe,
        checkpoint.state,
        checkpoint.evaluated_at,
    ):
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise WarmupRejected("WARMUP_CHECKPOINT_IDENTITY_INVALID")
    if checkpoint.state not in {state.value for state in WarmupState}:
        raise WarmupRejected("WARMUP_CHECKPOINT_STATE_INVALID")
    for value in (checkpoint.policy_sha256, checkpoint.evidence_sha256):
        if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            raise WarmupRejected("WARMUP_CHECKPOINT_HASH_INVALID")
    if checkpoint.decision_eligible is not False:
        raise WarmupRejected("WARMUP_CHECKPOINT_ELIGIBILITY_MUST_REMAIN_FALSE")
    if (
        not isinstance(checkpoint.source_pins, tuple)
        or not checkpoint.source_pins
        or any(not isinstance(pin, str) or not pin.strip() for pin in checkpoint.source_pins)
        or len(set(checkpoint.source_pins)) != len(checkpoint.source_pins)
        or not isinstance(checkpoint.reasons, tuple)
        or any(not isinstance(reason, str) or not reason.strip() for reason in checkpoint.reasons)
    ):
        raise WarmupRejected("WARMUP_CHECKPOINT_LINEAGE_INVALID")
    try:
        evaluated_at = datetime.fromisoformat(checkpoint.evaluated_at)
    except ValueError:
        raise WarmupRejected("WARMUP_CHECKPOINT_CLOCK_INVALID") from None
    if evaluated_at.tzinfo is None or evaluated_at.utcoffset() is None:
        raise WarmupRejected("WARMUP_CHECKPOINT_CLOCK_INVALID")
    return checkpoint.checkpoint_sha256


def initialize_analytics_warmup_store(conn: Any) -> None:
    """Initialize append-only checkpoint, head and audit-attempt tables."""
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute('CREATE SCHEMA IF NOT EXISTS "analytics_warmup"')
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "analytics_warmup"."schema_versions" '
            "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
        )
        versions = conn.execute(
            'SELECT version, definition FROM "analytics_warmup"."schema_versions"'
        ).fetchall()
        if versions and versions != [(1, VERSION)]:
            raise WarmupRejected("WARMUP_STORE_SCHEMA_UNSUPPORTED")
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "analytics_warmup"."checkpoints" ('
            "checkpoint_sha256 VARCHAR PRIMARY KEY, scope_key VARCHAR NOT NULL, "
            "previous_checkpoint_sha256 VARCHAR, checkpoint_json VARCHAR NOT NULL, "
            "recorded_at TIMESTAMPTZ NOT NULL)"
        )
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "analytics_warmup"."heads" ('
            "scope_key VARCHAR PRIMARY KEY, checkpoint_sha256 VARCHAR NOT NULL, "
            "updated_at TIMESTAMPTZ NOT NULL)"
        )
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "analytics_warmup"."attempts" ('
            "job_id VARCHAR PRIMARY KEY, scope_key VARCHAR NOT NULL, "
            "checkpoint_sha256 VARCHAR NOT NULL, attempted_at TIMESTAMPTZ NOT NULL)"
        )
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "analytics_warmup"."runtime_schedule" ('
            "instrument_symbol VARCHAR PRIMARY KEY, last_evaluated_at TIMESTAMPTZ, "
            "last_status VARCHAR NOT NULL, last_error VARCHAR)"
        )
        if not versions:
            nonempty = any(
                conn.execute(f'SELECT 1 FROM "analytics_warmup"."{table}" LIMIT 1').fetchone()
                for table in ("checkpoints", "heads", "attempts", "runtime_schedule")
            )
            if nonempty:
                raise WarmupRejected("WARMUP_STORE_PARTIAL_SCHEMA_NOT_ADOPTABLE")
            conn.execute(
                'INSERT INTO "analytics_warmup"."schema_versions" VALUES (1, ?)',
                [VERSION],
            )
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def _decode_checkpoint(raw: str, expected_sha256: str) -> WarmupCheckpoint:
    if _sha256(raw) != expected_sha256:
        raise WarmupRejected("WARMUP_CHECKPOINT_HASH_MISMATCH")
    try:
        document = json.loads(raw)
        if not isinstance(document, dict) or _canonical(document) != raw:
            raise WarmupRejected("WARMUP_CHECKPOINT_CANONICAL_FORM_INVALID")
        document["source_pins"] = tuple(document["source_pins"])
        document["reasons"] = tuple(document["reasons"])
        checkpoint = WarmupCheckpoint(**document)
        actual = _validate_checkpoint(checkpoint)
    except WarmupRejected:
        raise
    except (KeyError, TypeError, ValueError, RecursionError):
        raise WarmupRejected("WARMUP_CHECKPOINT_RECORD_INVALID") from None
    if actual != expected_sha256:
        raise WarmupRejected("WARMUP_CHECKPOINT_HASH_MISMATCH")
    return checkpoint


def _has_successful_audit_attempt(conn: Any, scope_key: str, checkpoint_sha256: str) -> bool:
    attempts = conn.execute(
        'SELECT job_id FROM "analytics_warmup"."attempts" '
        "WHERE scope_key = ? AND checkpoint_sha256 = ? ORDER BY attempted_at",
        [scope_key, checkpoint_sha256],
    ).fetchall()
    for (job_id,) in attempts:
        job = conn.execute(
            "SELECT parent_job_id, command_name, scope_ref, config_hash "
            "FROM medallion_audit.jobs WHERE job_id = ?",
            [job_id],
        ).fetchone()
        events = conn.execute(
            "SELECT event_index, state, reason_code FROM medallion_audit.job_events "
            "WHERE job_id = ? ORDER BY event_index",
            [job_id],
        ).fetchall()
        if (
            job is not None
            and job[0] is None
            and job[1] == COMMAND
            and job[2] == "sha256:" + scope_key
            and job[3] == checkpoint_sha256
            and tuple((row[0], row[1], row[2]) for row in events)
            == ((1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None))
        ):
            return True
    return False


def get_analytics_warmup_checkpoint_head_sha256(
    conn: Any,
    *,
    policy_id: str,
    analytics_family: str,
    instrument: str,
    timeframe: str,
) -> str | None:
    """Return the current CAS head for one exact warmup scope."""
    scope_key = _sha256(_canonical([VERSION, policy_id, analytics_family, instrument, timeframe]))
    row = conn.execute(
        'SELECT checkpoint_sha256 FROM "analytics_warmup"."heads" WHERE scope_key = ?',
        [scope_key],
    ).fetchone()
    if row is None:
        return None
    record = conn.execute(
        'SELECT scope_key, checkpoint_json FROM "analytics_warmup"."checkpoints" '
        "WHERE checkpoint_sha256 = ?",
        [row[0]],
    ).fetchone()
    if record is None or record[0] != scope_key or not isinstance(record[1], str):
        raise WarmupRejected("WARMUP_CHECKPOINT_HEAD_DANGLING")
    checkpoint = _decode_checkpoint(record[1], str(row[0]))
    if (
        checkpoint.policy_id != policy_id
        or checkpoint.analytics_family != analytics_family
        or checkpoint.instrument != instrument
        or checkpoint.timeframe != timeframe
    ):
        raise WarmupRejected("WARMUP_CHECKPOINT_SCOPE_MISMATCH")
    if not _has_successful_audit_attempt(conn, scope_key, str(row[0])):
        raise WarmupRejected("WARMUP_CHECKPOINT_AUDIT_NOT_SUCCEEDED")
    return str(row[0])


def restore_analytics_warmup_checkpoint(
    conn: Any,
    *,
    policy_id: str,
    analytics_family: str,
    instrument: str,
    timeframe: str,
    expected_policy_sha256: str,
    expected_source_pins: tuple[str, ...],
) -> WarmupCheckpoint | None:
    """Restore the explicitly committed scope head and verify its audit lineage."""
    versions = conn.execute(
        'SELECT version, definition FROM "analytics_warmup"."schema_versions"'
    ).fetchall()
    if versions != [(1, VERSION)]:
        raise WarmupRejected("WARMUP_STORE_SCHEMA_UNSUPPORTED")
    scope_key = _sha256(_canonical([VERSION, policy_id, analytics_family, instrument, timeframe]))
    head = conn.execute(
        'SELECT checkpoint_sha256 FROM "analytics_warmup"."heads" WHERE scope_key = ?',
        [scope_key],
    ).fetchone()
    if head is None:
        return None
    record = conn.execute(
        'SELECT scope_key, checkpoint_json FROM "analytics_warmup"."checkpoints" '
        "WHERE checkpoint_sha256 = ?",
        [head[0]],
    ).fetchone()
    if record is None or record[0] != scope_key or not isinstance(record[1], str):
        raise WarmupRejected("WARMUP_CHECKPOINT_HEAD_DANGLING")
    checkpoint = _decode_checkpoint(record[1], head[0])
    if (
        checkpoint.policy_id != policy_id
        or checkpoint.analytics_family != analytics_family
        or checkpoint.instrument != instrument
        or checkpoint.timeframe != timeframe
    ):
        raise WarmupRejected("WARMUP_CHECKPOINT_SCOPE_MISMATCH")
    if not _has_successful_audit_attempt(conn, scope_key, head[0]):
        raise WarmupRejected("WARMUP_CHECKPOINT_AUDIT_NOT_SUCCEEDED")
    validate_warmup_checkpoint(
        checkpoint,
        expected_policy_sha256=expected_policy_sha256,
        expected_source_pins=expected_source_pins,
    )
    return checkpoint


def record_analytics_warmup_checkpoint(
    conn: Any,
    *,
    checkpoint: WarmupCheckpoint,
    expected_previous_checkpoint_sha256: str | None,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    """Append an immutable checkpoint and advance its scope head with CAS."""
    from nse_quant.data_platform.audit import AuditLedger

    checkpoint_sha256 = _validate_checkpoint(checkpoint)
    if expected_previous_checkpoint_sha256 is not None and (
        not isinstance(expected_previous_checkpoint_sha256, str)
        or len(expected_previous_checkpoint_sha256) != 64
        or any(c not in "0123456789abcdef" for c in expected_previous_checkpoint_sha256)
    ):
        raise WarmupRejected("WARMUP_EXPECTED_PREVIOUS_HASH_INVALID")
    if any(
        not isinstance(value, str)
        or not value.strip()
        or len(value) > 256
        or value != value.strip()
        for value in (actor_id, code_revision)
    ):
        raise WarmupRejected("WARMUP_AUDIT_IDENTITY_INVALID")
    scope_key = _scope_key(checkpoint)
    payload = _canonical(asdict(checkpoint))
    ledger = AuditLedger(conn)
    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + scope_key,
        code_revision=code_revision,
        config_hash=checkpoint_sha256,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            head = conn.execute(
                'SELECT checkpoint_sha256 FROM "analytics_warmup"."heads" WHERE scope_key = ?',
                [scope_key],
            ).fetchone()
            current = head[0] if head else None
            existing = conn.execute(
                'SELECT scope_key, previous_checkpoint_sha256, checkpoint_json '
                'FROM "analytics_warmup"."checkpoints" WHERE checkpoint_sha256 = ?',
                [checkpoint_sha256],
            ).fetchone()
            if existing is not None:
                if existing != (scope_key, expected_previous_checkpoint_sha256, payload):
                    raise WarmupRejected("WARMUP_CHECKPOINT_IMMUTABLE_CONFLICT")
                if current not in (expected_previous_checkpoint_sha256, checkpoint_sha256):
                    raise WarmupRejected("WARMUP_CHECKPOINT_HEAD_CONFLICT")
            else:
                if current != expected_previous_checkpoint_sha256:
                    raise WarmupRejected("WARMUP_CHECKPOINT_EXPECTED_HEAD_MISMATCH")
                conn.execute(
                    'INSERT INTO "analytics_warmup"."checkpoints" VALUES (?, ?, ?, ?, ?)',
                    [checkpoint_sha256, scope_key, expected_previous_checkpoint_sha256, payload, datetime.now(UTC)],
                )
            if current != checkpoint_sha256:
                if head is None:
                    conn.execute(
                        'INSERT INTO "analytics_warmup"."heads" VALUES (?, ?, ?)',
                        [scope_key, checkpoint_sha256, datetime.now(UTC)],
                    )
                else:
                    updated = conn.execute(
                        'UPDATE "analytics_warmup"."heads" SET checkpoint_sha256 = ?, updated_at = ? '
                        "WHERE scope_key = ? AND checkpoint_sha256 = ? RETURNING scope_key",
                        [checkpoint_sha256, datetime.now(UTC), scope_key, expected_previous_checkpoint_sha256],
                    ).fetchone()
                    if updated is None:
                        raise WarmupRejected("WARMUP_CHECKPOINT_EXPECTED_HEAD_MISMATCH")
            conn.execute(
                'INSERT INTO "analytics_warmup"."attempts" VALUES (?, ?, ?, ?)',
                [job_id, scope_key, checkpoint_sha256, datetime.now(UTC)],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "recorded_analytics_warmup_checkpoint",
        "checkpoint_sha256": checkpoint_sha256,
        "job_id": job_id,
        "exact_retry": existing is not None,
        "decision_eligible": False,
    }

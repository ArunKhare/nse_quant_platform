"""Lifecycle recovery observations for native decision obligations.

Records immutable recovery attempts for failed, incomplete, unlinked, or orphan
obligations without healing, mutating, adopting, or erasing the original
obligation. Replays the exact recovery observation. No eligibility, live
trading, backfill, adoption, or execution authority. POINT_IN_TIME_DECISION
remains rejected.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import structlog

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.dedicated_medallion_store import DedicatedMedallionStoreSpec
from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes,
    is_sha256_hex,
    loads,
    sha256_hex,
)
from nse_quant.data_platform.native_strategy_input_coverage import Rejected
from nse_quant.data_platform.native_strategy_requirements import STRATEGY

logger = structlog.get_logger(__name__)

VERSION = "native-decision-lifecycle-recovery@1"
COMMAND = "record.native_decision_lifecycle_recovery@1"
MAX_DOCUMENT_BYTES = 262_144
DOMAIN = (
    "lifecycle_recovery_versions",
    "lifecycle_recovery_sets",
    "lifecycle_recovery_observations",
    "lifecycle_recovery_attempts",
)
CONTRACT = DatasetContract(
    "silver.native_decision_lifecycle_recovery_observations",
    "1",
    Layer.SILVER,
    WritePolicy.APPEND_REVISIONS,
    ("revision_id", "ordinal"),
    (
        "revision_id",
        "ordinal",
        "run_id",
        "source_observation_id",
        "recorded_at",
        "record_bytes",
    ),
    "native_decision_lifecycle_recovery",
)
DEFINITION = (VERSION, COMMAND, CONTRACT.canonical_json())
STORE_SPEC = DedicatedMedallionStoreSpec(
    schema="silver",
    domain=DOMAIN,
    contract=CONTRACT,
    definition=DEFINITION,
    error_prefix="LIFECYCLE_RECOVERY",
)
TABLES = STORE_SPEC.tables


def initialize_lifecycle_recovery_silver(target: Any) -> None:
    """Initialize an explicitly empty dedicated lifecycle-recovery target."""
    sets, observations, attempts = (STORE_SPEC.table(i) for i in (1, 2, 3))
    STORE_SPEC.initialize_with_ddl(
        target,
        sets_ddl=(
            f"CREATE TABLE {sets} ("
            "revision_id VARCHAR PRIMARY KEY,"
            "run_id VARCHAR NOT NULL,"
            "context BLOB NOT NULL,"
            "first_job_id VARCHAR NOT NULL,"
            "recorded_at TIMESTAMPTZ NOT NULL)"
        ),
        observations_ddl=(
            f"CREATE TABLE {observations} ("
            "revision_id VARCHAR NOT NULL,"
            "ordinal INTEGER NOT NULL,"
            "run_id VARCHAR NOT NULL,"
            "source_observation_id VARCHAR NOT NULL,"
            "record_bytes BLOB NOT NULL,"
            "recorded_at TIMESTAMPTZ NOT NULL,"
            "PRIMARY KEY(revision_id,ordinal),"
            "UNIQUE(revision_id,run_id))"
        ),
        attempts_ddl=(
            f"CREATE TABLE {attempts} (job_id VARCHAR PRIMARY KEY,run_id VARCHAR NOT NULL,revision_id VARCHAR NOT NULL)"
        ),
    )


def _validate_recovery(recovery: dict[str, Any]) -> None:
    if type(recovery) is not dict:
        raise Rejected("LIFECYCLE_RECOVERY_DOCUMENT_REQUIRED")
    if recovery.get("version") != VERSION:
        raise Rejected("LIFECYCLE_RECOVERY_VERSION_MISMATCH")
    if recovery.get("strategy") != STRATEGY:
        raise Rejected("LIFECYCLE_RECOVERY_STRATEGY_MISMATCH")
    if recovery.get("point_in_time_decision") is True:
        raise Rejected("POINT_IN_TIME_DECISION")
    if recovery.get("healed") is not False:
        raise Rejected("LIFECYCLE_RECOVERY_HEALING_FORBIDDEN")
    if recovery.get("adopted") is not False:
        raise Rejected("LIFECYCLE_RECOVERY_ADOPTION_FORBIDDEN")
    if recovery.get("backfilled") is not False:
        raise Rejected("LIFECYCLE_RECOVERY_BACKFILL_FORBIDDEN")
    if recovery.get("decision_eligibility_asserted") is not False:
        raise Rejected("LIFECYCLE_RECOVERY_ELIGIBILITY_FORBIDDEN")
    obligation = recovery.get("original_obligation")
    if type(obligation) is not dict:
        raise Rejected("LIFECYCLE_ORIGINAL_OBLIGATION_REQUIRED")
    if obligation.get("status") not in ("failed", "incomplete", "unlinked", "orphan"):
        raise Rejected("LIFECYCLE_ORIGINAL_OBLIGATION_STATUS_INVALID")
    if not is_sha256_hex(obligation.get("revision_id")) or not is_sha256_hex(obligation.get("recording_fingerprint")):
        raise Rejected("LIFECYCLE_ORIGINAL_OBLIGATION_EVIDENCE_INVALID")
    recovery_attempt = recovery.get("recovery_attempt")
    if type(recovery_attempt) is not dict:
        raise Rejected("LIFECYCLE_RECOVERY_ATTEMPT_REQUIRED")
    if recovery_attempt.get("outcome") not in ("observed", "retry_pending"):
        raise Rejected("LIFECYCLE_RECOVERY_OUTCOME_INVALID")
    if not is_sha256_hex(recovery_attempt.get("revision_id")) or not is_sha256_hex(
        recovery_attempt.get("recording_fingerprint")
    ):
        raise Rejected("LIFECYCLE_RECOVERY_ATTEMPT_EVIDENCE_INVALID")


def recovery_context(recovery: dict[str, Any]) -> str:
    """Return the exact context hash for a lifecycle-recovery document."""
    _validate_recovery(recovery)
    return sha256_hex(canonical_utf8_bytes(recovery))


def record_lifecycle_recovery(
    target: Any,
    *,
    recovery: dict[str, Any],
    expected_context_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Record one immutable lifecycle-recovery observation."""
    _validate_recovery(recovery)
    if not is_sha256_hex(expected_context_sha256):
        raise Rejected("EXACT_EXPECTED_CONTEXT_PIN_REQUIRED")
    if type(actor_id) is not str or not actor_id:
        raise Rejected("EXACT_ACTOR_REQUIRED")
    if type(code_revision) is not str or not code_revision:
        raise Rejected("EXACT_CODE_REVISION_REQUIRED")
    context = canonical_utf8_bytes(recovery)
    if sha256_hex(context) != expected_context_sha256:
        raise Rejected("REVIEWED_LIFECYCLE_RECOVERY_CONTEXT_CHANGED")
    if not 0 < len(context) <= MAX_DOCUMENT_BYTES:
        raise Rejected("LIFECYCLE_RECOVERY_BYTE_BOUND")
    run_id = recovery["run_id"]
    STORE_SPEC.verify_schema(target, check_contract_and_audit=False)
    sets, observations, attempts = (STORE_SPEC.table(i) for i in (1, 2, 3))
    recovery_id = recovery["recovery_id"]
    for table, field, value in (
        (sets, "run_id", run_id),
        (attempts, "run_id", run_id),
        (observations, "run_id", run_id),
    ):
        if target.execute(f'SELECT 1 FROM {table} WHERE "{field}"=? LIMIT 1', [value]).fetchone():
            raise Rejected("LIFECYCLE_RECOVERY_FIRST_WRITE_OR_ORPHAN_OBLIGATION")
    revision = sha256_hex(
        canonical_utf8_bytes(
            [
                sha256_hex(canonical_utf8_bytes(DEFINITION)),
                sha256_hex(context),
            ]
        )
    )
    ledger = AuditLedger(target)
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        code_revision=code_revision,
        scope_ref="sha256:" + recovery_id,
        config_hash=sha256_hex(canonical_utf8_bytes([expected_context_sha256])),
    )
    with ledger.execution(job):
        target.execute("BEGIN TRANSACTION")
        try:
            now_utc = datetime.now(UTC)
            target.execute(
                f"INSERT INTO {sets} VALUES (?,?,?,?,?)",
                [revision, run_id, context, job, now_utc],
            )
            target.execute(
                f"INSERT INTO {observations} VALUES (?,?,?,?,?,?)",
                [
                    revision,
                    0,
                    run_id,
                    recovery_id + ":lifecycle_recovery",
                    context,
                    now_utc,
                ],
            )
            target.execute(
                f"INSERT INTO {attempts} VALUES (?,?,?)",
                [job, run_id, revision],
            )
            target.execute("COMMIT")
        except BaseException:
            target.execute("ROLLBACK")
            raise
    logger.info(
        "lifecycle_recovery_recorded",
        run_id=run_id,
        recovery_id=recovery_id,
        revision_id=revision,
    )
    return {
        "revision_id": revision,
        "recording_fingerprint": sha256_hex(context),
        "job_id": job,
        "healed": False,
        "adopted": False,
        "backfilled": False,
        "decision_eligibility_asserted": False,
    }


def replay_lifecycle_recovery(
    target: Any,
    *,
    recovery_id: str,
    expected_revision_id: str,
    expected_recording_fingerprint: str,
) -> dict[str, Any]:
    """Exactly replay a persisted lifecycle-recovery observation."""
    if type(recovery_id) is not str or not recovery_id:
        raise Rejected("EXACT_RECOVERY_ID_REQUIRED")
    if not is_sha256_hex(expected_revision_id) or not is_sha256_hex(expected_recording_fingerprint):
        raise Rejected("EXACT_RECOVERY_PIN_REQUIRED")
    STORE_SPEC.verify_schema(target, check_contract_and_audit=False)
    sets, observations = (STORE_SPEC.table(i) for i in (1, 2))
    row = target.execute(
        f"SELECT revision_id,context FROM {sets} WHERE run_id=? LIMIT 2",
        [recovery_id],
    ).fetchall()
    if len(row) != 1:
        raise Rejected("LIFECYCLE_RECOVERY_EXACT_SET_REQUIRED")
    revision_id, context_bytes = row[0]
    if revision_id != expected_revision_id:
        raise Rejected("LIFECYCLE_RECOVERY_REVISION_MISMATCH")
    context = bytes(context_bytes)
    if sha256_hex(context) != expected_recording_fingerprint:
        raise Rejected("LIFECYCLE_RECOVERY_FINGERPRINT_CHANGED")
    records = target.execute(
        f"SELECT record_bytes FROM {observations} WHERE revision_id=? AND run_id=? LIMIT 2",
        [revision_id, recovery_id],
    ).fetchall()
    if len(records) != 1 or bytes(records[0][0]) != context:
        raise Rejected("LIFECYCLE_RECOVERY_RECORD_MISMATCH")
    recovery = loads(context)
    _validate_recovery(recovery)
    return {
        "recovery_id": recovery_id,
        "replayed": True,
        "recovery": recovery,
        "healed": False,
        "adopted": False,
        "backfilled": False,
        "decision_eligibility_asserted": False,
    }

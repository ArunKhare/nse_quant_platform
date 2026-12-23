"""Persisted audited decision-run coverage reconciliation Silver.

Records an immutable reconciliation between an audited native decision run and
the current Silver-backed coverage report. Replays the exact reconciliation.
No eligibility, live trading, healing, backfill, adoption, or execution
authority. POINT_IN_TIME_DECISION remains rejected.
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

VERSION = "native-audited-decision-reconciliation-silver-recording@1"
COMMAND = "record.native_audited_decision_reconciliation@1"
MAX_CONTEXT_BYTES = 1_048_576
MAX_RECORD_BYTES = 262_144
DOMAIN = (
    "audited_decision_reconciliation_versions",
    "audited_decision_reconciliation_sets",
    "audited_decision_reconciliation_observations",
    "audited_decision_reconciliation_attempts",
)
CONTRACT = DatasetContract(
    "silver.native_audited_decision_reconciliation_observations",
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
    "native_audited_decision_reconciliation",
)
DEFINITION = (
    VERSION,
    COMMAND,
    CONTRACT.canonical_json(),
    MAX_CONTEXT_BYTES,
    MAX_RECORD_BYTES,
    "immutable reconciliation of an audited decision run and coverage report",
    "POINT_IN_TIME_DECISION remains rejected",
    "no eligibility, execution authority, healing, backfill, or adoption",
)
STORE_SPEC = DedicatedMedallionStoreSpec(
    schema="silver",
    domain=DOMAIN,
    contract=CONTRACT,
    definition=DEFINITION,
    error_prefix="RECONCILIATION_SILVER",
)
TABLES = STORE_SPEC.tables


def _schema(target: Any) -> None:
    STORE_SPEC.verify_schema(target)


def initialize_audited_decision_reconciliation_silver(target: Any) -> None:
    """Initialize an explicitly empty dedicated reconciliation Silver target."""
    sets, observations, attempts = (STORE_SPEC.table(i) for i in (1, 2, 3))
    STORE_SPEC.initialize_with_ddl(
        target,
        sets_ddl=(
            f"CREATE TABLE {sets} ("
            "revision_id VARCHAR PRIMARY KEY,"
            "run_id VARCHAR NOT NULL,"
            "coverage_revision_id VARCHAR NOT NULL,"
            "coverage_recording_fingerprint VARCHAR NOT NULL,"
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


def _validate_reconciliation(reconciliation: dict[str, Any]) -> None:
    if type(reconciliation) is not dict:
        raise Rejected("RECONCILIATION_DOCUMENT_REQUIRED")
    if reconciliation.get("version") != VERSION:
        raise Rejected("RECONCILIATION_VERSION_MISMATCH")
    if reconciliation.get("strategy") != STRATEGY:
        raise Rejected("RECONCILIATION_STRATEGY_MISMATCH")
    coverage = reconciliation.get("coverage")
    if type(coverage) is not dict:
        raise Rejected("RECONCILIATION_COVERAGE_REQUIRED")
    if coverage.get("revision_id") != reconciliation.get("coverage_revision_id"):
        raise Rejected("RECONCILIATION_COVERAGE_REVISION_MISMATCH")
    if coverage.get("recording_fingerprint") != reconciliation.get("coverage_recording_fingerprint"):
        raise Rejected("RECONCILIATION_COVERAGE_FINGERPRINT_MISMATCH")
    if reconciliation.get("complete") is True:
        raise Rejected("RECONCILIATION_COMPLETION_NOT_ASSERTABLE")
    if reconciliation.get("decision_eligibility_asserted") is not False:
        raise Rejected("RECONCILIATION_ELIGIBILITY_FORBIDDEN")
    stages = reconciliation.get("stages")
    if type(stages) is not list or not stages:
        raise Rejected("RECONCILIATION_STAGES_REQUIRED")
    for stage in stages:
        if type(stage) is not dict:
            raise Rejected("RECONCILIATION_STAGE_DOCUMENT_REQUIRED")
        if stage.get("decision_eligibility_asserted") is not False:
            raise Rejected("RECONCILIATION_STAGE_ELIGIBILITY_FORBIDDEN")


def reconciliation_context(reconciliation: dict[str, Any]) -> str:
    """Return the exact context hash for a reconciliation document."""
    _validate_reconciliation(reconciliation)
    return sha256_hex(canonical_utf8_bytes(reconciliation))


def _revision(context: bytes, record: bytes) -> str:
    return sha256_hex(
        canonical_utf8_bytes(
            [
                sha256_hex(canonical_utf8_bytes(DEFINITION)),
                sha256_hex(context),
                sha256_hex(record),
            ]
        )
    )


def record_audited_decision_reconciliation(
    target: Any,
    *,
    reconciliation: dict[str, Any],
    expected_context_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Record one immutable decision-run coverage reconciliation."""
    _validate_reconciliation(reconciliation)
    if not is_sha256_hex(expected_context_sha256):
        raise Rejected("EXACT_EXPECTED_CONTEXT_PIN_REQUIRED")
    if type(actor_id) is not str or not actor_id:
        raise Rejected("EXACT_ACTOR_REQUIRED")
    if type(code_revision) is not str or not code_revision:
        raise Rejected("EXACT_CODE_REVISION_REQUIRED")
    context = canonical_utf8_bytes(reconciliation)
    if sha256_hex(context) != expected_context_sha256:
        raise Rejected("REVIEWED_RECONCILIATION_CONTEXT_CHANGED")
    if len(context) > MAX_CONTEXT_BYTES:
        raise Rejected("RECONCILIATION_CONTEXT_BYTE_BOUND")
    run_id = reconciliation["run_id"]
    STORE_SPEC.verify_schema(target)
    sets, observations, attempts = (STORE_SPEC.table(i) for i in (1, 2, 3))
    jobs = "medallion_audit.jobs"
    for table, field, value in (
        (sets, "run_id", run_id),
        (attempts, "run_id", run_id),
        (jobs, "scope_ref", "sha256:" + run_id),
        (observations, "run_id", run_id),
    ):
        if target.execute(f'SELECT 1 FROM {table} WHERE "{field}"=? LIMIT 1', [value]).fetchone():
            raise Rejected("RECONCILIATION_FIRST_WRITE_OR_ORPHAN_OBLIGATION")
    record = canonical_utf8_bytes(reconciliation)
    if not 0 < len(record) <= MAX_RECORD_BYTES:
        raise Rejected("RECONCILIATION_RECORD_BYTE_BOUND")
    revision = _revision(context, record)
    ledger = AuditLedger(target)
    config = sha256_hex(canonical_utf8_bytes([DEFINITION, expected_context_sha256]))
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        code_revision=code_revision,
        scope_ref="sha256:" + run_id,
        config_hash=config,
    )
    with ledger.execution(job):
        target.execute("BEGIN TRANSACTION")
        try:
            now_utc = datetime.now(UTC)
            target.execute(
                f"INSERT INTO {sets} VALUES (?,?,?,?,?,?,?)",
                [
                    revision,
                    run_id,
                    reconciliation["coverage_revision_id"],
                    reconciliation["coverage_recording_fingerprint"],
                    context,
                    job,
                    now_utc,
                ],
            )
            target.execute(
                f"INSERT INTO {observations} VALUES (?,?,?,?,?,?)",
                [
                    revision,
                    0,
                    run_id,
                    run_id + ":reconciliation",
                    record,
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
    fingerprint = _recording_fingerprint(target, revision)
    logger.info(
        "audited_decision_reconciliation_recorded",
        run_id=run_id,
        revision_id=revision,
        job_id=job,
    )
    return {
        "revision_id": revision,
        "recording_fingerprint": fingerprint,
        "job_id": job,
        "decision_eligibility_asserted": False,
    }


def _recording_fingerprint(target: Any, revision_id: str) -> str:
    if not is_sha256_hex(revision_id):
        raise Rejected("EXACT_RECONCILIATION_REVISION_REQUIRED")
    STORE_SPEC.verify_schema(target)
    sets, observations = (STORE_SPEC.table(i) for i in (1, 2))
    row = target.execute(
        f"SELECT context FROM {sets} WHERE revision_id=? LIMIT 2",
        [revision_id],
    ).fetchall()
    if len(row) != 1:
        raise Rejected("RECONCILIATION_EXACT_SET_REQUIRED")
    context = bytes(row[0][0])
    records = target.execute(
        f"SELECT record_bytes FROM {observations} WHERE revision_id=? ORDER BY ordinal LIMIT 2",
        [revision_id],
    ).fetchall()
    if len(records) != 1:
        raise Rejected("RECONCILIATION_RECORD_COVERAGE_MISMATCH")
    return sha256_hex(
        canonical_utf8_bytes(
            [
                sha256_hex(canonical_utf8_bytes(DEFINITION)),
                sha256_hex(context),
                sha256_hex(bytes(records[0][0])),
            ]
        )
    )


def replay_audited_decision_reconciliation(
    target: Any,
    *,
    run_id: str,
    expected_revision_id: str,
    expected_recording_fingerprint: str,
) -> dict[str, Any]:
    """Exactly replay a persisted decision-run coverage reconciliation."""
    if type(run_id) is not str or not run_id:
        raise Rejected("EXACT_RUN_ID_REQUIRED")
    if not is_sha256_hex(expected_revision_id):
        raise Rejected("EXACT_REVISION_PIN_REQUIRED")
    if not is_sha256_hex(expected_recording_fingerprint):
        raise Rejected("EXACT_RECORDING_FINGERPRINT_REQUIRED")
    STORE_SPEC.verify_schema(target)
    sets, observations = (STORE_SPEC.table(i) for i in (1, 2))
    row = target.execute(
        f"SELECT revision_id,context FROM {sets} WHERE run_id=? LIMIT 2",
        [run_id],
    ).fetchall()
    if len(row) != 1:
        raise Rejected("RECONCILIATION_EXACT_SET_REQUIRED")
    revision_id, context_bytes = row[0]
    if revision_id != expected_revision_id:
        raise Rejected("RECONCILIATION_REVISION_MISMATCH")
    actual = _recording_fingerprint(target, revision_id)
    if actual != expected_recording_fingerprint:
        raise Rejected("RECONCILIATION_RECORDING_FINGERPRINT_CHANGED")
    records = target.execute(
        f"SELECT record_bytes FROM {observations} WHERE revision_id=? AND run_id=? LIMIT 2",
        [revision_id, run_id],
    ).fetchall()
    if len(records) != 1:
        raise Rejected("RECONCILIATION_RECORD_COVERAGE_MISMATCH")
    record = bytes(records[0][0])
    decoded = loads(record)
    if sha256_hex(canonical_utf8_bytes(decoded)) != sha256_hex(record):
        raise Rejected("RECONCILIATION_RECORD_MALFORMED")
    if _revision(bytes(context_bytes), record) != revision_id:
        raise Rejected("RECONCILIATION_REVISION_MISMATCH")
    return {
        "run_id": run_id,
        "replayed": True,
        "reconciliation": decoded,
        "decision_eligibility_asserted": False,
    }

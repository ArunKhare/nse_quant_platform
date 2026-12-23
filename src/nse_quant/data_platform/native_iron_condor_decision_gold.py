"""Versioned Gold publication candidate for native iron-condor decisions.

Consolidates validated Silver reconciliation, authoritative identity/time
evidence, availability/economic-validity evidence, and coverage evidence-link
context into one immutable, replayable Gold decision artifact. This is a
publication candidate only: no eligibility, live trading, healing, backfill,
adoption, or execution authority. POINT_IN_TIME_DECISION remains rejected.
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

VERSION = "native-iron-condor-decision-gold@1"
COMMAND = "publish.native_iron_condor_decision_gold@1"
MAX_DOCUMENT_BYTES = 262_144
DOMAIN = (
    "decision_gold_versions",
    "decision_gold_sets",
    "decision_gold_observations",
    "decision_gold_attempts",
)
CONTRACT = DatasetContract(
    "gold.native_iron_condor_decision_observations",
    "1",
    Layer.GOLD,
    WritePolicy.VERSIONED_BUILDS,
    ("build_id", "ordinal"),
    (
        "build_id",
        "ordinal",
        "run_id",
        "source_observation_id",
        "recorded_at",
        "record_bytes",
        "event_ts",
        "published_at",
        "feature_version",
    ),
    "native_iron_condor_decision_gold",
)
DEFINITION = (VERSION, COMMAND, CONTRACT.canonical_json())
STORE_SPEC = DedicatedMedallionStoreSpec(
    schema="gold",
    domain=DOMAIN,
    contract=CONTRACT,
    definition=DEFINITION,
    error_prefix="DECISION_GOLD",
)
TABLES = STORE_SPEC.tables


def initialize_decision_gold(target: Any) -> None:
    """Initialize an explicitly empty dedicated decision Gold target."""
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
            "build_id VARCHAR NOT NULL,"
            "ordinal INTEGER NOT NULL,"
            "run_id VARCHAR NOT NULL,"
            "source_observation_id VARCHAR NOT NULL,"
            "record_bytes BLOB NOT NULL,"
            "recorded_at TIMESTAMPTZ NOT NULL,"
            "event_ts TIMESTAMPTZ NOT NULL,"
            "published_at TIMESTAMPTZ NOT NULL,"
            "feature_version VARCHAR NOT NULL,"
            "PRIMARY KEY(build_id,ordinal),"
            "UNIQUE(build_id,run_id))"
        ),
        attempts_ddl=(
            f"CREATE TABLE {attempts} (job_id VARCHAR PRIMARY KEY,run_id VARCHAR NOT NULL,revision_id VARCHAR NOT NULL)"
        ),
    )


def _validate_gold(document: dict[str, Any]) -> None:
    if type(document) is not dict:
        raise Rejected("DECISION_GOLD_DOCUMENT_REQUIRED")
    if document.get("version") != VERSION:
        raise Rejected("DECISION_GOLD_VERSION_MISMATCH")
    if document.get("strategy") != STRATEGY:
        raise Rejected("DECISION_GOLD_STRATEGY_MISMATCH")
    if document.get("point_in_time_decision") is True:
        raise Rejected("POINT_IN_TIME_DECISION")
    if document.get("decision_eligibility_asserted") is not False:
        raise Rejected("DECISION_GOLD_ELIGIBILITY_FORBIDDEN")
    if document.get("complete") is True:
        raise Rejected("DECISION_GOLD_COMPLETION_NOT_ASSERTABLE")
    for field in (
        "reconciliation_revision_id",
        "reconciliation_recording_fingerprint",
        "identity_time_evidence_revision_id",
        "identity_time_evidence_recording_fingerprint",
        "availability_economic_evidence_revision_id",
        "availability_economic_evidence_recording_fingerprint",
        "coverage_revision_id",
        "coverage_recording_fingerprint",
        "coverage_evidence_links_context",
        "authoritative_boundary_context",
    ):
        value = document.get(field)
        if field.endswith("_context"):
            if type(value) is not str or not value:
                raise Rejected(f"DECISION_GOLD_{field.upper()}_REQUIRED")
        elif not is_sha256_hex(value):
            raise Rejected(f"DECISION_GOLD_{field.upper()}_INVALID")
    stages = document.get("stages")
    if type(stages) is not list or len(stages) != 2:
        raise Rejected("DECISION_GOLD_STAGES_REQUIRED")
    for stage in stages:
        if type(stage) is not dict:
            raise Rejected("DECISION_GOLD_STAGE_DOCUMENT_REQUIRED")
        if stage.get("replayed") is not True:
            raise Rejected("DECISION_GOLD_STAGE_REPLAY_INCOMPLETE")
        if stage.get("decision_eligibility_asserted") is not False:
            raise Rejected("DECISION_GOLD_STAGE_ELIGIBILITY_FORBIDDEN")
        if not is_sha256_hex(stage.get("revision_id")) or not is_sha256_hex(stage.get("recording_fingerprint")):
            raise Rejected("DECISION_GOLD_STAGE_EVIDENCE_INVALID")


def gold_context(document: dict[str, Any]) -> str:
    """Return the exact context hash for a Gold decision document."""
    _validate_gold(document)
    return sha256_hex(canonical_utf8_bytes(document))


def _revision(context: bytes) -> str:
    return sha256_hex(
        canonical_utf8_bytes(
            [
                sha256_hex(canonical_utf8_bytes(DEFINITION)),
                sha256_hex(context),
            ]
        )
    )


def publish_decision_gold(
    target: Any,
    *,
    document: dict[str, Any],
    expected_context_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Publish one immutable Gold decision candidate."""
    _validate_gold(document)
    if not is_sha256_hex(expected_context_sha256):
        raise Rejected("EXACT_EXPECTED_CONTEXT_PIN_REQUIRED")
    if type(actor_id) is not str or not actor_id:
        raise Rejected("EXACT_ACTOR_REQUIRED")
    if type(code_revision) is not str or not code_revision:
        raise Rejected("EXACT_CODE_REVISION_REQUIRED")
    context = canonical_utf8_bytes(document)
    if sha256_hex(context) != expected_context_sha256:
        raise Rejected("REVIEWED_DECISION_GOLD_CONTEXT_CHANGED")
    if not 0 < len(context) <= MAX_DOCUMENT_BYTES:
        raise Rejected("DECISION_GOLD_BYTE_BOUND")
    run_id = document["run_id"]
    STORE_SPEC.verify_schema(target, check_contract_and_audit=False)
    sets, observations, attempts = (STORE_SPEC.table(i) for i in (1, 2, 3))
    for table, field, value in (
        (sets, "run_id", run_id),
        (attempts, "run_id", run_id),
        (observations, "run_id", run_id),
    ):
        if target.execute(f'SELECT 1 FROM {table} WHERE "{field}"=? LIMIT 1', [value]).fetchone():
            raise Rejected("DECISION_GOLD_FIRST_WRITE_OR_ORPHAN_OBLIGATION")
    revision = _revision(context)
    ledger = AuditLedger(target)
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        code_revision=code_revision,
        scope_ref="sha256:" + run_id,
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
                f"INSERT INTO {observations} VALUES (?,?,?,?,?,?,?,?,?)",
                [
                    revision,
                    0,
                    run_id,
                    run_id + ":decision_gold",
                    context,
                    now_utc,
                    now_utc,
                    now_utc,
                    VERSION,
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
        "native_iron_condor_decision_gold_published",
        run_id=run_id,
        revision_id=revision,
        job_id=job,
    )
    return {
        "revision_id": revision,
        "recording_fingerprint": sha256_hex(context),
        "job_id": job,
        "decision_eligibility_asserted": False,
    }


def replay_decision_gold(
    target: Any,
    *,
    run_id: str,
    expected_revision_id: str,
    expected_recording_fingerprint: str,
) -> dict[str, Any]:
    """Exactly replay a persisted Gold decision candidate."""
    if type(run_id) is not str or not run_id:
        raise Rejected("EXACT_RUN_ID_REQUIRED")
    if not is_sha256_hex(expected_revision_id) or not is_sha256_hex(expected_recording_fingerprint):
        raise Rejected("EXACT_GOLD_PIN_REQUIRED")
    STORE_SPEC.verify_schema(target, check_contract_and_audit=False)
    sets, observations = (STORE_SPEC.table(i) for i in (1, 2))
    row = target.execute(
        f"SELECT revision_id,context FROM {sets} WHERE run_id=? LIMIT 2",
        [run_id],
    ).fetchall()
    if len(row) != 1:
        raise Rejected("DECISION_GOLD_EXACT_SET_REQUIRED")
    revision_id, context_bytes = row[0]
    if revision_id != expected_revision_id:
        raise Rejected("DECISION_GOLD_REVISION_MISMATCH")
    context = bytes(context_bytes)
    if sha256_hex(context) != expected_recording_fingerprint:
        raise Rejected("DECISION_GOLD_FINGERPRINT_CHANGED")
    records = target.execute(
        f"SELECT record_bytes FROM {observations} WHERE build_id=? AND run_id=? LIMIT 2",
        [revision_id, run_id],
    ).fetchall()
    if len(records) != 1 or bytes(records[0][0]) != context:
        raise Rejected("DECISION_GOLD_RECORD_MISMATCH")
    document = loads(context)
    _validate_gold(document)
    return {
        "run_id": run_id,
        "replayed": True,
        "gold": document,
        "decision_eligibility_asserted": False,
    }

"""Immutable, audited Gold publication for Research Black-76 analytics."""

from __future__ import annotations

import hashlib
import logging
import re
import time
from datetime import UTC, datetime
from typing import Any

import duckdb

from nse_quant.data_platform import research_gold_black76 as black76
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_hash_bytes,
    loads,
)
from nse_quant.data_platform.native_option_chain_snapshot import canonical as native_canonical

logger = logging.getLogger(__name__)

VERSION = black76.VERSION
BUILD_COMMAND = "publish.research_gold_black76@1"
TABLE_NAME = "research_black76_surface_artifacts"

_HEX64_RE = re.compile(r"^[a-f0-9]{64}\Z")
_HEX40_RE = re.compile(r"^[a-f0-9]{40}\Z")
_EXPECTED_AUDIT_EVENTS = [
    (1, "PLANNED", None),
    (2, "RUNNING", None),
    (3, "STAGED", None),
    (4, "VALIDATED", None),
    (5, "PUBLISHED", None),
    (6, "SUCCEEDED", None),
]


class ResearchGoldBlack76StoreRejected(ValueError):
    """Black-76 analytics artifact cannot be published or retrieved."""


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=False)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return type(value) is str and _HEX64_RE.fullmatch(value) is not None


def _clock(value: object) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        try:
            result = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ResearchGoldBlack76StoreRejected("AWARE_BLACK76_CLOCK_REQUIRED") from exc
    else:
        raise ResearchGoldBlack76StoreRejected("AWARE_BLACK76_CLOCK_REQUIRED")
    if result.tzinfo is None or result.utcoffset() is None:
        raise ResearchGoldBlack76StoreRejected("AWARE_BLACK76_CLOCK_REQUIRED")
    return result.astimezone(UTC)


def _catalog_name(conn: duckdb.DuckDBPyConnection) -> str:
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None or not row or not isinstance(row[0], str) or not row[0]:
        raise ResearchGoldBlack76StoreRejected("GOLD_CATALOG_UNAVAILABLE")
    catalog = row[0]
    if not catalog.replace("_", "").isalnum():
        raise ResearchGoldBlack76StoreRejected("INVALID_DATABASE_IDENTIFIER")
    return catalog


def _table(conn: duckdb.DuckDBPyConnection) -> str:
    catalog = _catalog_name(conn)
    return f'"{catalog}"."gold"."{TABLE_NAME}"'


def _require_connection_role(conn: duckdb.DuckDBPyConnection, *, readonly: bool) -> None:
    rows = conn.execute(
        "SELECT path, readonly FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchall()
    if readonly:
        if len(rows) != 1 or not rows[0][0] or rows[0][1] is not True:
            raise ResearchGoldBlack76StoreRejected("FILE_BACKED_GOLD_READ_ONLY_REQUIRED")
        return
    if len(rows) != 1 or not rows[0][0]:
        raise ResearchGoldBlack76StoreRejected("FILE_BACKED_GOLD_REQUIRED")
    if rows[0][1] is not False:
        raise ResearchGoldBlack76StoreRejected("GOLD_WRITER_CONNECTION_REQUIRED")


def initialize_research_gold_black76_store(
    gold: duckdb.DuckDBPyConnection,
) -> None:
    """Initialize the dedicated immutable analytics artifact table."""
    _require_connection_role(gold, readonly=False)
    AuditLedger(gold).initialize()
    catalog = _catalog_name(gold)
    gold.execute(f'CREATE SCHEMA IF NOT EXISTS "{catalog}"."gold"')
    gold.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {_table(gold)} (
            artifact_id VARCHAR PRIMARY KEY,
            artifact_sha256 VARCHAR NOT NULL,
            payload BLOB NOT NULL,
            available_at TIMESTAMPTZ NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            job_id VARCHAR NOT NULL
        )
        """
    )


def _verify_audit(
    gold: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    artifact_id: str,
    digest: str,
    recorded_at: datetime,
) -> None:
    jobs = gold.execute(
        """
        SELECT command_name, scope_ref, config_hash, parent_job_id, created_at
        FROM medallion_audit.jobs WHERE job_id = ? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    events = gold.execute(
        """
        SELECT event_index, state, recorded_at, reason_code
        FROM medallion_audit.job_events
        WHERE job_id = ? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    if (
        len(jobs) != 1
        or jobs[0][:4] != (BUILD_COMMAND, artifact_id, digest, None)
        or [(row[0], row[1], row[3]) for row in events] != _EXPECTED_AUDIT_EVENTS
    ):
        raise ResearchGoldBlack76StoreRejected("BLACK76_PUBLICATION_AUDIT_INVALID")
    timestamps = [
        jobs[0][4],
        events[0][2],
        events[1][2],
        recorded_at,
        events[2][2],
        events[3][2],
        events[4][2],
        events[5][2],
    ]
    if any(
        not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None for value in timestamps
    ) or timestamps != sorted(timestamps):
        raise ResearchGoldBlack76StoreRejected("BLACK76_PUBLICATION_AUDIT_TIME_INVALID")


def _replay_with_payload(
    document: dict[str, Any],
    *,
    source_artifact: dict[str, Any],
    expected_source_sha256: str,
    expected_sha256: str,
    document_payload: bytes | None = None,
) -> dict[str, Any]:
    if not isinstance(document, dict) or not _pin(expected_sha256):
        raise ResearchGoldBlack76StoreRejected("BLACK76_REPLAY_ARTIFACT_PIN_INVALID")
    payload = document_payload if document_payload is not None else _canonical(document)
    if _sha(payload) != expected_sha256:
        raise ResearchGoldBlack76StoreRejected("BLACK76_REPLAY_ARTIFACT_PIN_INVALID")
    try:
        bundle = document["bundle"]
        evidence = bundle["evidence"]
        calendar_raw = native_canonical({"kind": "calendar", "data": evidence["calendar"]})
        forward_rows = [{key: row[key] for key in ("expiry_close", "kind", "evidence")} for row in evidence["forwards"]]
        rate_rows = {row["expiry_close"]: row["rate"] for row in evidence["forwards"]}
        forward_raw = native_canonical({"kind": "forward", "data": forward_rows})
        rate_raw = native_canonical({"kind": "rate", "data": rate_rows})
        pins = document["evidence_pins"]
        if (
            _sha(calendar_raw) != pins["calendar_sha256"]
            or _sha(forward_raw) != pins["forward_sha256"]
            or _sha(rate_raw) != pins["rate_sha256"]
        ):
            raise ResearchGoldBlack76StoreRejected("BLACK76_REPLAY_EVIDENCE_PIN_MISMATCH")
        rebuilt = black76.build_research_gold_black76_bundle(
            source_artifact,
            expected_source_sha256=expected_source_sha256,
            snapshot_ts=_clock(pins["snapshot_ts"]),
            calendar_artifact=calendar_raw,
            calendar_sha256=pins["calendar_sha256"],
            forward_artifact=forward_raw,
            forward_sha256=pins["forward_sha256"],
            rate_artifact=rate_raw,
            rate_sha256=pins["rate_sha256"],
            policy=document["policy"],
        )
    except ResearchGoldBlack76StoreRejected:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise ResearchGoldBlack76StoreRejected("BLACK76_EXACT_REPLAY_FAILED") from exc

    if _canonical(rebuilt) != payload:
        raise ResearchGoldBlack76StoreRejected("BLACK76_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "artifact_id": document["artifact_id"],
        "artifact_sha256": expected_sha256,
        "decision_eligibility_asserted": False,
    }


def publish_research_gold_black76(
    gold: duckdb.DuckDBPyConnection,
    document: dict[str, Any],
    *,
    source_artifact: dict[str, Any],
    expected_source_sha256: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Publish a source-replayed candidate once; exact retries are idempotent."""
    started = time.perf_counter()
    _require_connection_role(gold, readonly=False)
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise ResearchGoldBlack76StoreRejected("BLACK76_ACTOR_REQUIRED")
    if not isinstance(code_revision, str) or _HEX40_RE.fullmatch(code_revision) is None:
        raise ResearchGoldBlack76StoreRejected("BLACK76_CODE_REVISION_REQUIRED")
    if not isinstance(document, dict):
        raise ResearchGoldBlack76StoreRejected("BLACK76_CANDIDATE_REPLAY_FAILED")

    try:
        payload = _canonical(document)
    except (TypeError, ValueError) as exc:
        raise ResearchGoldBlack76StoreRejected("BLACK76_CANDIDATE_REPLAY_FAILED") from exc
    if len(payload) > black76.MAX_INPUT_BYTES:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_SIZE_LIMIT")
    digest = _sha(payload)

    try:
        _replay_with_payload(
            document,
            source_artifact=source_artifact,
            expected_source_sha256=expected_source_sha256,
            expected_sha256=digest,
            document_payload=payload,
        )
    except (ValueError, TypeError, KeyError) as exc:
        raise ResearchGoldBlack76StoreRejected("BLACK76_CANDIDATE_REPLAY_FAILED") from exc

    artifact_id = document["artifact_id"]
    available_at = _clock(document["evidence_pins"]["snapshot_ts"])
    table = _table(gold)
    existing = gold.execute(
        f"""
        SELECT artifact_sha256, payload, available_at, recorded_at, job_id
        FROM {table} WHERE artifact_id = ?
        """,
        [artifact_id],
    ).fetchall()
    if existing:
        if (
            len(existing) != 1
            or existing[0][0] != digest
            or bytes(existing[0][1]) != payload
            or existing[0][2] != available_at
        ):
            logger.error("Immutable Black-76 Gold conflict artifact_id=%s", artifact_id)
            raise ResearchGoldBlack76StoreRejected("BLACK76_IMMUTABLE_CONFLICT")
        _verify_audit(
            gold,
            job_id=str(existing[0][4]),
            artifact_id=artifact_id,
            digest=digest,
            recorded_at=existing[0][3],
        )
        logger.info(
            "Black-76 Gold exact retry artifact_id=%s elapsed_ms=%.2f",
            artifact_id,
            round((time.perf_counter() - started) * 1000.0, 2),
        )
        return {
            "status": "EXACT_RETRY",
            "artifact_id": artifact_id,
            "artifact_sha256": digest,
            "available_at": available_at.isoformat(),
            "decision_eligibility_asserted": False,
        }

    ledger = AuditLedger(gold)
    job_id = ledger.plan_job(
        command_name=BUILD_COMMAND,
        actor_id=actor_id,
        scope_ref=artifact_id,
        code_revision=code_revision,
        config_hash=digest,
    )
    with ledger.execution(job_id):
        recorded_at = datetime.now(UTC)
        gold.execute("BEGIN TRANSACTION")
        try:
            gold.execute(
                f"""
                INSERT INTO {table}
                    (artifact_id, artifact_sha256, payload, available_at, recorded_at, job_id)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [artifact_id, digest, payload, available_at, recorded_at, job_id],
            )
            rows = gold.execute(
                f"""
                SELECT artifact_sha256, payload, available_at, recorded_at, job_id
                FROM {table} WHERE artifact_id = ?
                """,
                [artifact_id],
            ).fetchall()
            if (
                len(rows) != 1
                or rows[0][0] != digest
                or bytes(rows[0][1]) != payload
                or rows[0][2] != available_at
                or rows[0][3] != recorded_at
                or rows[0][4] != job_id
            ):
                raise ResearchGoldBlack76StoreRejected("BLACK76_READBACK_MISMATCH")
            ledger.transition(job_id, JobState.STAGED)
            ledger.transition(job_id, JobState.VALIDATED)
            gold.execute("COMMIT")
        except BaseException:
            gold.execute("ROLLBACK")
            raise
        ledger.transition(job_id, JobState.PUBLISHED)

    _verify_audit(
        gold,
        job_id=job_id,
        artifact_id=artifact_id,
        digest=digest,
        recorded_at=recorded_at,
    )
    logger.info(
        "Published Black-76 Gold artifact_id=%s payload_bytes=%d job_id=%s elapsed_ms=%.2f",
        artifact_id,
        len(payload),
        job_id,
        round((time.perf_counter() - started) * 1000.0, 2),
    )
    return {
        "status": "PUBLISHED",
        "artifact_id": artifact_id,
        "artifact_sha256": digest,
        "available_at": available_at.isoformat(),
        "decision_eligibility_asserted": False,
    }


def _retrieve_artifact(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    expected_sha256: str,
    as_of: datetime,
    require_readonly: bool,
    include_owner_fields: bool,
) -> dict[str, Any]:
    if require_readonly:
        _require_connection_role(gold, readonly=True)
    if not _pin(artifact_id) or not _pin(expected_sha256):
        raise ResearchGoldBlack76StoreRejected("EXACT_BLACK76_ARTIFACT_PINS_REQUIRED")
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ResearchGoldBlack76StoreRejected("AWARE_BLACK76_AS_OF_REQUIRED")

    rows = gold.execute(
        f"""
        SELECT artifact_sha256, payload, available_at, recorded_at, job_id
        FROM {_table(gold)} WHERE artifact_id = ?
        """,
        [artifact_id],
    ).fetchall()
    if len(rows) != 1:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_NOT_FOUND_OR_CONFLICTED")

    digest, raw, available_at, recorded_at, job_id = rows[0]
    payload = bytes(raw)
    if digest != expected_sha256 or _sha(payload) != digest:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_HASH_MISMATCH")

    as_of_utc = as_of.astimezone(UTC)
    if (
        not isinstance(available_at, datetime)
        or available_at.utcoffset() is None
        or not isinstance(recorded_at, datetime)
        or recorded_at.utcoffset() is None
        or not isinstance(job_id, str)
        or not job_id
    ):
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_OUTSIDE_CUTOFF_OR_AUDIT_INVALID")
    if available_at > as_of_utc:
        raise ResearchGoldBlack76StoreRejected(
            "BLACK76_ARTIFACT_NOT_AVAILABLE_AS_OF"
            if require_readonly
            else "BLACK76_ARTIFACT_OUTSIDE_CUTOFF_OR_AUDIT_INVALID"
        )

    _verify_audit(
        gold,
        job_id=job_id,
        artifact_id=artifact_id,
        digest=digest,
        recorded_at=recorded_at,
    )
    try:
        document = loads(payload)
    except (UnicodeDecodeError, JSONDecodeError, ValueError) as exc:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_MALFORMED") from exc

    pins = document.get("evidence_pins") if isinstance(document, dict) else None
    if (
        not isinstance(document, dict)
        or not isinstance(pins, dict)
        or _canonical(document) != payload
        or document.get("artifact_id") != artifact_id
        or document.get("decision_eligibility_asserted") is not False
        or _clock(pins.get("snapshot_ts")) != available_at.astimezone(UTC)
    ):
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_SCHEMA_OR_AVAILABILITY_INVALID")

    try:
        black76.replay_research_gold_black76_bundle(document, expected_sha256=digest)
    except (ValueError, TypeError, KeyError) as exc:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_REPLAY_INVALID") from exc

    result: dict[str, Any] = {
        "status": "AVAILABLE",
        "artifact": document,
        "artifact_sha256": digest,
        "available_at": available_at.isoformat(),
        "decision_eligibility_asserted": False,
    }
    if include_owner_fields:
        result["recorded_at"] = recorded_at
        result["job_id"] = job_id
    logger.debug("Retrieved Black-76 Gold artifact_id=%s owner_mode=%s", artifact_id, include_owner_fields)
    return result


def retrieve_research_gold_black76(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    expected_sha256: str,
    as_of: datetime,
) -> dict[str, Any]:
    """Retrieve one exact analytics artifact with audit and as-of validation."""
    return _retrieve_artifact(
        gold,
        artifact_id=artifact_id,
        expected_sha256=expected_sha256,
        as_of=as_of,
        require_readonly=True,
        include_owner_fields=False,
    )


def research_gold_black76_artifact_exists_owner(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
) -> bool:
    """Check whether an exact immutable artifact ID exists in the owner store."""
    if not _pin(artifact_id):
        return False
    catalog = _catalog_name(gold)
    table_exists = gold.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_catalog=? AND table_schema='gold' AND table_name=?
        LIMIT 1
        """,
        [catalog, TABLE_NAME],
    ).fetchone()
    if table_exists is None:
        return False
    rows = gold.execute(
        f"SELECT 1 FROM {_table(gold)} WHERE artifact_id=? LIMIT 2",
        [artifact_id],
    ).fetchall()
    if len(rows) > 1:
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_ID_CONFLICTED")
    return len(rows) == 1


def retrieve_research_gold_black76_by_id_owner(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    as_of: datetime,
) -> dict[str, Any]:
    """Resolve and verify an immutable Research Gold artifact by its exact ID."""
    if not _pin(artifact_id):
        raise ResearchGoldBlack76StoreRejected("EXACT_BLACK76_ARTIFACT_ID_REQUIRED")
    rows = gold.execute(
        f"SELECT artifact_sha256 FROM {_table(gold)} WHERE artifact_id=?",
        [artifact_id],
    ).fetchall()
    if len(rows) != 1 or not _pin(rows[0][0]):
        raise ResearchGoldBlack76StoreRejected("BLACK76_ARTIFACT_ID_MISSING_OR_CONFLICTED")
    return retrieve_research_gold_black76_owner(
        gold,
        artifact_id=artifact_id,
        expected_sha256=str(rows[0][0]),
        as_of=as_of,
    )


def retrieve_research_gold_black76_owner(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    expected_sha256: str,
    as_of: datetime,
) -> dict[str, Any]:
    """Verify one exact Research Gold artifact on the active Medallion owner connection."""
    return _retrieve_artifact(
        gold,
        artifact_id=artifact_id,
        expected_sha256=expected_sha256,
        as_of=as_of,
        require_readonly=False,
        include_owner_fields=True,
    )


def replay_research_gold_black76(
    document: dict[str, Any],
    *,
    source_artifact: dict[str, Any],
    expected_source_sha256: str,
    expected_sha256: str,
) -> dict[str, Any]:
    """Rebuild from the exact raw Research Gold artifact and retained evidence pins."""
    result = _replay_with_payload(
        document,
        source_artifact=source_artifact,
        expected_source_sha256=expected_source_sha256,
        expected_sha256=expected_sha256,
    )
    logger.info("Replayed Black-76 Gold artifact_id=%s", result["artifact_id"])
    return result

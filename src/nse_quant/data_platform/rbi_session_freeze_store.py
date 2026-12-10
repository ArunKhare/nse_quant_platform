"""Immutable owner-persisted session freeze for provisional RBI IV30 rates."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger

TABLE = "silver.rbi_session_rate_freezes"
COMMAND = "persist.rbi_session_rate_freeze@1"
VERSION = "rbi-session-rate-freeze-store@1"
MAX_RECORD_BYTES = 262_144
_SHA256 = frozenset("0123456789abcdef")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and set(value) <= _SHA256


def _aware(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value.astimezone(UTC)


def _identity(underlying: str, session_id: str) -> str:
    if (
        not isinstance(underlying, str)
        or not underlying
        or underlying.strip() != underlying
        or not isinstance(session_id, str)
        or not session_id
        or session_id.strip() != session_id
    ):
        raise ValueError("RBI_SESSION_FREEZE_IDENTITY_REQUIRED")
    raw = f"rbi-91d-tbill-flat-proxy@1|{underlying}|{session_id}".encode()
    return hashlib.sha256(raw).hexdigest()


def initialize(conn: duckdb.DuckDBPyConnection) -> None:
    """Create the append-only freeze table in the existing Medallion database."""
    tables = conn.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema='bronze' AND table_name='event_variants'"
    ).fetchone()
    if tables != (1,):
        raise ValueError("MEDALLION_BRONZE_SCHEMA_REQUIRED")
    conn.execute("CREATE SCHEMA IF NOT EXISTS silver")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.rbi_session_rate_freezes (
            session_freeze_id VARCHAR PRIMARY KEY,
            underlying VARCHAR NOT NULL,
            session_id VARCHAR NOT NULL,
            methodology_id VARCHAR NOT NULL,
            session_frozen_at TIMESTAMPTZ NOT NULL,
            record_sha256 VARCHAR NOT NULL,
            record_bytes BLOB NOT NULL,
            audit_job_id VARCHAR NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            UNIQUE (underlying, session_id)
        )
        """
    )
    columns = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='silver' AND table_name='rbi_session_rate_freezes'"
        ).fetchall()
    }
    if columns != {
        "session_freeze_id",
        "underlying",
        "session_id",
        "methodology_id",
        "session_frozen_at",
        "record_sha256",
        "record_bytes",
        "audit_job_id",
        "recorded_at",
    }:
        raise ValueError("RBI_SESSION_FREEZE_SCHEMA_MISMATCH")


def _validate(metadata: dict[str, Any], rate: tuple[bytes, str]) -> tuple[dict[str, Any], bytes, str]:
    if not isinstance(metadata, dict):
        raise ValueError("RBI_SESSION_FREEZE_METADATA_REQUIRED")
    underlying = metadata.get("underlying")
    session_id = metadata.get("session_id")
    freeze_id = metadata.get("session_freeze_id")
    if not isinstance(underlying, str) or not isinstance(session_id, str):
        raise ValueError("RBI_SESSION_FREEZE_IDENTITY_REQUIRED")
    if freeze_id != _identity(underlying, session_id):
        raise ValueError("RBI_SESSION_FREEZE_ID_MISMATCH")
    if metadata.get("decision_eligibility_asserted") is not False:
        raise ValueError("RBI_SESSION_FREEZE_ELIGIBILITY_MUST_REMAIN_FALSE")
    if metadata.get("quality_status") != "PROVISIONAL_RBI_91D_FLAT_PROXY":
        raise ValueError("RBI_SESSION_FREEZE_QUALITY_STATUS_MISMATCH")
    if metadata.get("rate_methodology_id") != "rbi-91d-tbill-flat-proxy@1":
        raise ValueError("RBI_SESSION_FREEZE_METHODOLOGY_MISMATCH")
    for field in (
        "source_record_id",
        "source_release_id",
        "source_response_sha256",
        "auction_notice_response_sha256",
        "silver_revision_id",
        "silver_context_sha256",
        "rate_artifact_sha256",
    ):
        value = metadata.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError("RBI_SESSION_FREEZE_PROVENANCE_MISSING")
    for field in (
        "source_response_sha256",
        "auction_notice_response_sha256",
        "silver_context_sha256",
        "rate_artifact_sha256",
    ):
        if not _pin(metadata[field]):
            raise ValueError("RBI_SESSION_FREEZE_PROVENANCE_PIN_INVALID")
    frozen_text = metadata.get("session_frozen_at")
    if not isinstance(frozen_text, str):
        raise ValueError("RBI_SESSION_FREEZE_CLOCK_INVALID")
    try:
        frozen_at = datetime.fromisoformat(frozen_text)
    except ValueError as exc:
        raise ValueError("RBI_SESSION_FREEZE_CLOCK_INVALID") from exc
    freeze_clock = _aware(frozen_at, "RBI_SESSION_FREEZE_CLOCK_INVALID")
    try:
        auction_date = datetime.strptime(metadata["auction_date"], "%Y-%m-%d").date()
        published_date = datetime.strptime(metadata["published_date"], "%Y-%m-%d").date()
        first_seen = _aware(datetime.fromisoformat(metadata["first_seen_at"]), "RBI_SESSION_FREEZE_FIRST_SEEN_INVALID")
        received = _aware(datetime.fromisoformat(metadata["received_at"]), "RBI_SESSION_FREEZE_RECEIPT_INVALID")
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("RBI_SESSION_FREEZE_SOURCE_CLOCKS_INVALID") from exc
    max_age = metadata.get("max_age_calendar_days")
    if (
        type(metadata.get("source_tenor_days")) is not int
        or metadata["source_tenor_days"] != 91
        or metadata.get("day_count") != "ACT/365"
        or type(max_age) is not int
        or max_age != 10
        or auction_date > published_date
        or auction_date > freeze_clock.date()
        or published_date > freeze_clock.date()
        or (freeze_clock.date() - auction_date).days > max_age
        or first_seen > freeze_clock
        or received > freeze_clock
        or received < first_seen
    ):
        raise ValueError("RBI_SESSION_FREEZE_SOURCE_NOT_AVAILABLE_AT_FREEZE")
    ytm = metadata.get("source_ytm_percent")
    derived_rate = metadata.get("derived_continuous_rate")
    if (
        isinstance(ytm, bool)
        or not isinstance(ytm, (int, float))
        or not math.isfinite(float(ytm))
        or not -100.0 < float(ytm) <= 100.0
        or isinstance(derived_rate, bool)
        or not isinstance(derived_rate, (int, float))
        or not math.isfinite(float(derived_rate))
    ):
        raise ValueError("RBI_SESSION_FREEZE_DERIVED_RATE_INVALID")
    tenor_years = 91 / 365
    expected_rate = math.log1p((float(ytm) / 100.0) * tenor_years) / tenor_years
    if (
        not isinstance(metadata.get("tenor_years"), (int, float))
        or isinstance(metadata.get("tenor_years"), bool)
        or not math.isclose(float(metadata["tenor_years"]), tenor_years, rel_tol=0.0, abs_tol=1e-15)
        or metadata.get("conversion") != "ln(1 + y * (91/365)) / (91/365)"
        or not math.isclose(float(derived_rate), expected_rate, rel_tol=0.0, abs_tol=1e-12)
    ):
        raise ValueError("RBI_SESSION_FREEZE_METHODOLOGY_RESULT_MISMATCH")
    if not isinstance(rate, tuple) or len(rate) != 2:
        raise ValueError("RBI_SESSION_FREEZE_RATE_ARTIFACT_REQUIRED")
    raw, digest = rate
    if type(raw) is not bytes or not 0 < len(raw) <= 65_536 or not _pin(digest):
        raise ValueError("RBI_SESSION_FREEZE_RATE_ARTIFACT_INVALID")
    if hashlib.sha256(raw).hexdigest() != digest or digest != metadata["rate_artifact_sha256"]:
        raise ValueError("RBI_SESSION_FREEZE_RATE_ARTIFACT_HASH_MISMATCH")
    try:
        artifact = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("RBI_SESSION_FREEZE_RATE_ARTIFACT_INVALID") from exc
    if (
        not isinstance(artifact, dict)
        or _canonical(artifact) != raw
        or set(artifact) != {"kind", "data"}
        or artifact["kind"] != "rate"
    ):
        raise ValueError("RBI_SESSION_FREEZE_RATE_ARTIFACT_INVALID")
    rates = artifact["data"]
    if not isinstance(rates, dict) or not rates:
        raise ValueError("RBI_SESSION_FREEZE_RATE_MAP_EMPTY")
    for item in rates.values():
        if not isinstance(item, dict) or set(item) != {"annual_rate", "convention", "source", "available_at"}:
            raise ValueError("RBI_SESSION_FREEZE_RATE_ENTRY_INVALID")
        value = item["annual_rate"]
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or item["convention"] != "annual_continuously_compounded"
            or not isinstance(item["source"], str)
            or not item["source"].startswith("RBI_91D_TBILL_PRIMARY_AUCTION:")
        ):
            raise ValueError("RBI_SESSION_FREEZE_RATE_ENTRY_INVALID")
        if _aware(datetime.fromisoformat(item["available_at"]), "RBI_SESSION_FREEZE_RATE_CLOCK_INVALID") != first_seen:
            raise ValueError("RBI_SESSION_FREEZE_RATE_CLOCK_MISMATCH")
        if not math.isclose(float(value), float(derived_rate), rel_tol=0.0, abs_tol=1e-12):
            raise ValueError("RBI_SESSION_FREEZE_FLAT_RATE_MISMATCH")
    normalized_metadata = dict(metadata)
    normalized_metadata["session_frozen_at"] = freeze_clock.isoformat()
    record = _canonical(
        {
            "version": VERSION,
            "metadata": normalized_metadata,
            "rate_artifact_hex": raw.hex(),
            "rate_artifact_sha256": digest,
        }
    )
    if len(record) > MAX_RECORD_BYTES:
        raise ValueError("RBI_SESSION_FREEZE_RECORD_BOUND")
    return normalized_metadata, record, hashlib.sha256(record).hexdigest()


def _audit_verified(
    conn: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    freeze_id: str,
    digest: str,
) -> None:
    job = conn.execute(
        "SELECT parent_job_id, command_name, actor_id, scope_ref, config_hash, code_revision, created_at "
        "FROM medallion_audit.jobs WHERE job_id=?",
        [job_id],
    ).fetchall()
    if len(job) != 1:
        raise ValueError("RBI_SESSION_FREEZE_AUDIT_JOB_MISSING")
    row = job[0]
    if (
        row[0] is not None
        or row[1] != COMMAND
        or not isinstance(row[2], str)
        or not row[2].strip()
        or row[3] != freeze_id
        or row[4] != digest
        or not isinstance(row[5], str)
        or len(row[5]) != 40
        or any(char not in "0123456789abcdef" for char in row[5])
    ):
        raise ValueError("RBI_SESSION_FREEZE_AUDIT_IDENTITY_MISMATCH")
    history = conn.execute(
        "SELECT event_index,state,reason_code,recorded_at FROM medallion_audit.job_events "
        "WHERE job_id=? ORDER BY event_index",
        [job_id],
    ).fetchall()
    if (
        [(item[0], item[1], item[2]) for item in history]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
        or [row[6], *(item[3] for item in history)] != sorted([row[6], *(item[3] for item in history)])
    ):
        raise ValueError("RBI_SESSION_FREEZE_AUDIT_NOT_SUCCESSFUL")


def persist(
    conn: duckdb.DuckDBPyConnection,
    *,
    metadata: dict[str, Any],
    rate: tuple[bytes, str],
    actor_id: str,
    code_revision: str,
    recorded_at: datetime | None = None,
) -> dict[str, Any]:
    """Insert once per underlying/session; exact retries are idempotent, conflicts fail closed."""
    if not actor_id.strip() or len(code_revision) != 40 or any(c not in "0123456789abcdef" for c in code_revision):
        raise ValueError("RBI_SESSION_FREEZE_WRITER_IDENTITY_REQUIRED")
    normalized, record, digest = _validate(metadata, rate)
    freeze_id = normalized["session_freeze_id"]
    underlying = normalized["underlying"]
    session_id = normalized["session_id"]
    table = "silver.rbi_session_rate_freezes"
    existing = conn.execute(
        f"SELECT session_freeze_id,record_sha256,record_bytes,audit_job_id "
        f"FROM {table} WHERE underlying=? AND session_id=?",
        [underlying, session_id],
    ).fetchall()
    if existing:
        if len(existing) != 1:
            raise ValueError("RBI_SESSION_FREEZE_DUPLICATE_IDENTITY")
        row = existing[0]
        if row[0] != freeze_id or row[1] != digest or bytes(row[2]) != record:
            raise ValueError("RBI_SESSION_FREEZE_SESSION_CONFLICT")
        _audit_verified(conn, job_id=row[3], freeze_id=freeze_id, digest=digest)
        return {"session_freeze_id": freeze_id, "record_sha256": digest, "exact_retry": True}
    ledger = AuditLedger(conn)
    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref=freeze_id,
        code_revision=code_revision,
        config_hash=digest,
    )
    recorded = _aware(recorded_at or datetime.now(UTC), "RBI_SESSION_FREEZE_RECORDED_CLOCK_INVALID")
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            # The unique underlying/session constraint is the final conflict guard.
            conn.execute(
                f"INSERT INTO {table} VALUES (?,?,?,?,?,?,?,?,?)",
                [
                    freeze_id,
                    underlying,
                    session_id,
                    normalized["rate_methodology_id"],
                    _aware(datetime.fromisoformat(normalized["session_frozen_at"]), "RBI_SESSION_FREEZE_CLOCK_INVALID"),
                    digest,
                    record,
                    job_id,
                    recorded,
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {"session_freeze_id": freeze_id, "record_sha256": digest, "exact_retry": False}


def replay(
    conn: duckdb.DuckDBPyConnection, *, underlying: str, session_id: str
) -> dict[str, Any]:
    """Recover the exact frozen rate and provenance after process restart."""
    freeze_id = _identity(underlying, session_id)
    table = "silver.rbi_session_rate_freezes"
    rows = conn.execute(
        f"SELECT session_freeze_id,record_sha256,record_bytes,audit_job_id "
        f"FROM {table} WHERE underlying=? AND session_id=? LIMIT 2",
        [underlying, session_id],
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("RBI_SESSION_FREEZE_MISSING_OR_CONFLICTED")
    row = rows[0]
    if row[0] != freeze_id:
        raise ValueError("RBI_SESSION_FREEZE_ID_MISMATCH")
    raw = bytes(row[2])
    digest = hashlib.sha256(raw).hexdigest()
    if digest != row[1] or len(raw) > MAX_RECORD_BYTES:
        raise ValueError("RBI_SESSION_FREEZE_RECORD_INTEGRITY_MISMATCH")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("RBI_SESSION_FREEZE_RECORD_INVALID") from exc
    if (
        not isinstance(document, dict)
        or set(document) != {"version", "metadata", "rate_artifact_hex", "rate_artifact_sha256"}
        or document["version"] != VERSION
    ):
        raise ValueError("RBI_SESSION_FREEZE_RECORD_INVALID")
    metadata = document["metadata"]
    rate_raw = bytes.fromhex(document["rate_artifact_hex"])
    rate_hash = document["rate_artifact_sha256"]
    _normalized, expected_record, expected_digest = _validate(metadata, (rate_raw, rate_hash))
    if expected_record != raw or expected_digest != digest:
        raise ValueError("RBI_SESSION_FREEZE_RECORD_INTEGRITY_MISMATCH")
    if metadata["underlying"] != underlying or metadata["session_id"] != session_id:
        raise ValueError("RBI_SESSION_FREEZE_IDENTITY_MISMATCH")
    _audit_verified(conn, job_id=row[3], freeze_id=freeze_id, digest=digest)
    return {
        "metadata": metadata,
        "rate": (rate_raw, rate_hash),
        "session_freeze_id": freeze_id,
        "record_sha256": digest,
        "decision_eligibility_asserted": False,
    }


def verify_all(conn: duckdb.DuckDBPyConnection) -> int:
    """Verify every retained freeze before the owner starts consuming work."""
    rows = conn.execute(
        "SELECT underlying,session_id FROM silver.rbi_session_rate_freezes ORDER BY underlying,session_id"
    ).fetchall()
    for underlying, session_id in rows:
        replay(conn, underlying=underlying, session_id=session_id)
    return len(rows)

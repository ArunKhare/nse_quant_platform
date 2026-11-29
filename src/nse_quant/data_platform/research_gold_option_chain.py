"""Immutable Research Gold option-chain observation artifacts.

This contract materializes historical option-chain observations from governed
Silver revisions. It is separate from the point-in-time decision feature bundle:
it preserves observation rows and source lineage for analytical consumers.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState

VERSION = "research_option_chain_observations@1"
MAX_ARTIFACT_BYTES = 64 * 1024 * 1024
BUILD_COMMAND = "publish.research_option_chain_gold@1"
_SOURCE_REVISION_KEYS = frozenset(
    {
        "revision_id", "bronze_snapshot_id", "bronze_capture_event_id",
        "bronze_envelope_hash", "bronze_recording_fingerprint",
        "bronze_source_label", "silver_context_sha256", "observation_count",
        "quarantined_count", "recorded_at",
    }
)
_ARTIFACT_KEYS = frozenset(
    {
        "version",
        "underlying",
        "start_date",
        "end_date",
        "silver_revision_ids",
        "artifact_id",
        "available_at",
        "decision_eligibility_asserted",
        "source_revisions",
        "quality",
        "observations",
    }
)
_REQUIRED_COLUMNS = (
    "revision_id",
    "source_ordinal",
    "bronze_snapshot_id",
    "bronze_capture_event_id",
    "bronze_envelope_hash",
    "bronze_recording_fingerprint",
    "bronze_source_label",
    "ts",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "tradingsymbol",
    "instrument_token",
    "lot_size",
    "spot",
    "ltp",
    "bid",
    "ask",
    "volume",
    "oi",
    "iv",
    "delta",
    "gamma",
    "vega",
    "theta",
    "quote_status",
    "payload_json",
    "quality_status",
    "quality_reason",
    "recorded_at",
)


class ResearchGoldRejected(ValueError):
    """Research artifact is unavailable, conflicted, or fails lineage checks."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _aware(value: object) -> datetime:
    """Parse a serialized timestamp and reject naive or malformed values."""
    if not isinstance(value, str):
        raise ResearchGoldRejected("SOURCE_TIMESTAMP_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ResearchGoldRejected("SOURCE_TIMESTAMP_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ResearchGoldRejected("NAIVE_SOURCE_TIMESTAMP")
    return parsed.astimezone(UTC)


def _catalog_name(conn: duckdb.DuckDBPyConnection) -> str:
    """Resolve and validate the active DuckDB catalog name."""
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None or not row:
        raise ResearchGoldRejected("GOLD_CATALOG_UNAVAILABLE")
    catalog = row[0]
    if not isinstance(catalog, str) or not catalog:
        raise ResearchGoldRejected("GOLD_CATALOG_UNAVAILABLE")
    if not catalog.replace("_", "").isalnum():
        raise ResearchGoldRejected("INVALID_DATABASE_IDENTIFIER")
    return catalog


def _qualified_table(
    conn: duckdb.DuckDBPyConnection, schema: str, table: str
) -> str:
    """Return an unambiguous catalog.schema.table identifier."""
    catalog = _catalog_name(conn)
    for identifier in (schema, table):
        if not identifier.replace("_", "").isalnum():
            raise ResearchGoldRejected("INVALID_DATABASE_IDENTIFIER")
    return f'"{catalog}"."{schema}"."{table}"'


def _iso(value: object) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ResearchGoldRejected("NAIVE_SOURCE_TIMESTAMP")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    raise ResearchGoldRejected("SOURCE_TIMESTAMP_INVALID")


def _readonly(conn: duckdb.DuckDBPyConnection) -> None:
    rows = conn.execute(
        "SELECT path, readonly FROM duckdb_databases() "
        "WHERE database_name=current_database()"
    ).fetchall()
    if len(rows) != 1 or not rows[0][0]:
        raise ResearchGoldRejected("FILE_BACKED_SILVER_REQUIRED")
    if rows[0][1] is not True:
        raise ResearchGoldRejected("SILVER_READ_ONLY_CONNECTION_REQUIRED")


def _readonly_gold(conn: duckdb.DuckDBPyConnection) -> None:
    rows = conn.execute(
        "SELECT path, readonly FROM duckdb_databases() "
        "WHERE database_name=current_database()"
    ).fetchall()
    if len(rows) != 1 or not rows[0][0]:
        raise ResearchGoldRejected("FILE_BACKED_GOLD_REQUIRED")
    if rows[0][1] is not True:
        raise ResearchGoldRejected("GOLD_READ_ONLY_CONNECTION_REQUIRED")


def _same_store(left: duckdb.DuckDBPyConnection, right: duckdb.DuckDBPyConnection) -> None:
    left_rows = left.execute(
        "SELECT path, readonly FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchall()
    right_rows = right.execute(
        "SELECT path, readonly FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchall()
    if (
        len(left_rows) != 1
        or len(right_rows) != 1
        or not left_rows[0][0]
        or not right_rows[0][0]
    ):
        raise ResearchGoldRejected("FILE_BACKED_SILVER_AND_GOLD_REQUIRED")
    left_path = Path(str(left_rows[0][0])).resolve()
    right_path = Path(str(right_rows[0][0])).resolve()
    if left_path == right_path or left_path.samefile(right_path):
        raise ResearchGoldRejected("SILVER_GOLD_STORE_SEPARATION_REQUIRED")
    if left_rows[0][1] is not True:
        raise ResearchGoldRejected("SILVER_READ_ONLY_CONNECTION_REQUIRED")
    if right_rows[0][1] is not False:
        raise ResearchGoldRejected("GOLD_WRITER_CONNECTION_REQUIRED")


def initialize_research_gold(gold: duckdb.DuckDBPyConnection) -> None:
    """Explicitly initialize the Research Gold artifact namespace."""
    AuditLedger(gold).initialize()
    catalog = _catalog_name(gold)
    gold.execute(f'CREATE SCHEMA IF NOT EXISTS "{catalog}"."gold"')
    artifact_table = _qualified_table(
        gold, "gold", "research_option_chain_artifacts"
    )
    gold.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {artifact_table} (
            artifact_id VARCHAR PRIMARY KEY,
            artifact_sha256 VARCHAR NOT NULL,
            payload BLOB NOT NULL,
            available_at TIMESTAMPTZ NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            job_id VARCHAR NOT NULL
        )
        """
    )


def _build_payload(
    silver: duckdb.DuckDBPyConnection,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
    source_revision_ids: list[str] | None = None,
) -> tuple[str, bytes, datetime]:
    _readonly(silver)
    if not isinstance(underlying, str) or not underlying.strip():
        raise ResearchGoldRejected("UNDERLYING_REQUIRED")
    if end_date < start_date:
        raise ResearchGoldRejected("DATE_RANGE_INVALID")

    if source_revision_ids is not None:
        if (
            not isinstance(source_revision_ids, list)
            or not source_revision_ids
            or any(not _pin(value) for value in source_revision_ids)
            or len(set(source_revision_ids)) != len(source_revision_ids)
        ):
            raise ResearchGoldRejected("EXACT_SILVER_REVISION_SET_REQUIRED")
        revision_filter = "revision_id IN (" + ",".join("?" for _ in source_revision_ids) + ")"
        revision_parameters: list[Any] = list(source_revision_ids)
    else:
        revision_filter = (
            "revision_id IN (SELECT DISTINCT revision_id "
            "FROM silver.silver.option_stream_observations WHERE underlying = ? "
            "AND CAST(ts AT TIME ZONE 'UTC' AS DATE) BETWEEN ? AND ?)"
        )
        revision_parameters = [underlying, start_date, end_date]
    revision_rows = silver.execute(
        f"""
        SELECT revision_id, bronze_snapshot_id, bronze_capture_event_id,
               bronze_envelope_hash, bronze_recording_fingerprint,
               bronze_source_label, context_sha256, observation_count,
               quarantined_count, recorded_at
        FROM silver.silver.option_stream_revisions
        WHERE bronze_source_label IS NOT NULL AND {revision_filter}
        ORDER BY revision_id
        """,
        revision_parameters,
    ).fetchall()
    if source_revision_ids is not None and {
        str(row[0]) for row in revision_rows
    } != set(source_revision_ids):
        raise ResearchGoldRejected("PINNED_SILVER_REVISION_UNAVAILABLE")
    if not revision_rows:
        raise ResearchGoldRejected("SILVER_OBSERVATIONS_NOT_AVAILABLE")

    revision_ids = [str(row[0]) for row in revision_rows]
    if any(not _pin(value) for value in revision_ids):
        raise ResearchGoldRejected("SILVER_REVISION_ID_INVALID")

    manifest: list[dict[str, Any]] = []
    available_at: datetime | None = None
    for row in revision_rows:
        revision_id = str(row[0])
        pins = [str(value) for value in row[1:5]]
        source_label = row[5]
        if (
            not all(_pin(value) for value in pins)
            or not isinstance(source_label, str)
            or not source_label.strip()
        ):
            raise ResearchGoldRejected("SILVER_BRONZE_LINEAGE_INVALID")
        if not _pin(row[6]):
            raise ResearchGoldRejected("SILVER_CONTEXT_HASH_INVALID")
        if int(row[7]) < 0 or int(row[8]) < 0 or int(row[8]) > int(row[7]):
            raise ResearchGoldRejected("SILVER_QUALITY_COUNTS_INVALID")
        recorded_at = row[9]
        if not isinstance(recorded_at, datetime) or recorded_at.tzinfo is None:
            raise ResearchGoldRejected("SILVER_REVISION_TIME_INVALID")
        available_at = recorded_at if available_at is None else max(available_at, recorded_at)
        manifest.append(
            {
                "revision_id": revision_id,
                "bronze_snapshot_id": pins[0],
                "bronze_capture_event_id": pins[1],
                "bronze_envelope_hash": pins[2],
                "bronze_recording_fingerprint": pins[3],
                "bronze_source_label": source_label,
                "silver_context_sha256": str(row[6]),
                "observation_count": int(row[7]),
                "quarantined_count": int(row[8]),
                "recorded_at": _iso(recorded_at),
            }
        )

    assert available_at is not None
    manifest_by_revision = {item["revision_id"]: item for item in manifest}
    placeholders = ",".join("?" for _ in revision_ids)
    quality_rows = silver.execute(
        f"""
        SELECT revision_id, count(*),
               sum(CASE WHEN quality_status = 'VALID' THEN 1 ELSE 0 END),
               sum(CASE WHEN quality_status = 'QUARANTINED' THEN 1 ELSE 0 END),
               sum(CASE WHEN underlying = ?
                   AND CAST(ts AT TIME ZONE 'UTC' AS DATE) BETWEEN ? AND ?
                   THEN 1 ELSE 0 END)
        FROM silver.silver.option_stream_observations
        WHERE revision_id IN ({placeholders})
        GROUP BY revision_id
        """,
        [underlying, start_date, end_date, *revision_ids],
    ).fetchall()
    observed_quality = {
        str(row[0]): (
            int(row[1]), int(row[2]), int(row[3]), int(row[4])
        )
        for row in quality_rows
    }
    if set(observed_quality) != set(revision_ids) or any(
        observed_quality[item["revision_id"]]
        != (
            item["observation_count"],
            item["observation_count"] - item["quarantined_count"],
            item["quarantined_count"],
            item["observation_count"],
        )
        for item in manifest
    ):
        raise ResearchGoldRejected("SILVER_REVISION_QUALITY_COUNTS_MISMATCH")
    latest_source_row_time = silver.execute(
        f"""
        SELECT max(recorded_at)
        FROM silver.silver.option_stream_observations
        WHERE revision_id IN ({placeholders})
          AND underlying = ?
          AND CAST(ts AT TIME ZONE 'UTC' AS DATE) BETWEEN ? AND ?
        """,
        [*revision_ids, underlying, start_date, end_date],
    ).fetchone()
    if (
        latest_source_row_time is None
        or not isinstance(latest_source_row_time[0], datetime)
        or latest_source_row_time[0].tzinfo is None
        or latest_source_row_time[0] > available_at
    ):
        raise ResearchGoldRejected("SILVER_REVISION_TIME_PRECEDES_OBSERVATIONS")
    columns = ", ".join(_REQUIRED_COLUMNS)
    rows = silver.execute(
        f"""
        SELECT {columns}
        FROM silver.silver.option_stream_observations
        WHERE revision_id IN ({placeholders})
          AND underlying = ?
          AND CAST(ts AT TIME ZONE 'UTC' AS DATE) BETWEEN ? AND ?
          AND quality_status = 'VALID'
        ORDER BY ts, expiry, strike, option_type, instrument_token, revision_id, source_ordinal
        """,
        [*revision_ids, underlying, start_date, end_date],
    ).fetchall()
    if not rows:
        raise ResearchGoldRejected("NO_VALID_RESEARCH_OBSERVATIONS")

    observations: list[dict[str, Any]] = []
    for row in rows:
        record = dict(zip(_REQUIRED_COLUMNS, row, strict=True))
        source_revision = manifest_by_revision.get(record["revision_id"])
        if source_revision is None:
            raise ResearchGoldRejected("OBSERVATION_REVISION_NOT_MANIFESTED")
        if not all(
            _pin(record[key])
            for key in (
                "bronze_snapshot_id",
                "bronze_capture_event_id",
                "bronze_envelope_hash",
                "bronze_recording_fingerprint",
            )
        ):
            raise ResearchGoldRejected("OBSERVATION_BRONZE_LINEAGE_INVALID")
        if (
            record["bronze_snapshot_id"] != source_revision["bronze_snapshot_id"]
            or record["bronze_capture_event_id"] != source_revision["bronze_capture_event_id"]
            or record["bronze_envelope_hash"] != source_revision["bronze_envelope_hash"]
            or record["bronze_recording_fingerprint"]
            != source_revision["bronze_recording_fingerprint"]
            or record["bronze_source_label"] != source_revision["bronze_source_label"]
        ):
            raise ResearchGoldRejected("OBSERVATION_LINEAGE_MANIFEST_MISMATCH")
        if record["underlying"] != underlying:
            raise ResearchGoldRejected("OBSERVATION_UNDERLYING_MISMATCH")
        record["ts"] = _iso(record["ts"])
        record["expiry"] = _iso(record["expiry"]) if record["expiry"] is not None else None
        observation_recorded_at = record["recorded_at"]
        if not isinstance(observation_recorded_at, datetime):
            raise ResearchGoldRejected("OBSERVATION_RECORDED_TIME_INVALID")
        if observation_recorded_at.tzinfo is None or observation_recorded_at.utcoffset() is None:
            raise ResearchGoldRejected("OBSERVATION_RECORDED_TIME_INVALID")
        if observation_recorded_at > available_at:
            raise ResearchGoldRejected("SILVER_REVISION_TIME_PRECEDES_OBSERVATIONS")
        record["recorded_at"] = _iso(observation_recorded_at)
        observations.append(record)

    scope = {
        "version": VERSION,
        "underlying": underlying,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "silver_revision_ids": revision_ids,
    }
    artifact_id = _sha(_canonical(scope))
    payload = _canonical(
        {
            **scope,
            "artifact_id": artifact_id,
            "available_at": _iso(available_at),
            "decision_eligibility_asserted": False,
            "source_revisions": manifest,
            "quality": {
                "valid_observation_count": len(observations),
                "quarantined_observation_count": sum(
                    int(item["quarantined_count"]) for item in manifest
                ),
                "quarantined_rows_included": False,
                "imputation_performed": False,
            },
            "observations": observations,
        }
    )
    if len(payload) > MAX_ARTIFACT_BYTES:
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_SIZE_LIMIT")
    return artifact_id, payload, available_at


def _verify_publication_audit(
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
        or len(events) != 6
        or [(row[0], row[1], row[3]) for row in events]
        != [
            (1, "PLANNED", None),
            (2, "RUNNING", None),
            (3, "STAGED", None),
            (4, "VALIDATED", None),
            (5, "PUBLISHED", None),
            (6, "SUCCEEDED", None),
        ]
    ):
        raise ResearchGoldRejected("RESEARCH_GOLD_PUBLICATION_AUDIT_INVALID")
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
    if any(not isinstance(value, datetime) or value.tzinfo is None for value in timestamps):
        raise ResearchGoldRejected("RESEARCH_GOLD_PUBLICATION_AUDIT_TIME_INVALID")
    if timestamps != sorted(timestamps):
        raise ResearchGoldRejected("RESEARCH_GOLD_PUBLICATION_AUDIT_TIME_ORDER")


def build_research_gold_option_chain(
    silver: duckdb.DuckDBPyConnection,
    gold: duckdb.DuckDBPyConnection,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Build or exactly retry an immutable, audited Research Gold artifact."""
    _same_store(silver, gold)
    artifact_id, payload, available_at = _build_payload(
        silver,
        underlying=underlying,
        start_date=start_date,
        end_date=end_date,
    )
    digest = _sha(payload)
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise ResearchGoldRejected("RESEARCH_GOLD_ACTOR_REQUIRED")
    if not isinstance(code_revision, str) or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None:
        raise ResearchGoldRejected("RESEARCH_GOLD_CODE_REVISION_REQUIRED")
    artifact_table = _qualified_table(
        gold, "gold", "research_option_chain_artifacts"
    )
    existing = gold.execute(
        f"""
        SELECT artifact_sha256, payload, available_at, recorded_at, job_id
        FROM {artifact_table}
        WHERE artifact_id = ?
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
            raise ResearchGoldRejected("RESEARCH_GOLD_IMMUTABLE_CONFLICT")
        _verify_publication_audit(
            gold, job_id=str(existing[0][4]), artifact_id=artifact_id,
            digest=digest, recorded_at=existing[0][3],
        )
        return {
            "status": "EXACT_RETRY",
            "artifact_id": artifact_id,
            "artifact_sha256": digest,
            "available_at": _iso(available_at),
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
                INSERT INTO {artifact_table}
                    (artifact_id, artifact_sha256, payload, available_at, recorded_at, job_id)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [artifact_id, digest, payload, available_at, recorded_at, job_id],
            )
            readback = gold.execute(
                f"""
                SELECT artifact_sha256, payload, available_at, recorded_at, job_id
                FROM {artifact_table}
                WHERE artifact_id = ?
                """,
                [artifact_id],
            ).fetchall()
            if (
                len(readback) != 1
                or readback[0][0] != digest
                or bytes(readback[0][1]) != payload
                or readback[0][2] != available_at
                or readback[0][3] != recorded_at
                or readback[0][4] != job_id
            ):
                raise ResearchGoldRejected("RESEARCH_GOLD_READBACK_MISMATCH")
            ledger.transition(job_id, JobState.STAGED)
            ledger.transition(job_id, JobState.VALIDATED)
            gold.execute("COMMIT")
        except BaseException:
            gold.execute("ROLLBACK")
            raise
        ledger.transition(job_id, JobState.PUBLISHED)
    _verify_publication_audit(
        gold, job_id=job_id, artifact_id=artifact_id, digest=digest,
        recorded_at=recorded_at,
    )
    return {
        "status": "PUBLISHED",
        "artifact_id": artifact_id,
        "artifact_sha256": digest,
        "available_at": _iso(available_at),
        "decision_eligibility_asserted": False,
    }


def retrieve_research_gold_option_chain(
    gold: duckdb.DuckDBPyConnection,
    *,
    artifact_id: str,
    expected_sha256: str,
    as_of: datetime,
) -> dict[str, Any]:
    """Retrieve one exact artifact only when it was available at the requested time."""
    _readonly_gold(gold)
    if not _pin(artifact_id) or not _pin(expected_sha256):
        raise ResearchGoldRejected("EXACT_RESEARCH_ARTIFACT_PINS_REQUIRED")
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ResearchGoldRejected("AWARE_DECISION_TIME_REQUIRED")
    artifact_table = _qualified_table(
        gold, "gold", "research_option_chain_artifacts"
    )
    rows = gold.execute(
        f"""
        SELECT artifact_sha256, payload, available_at, recorded_at, job_id
        FROM {artifact_table}
        WHERE artifact_id = ?
        """,
        [artifact_id],
    ).fetchall()
    if len(rows) != 1:
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_NOT_FOUND_OR_CONFLICTED")
    digest, raw, available_at, recorded_at, job_id = rows[0]
    payload = bytes(raw)
    if digest != expected_sha256 or _sha(payload) != digest:
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_HASH_MISMATCH")
    if available_at > as_of:
        raise ResearchGoldRejected("RESEARCH_GOLD_NOT_AVAILABLE_AS_OF")
    _verify_publication_audit(
        gold, job_id=str(job_id), artifact_id=artifact_id, digest=digest,
        recorded_at=recorded_at,
    )
    try:
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_MALFORMED") from exc
    if (
        not isinstance(document, dict)
        or set(document) != _ARTIFACT_KEYS
        or document.get("version") != VERSION
        or document.get("artifact_id") != artifact_id
        or _canonical(document) != payload
        or document.get("decision_eligibility_asserted") is not False
        or document.get("available_at") != _iso(available_at)
        or not isinstance(document.get("silver_revision_ids"), list)
        or not all(_pin(value) for value in document["silver_revision_ids"])
        or document["silver_revision_ids"] != sorted(set(document["silver_revision_ids"]))
        or not isinstance(document.get("quality"), dict)
        or not isinstance(document.get("observations"), list)
        or not isinstance(document.get("source_revisions"), list)
        or not all(isinstance(item, dict) for item in document["source_revisions"])
        or [item.get("revision_id") for item in document["source_revisions"]]
        != document["silver_revision_ids"]
        or _sha(
            _canonical(
                {
                    "version": document["version"],
                    "underlying": document["underlying"],
                    "start_date": document["start_date"],
                    "end_date": document["end_date"],
                    "silver_revision_ids": document["silver_revision_ids"],
                }
            )
        ) != artifact_id
    ):
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_SCHEMA_INVALID")
    try:
        start_date = date.fromisoformat(document["start_date"])
        end_date = date.fromisoformat(document["end_date"])
    except (TypeError, ValueError) as exc:
        raise ResearchGoldRejected("RESEARCH_GOLD_DATE_RANGE_INVALID") from exc
    if end_date < start_date:
        raise ResearchGoldRejected("RESEARCH_GOLD_DATE_RANGE_INVALID")
    if (
        not document["observations"]
        or set(document["quality"]) != {
            "valid_observation_count", "quarantined_observation_count",
            "quarantined_rows_included", "imputation_performed",
        }
        or type(document["quality"]["valid_observation_count"]) is not int
        or document["quality"]["valid_observation_count"] != len(document["observations"])
        or document["quality"]["quarantined_rows_included"] is not False
        or document["quality"]["imputation_performed"] is not False
        or type(document["quality"]["quarantined_observation_count"]) is not int
        or document["quality"]["quarantined_observation_count"] < 0
        or any(
            set(item) != _SOURCE_REVISION_KEYS
            or not _pin(item["revision_id"])
            or type(item["observation_count"]) is not int
            or type(item["quarantined_count"]) is not int
            or item["observation_count"] < 0
            or item["quarantined_count"] < 0
            or item["quarantined_count"] > item["observation_count"]
            or not all(
                _pin(item[key])
                for key in (
                    "bronze_snapshot_id",
                    "bronze_capture_event_id",
                    "bronze_envelope_hash",
                    "bronze_recording_fingerprint",
                    "silver_context_sha256",
                )
            )
            or not isinstance(item["bronze_source_label"], str)
            or not item["bronze_source_label"].strip()
            for item in document["source_revisions"]
        )
    ):
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_QUALITY_OR_MANIFEST_INVALID")
    manifest = {item["revision_id"]: item for item in document["source_revisions"]}
    if (
        set(manifest) != set(document["silver_revision_ids"])
        or sum(item["quarantined_count"] for item in manifest.values())
        != document["quality"]["quarantined_observation_count"]
    ):
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_MANIFEST_MISMATCH")
    availability_times = [_aware(item["recorded_at"]) for item in manifest.values()]
    for observation in document["observations"]:
        if not isinstance(observation, dict) or set(observation) != set(_REQUIRED_COLUMNS):
            raise ResearchGoldRejected("RESEARCH_GOLD_OBSERVATION_SCHEMA_INVALID")
        if not _pin(observation["revision_id"]):
            raise ResearchGoldRejected("RESEARCH_GOLD_OBSERVATION_REVISION_INVALID")
        source = manifest.get(observation["revision_id"])
        if (
            source is None
            or observation["quality_status"] != "VALID"
            or observation["underlying"] != document["underlying"]
            or observation["bronze_snapshot_id"] != source["bronze_snapshot_id"]
            or observation["bronze_capture_event_id"] != source["bronze_capture_event_id"]
            or observation["bronze_envelope_hash"] != source["bronze_envelope_hash"]
            or observation["bronze_recording_fingerprint"]
            != source["bronze_recording_fingerprint"]
            or observation["bronze_source_label"] != source["bronze_source_label"]
        ):
            raise ResearchGoldRejected("RESEARCH_GOLD_OBSERVATION_LINEAGE_MISMATCH")
        _aware(observation["ts"])
        availability_times.append(_aware(observation["recorded_at"]))
        if (
            not isinstance(observation["option_type"], str)
            or observation["option_type"] not in {"CE", "PE"}
        ):
            raise ResearchGoldRejected("RESEARCH_GOLD_OPTION_TYPE_INVALID")
        if observation["expiry"] is not None:
            try:
                date.fromisoformat(observation["expiry"])
            except (TypeError, ValueError) as exc:
                raise ResearchGoldRejected("RESEARCH_GOLD_EXPIRY_INVALID") from exc
    if available_at != max(availability_times):
        raise ResearchGoldRejected("RESEARCH_GOLD_AVAILABILITY_MISMATCH")
    return {
        "status": "AVAILABLE",
        "artifact": document,
        "artifact_sha256": digest,
        "decision_eligibility_asserted": False,
    }


def replay_research_gold_option_chain(
    silver: duckdb.DuckDBPyConnection,
    *,
    artifact: dict[str, Any],
    expected_sha256: str,
) -> dict[str, Any]:
    """Rebuild from exact Silver revision identities and compare canonical bytes."""
    if (
        not isinstance(artifact, dict)
        or set(artifact) != _ARTIFACT_KEYS
        or artifact.get("version") != VERSION
        or artifact.get("decision_eligibility_asserted") is not False
        or not isinstance(artifact.get("silver_revision_ids"), list)
        or not all(_pin(value) for value in artifact["silver_revision_ids"])
        or artifact["silver_revision_ids"] != sorted(set(artifact["silver_revision_ids"]))
    ):
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_SCHEMA_INVALID")
    if not _pin(expected_sha256) or _sha(_canonical(artifact)) != expected_sha256:
        raise ResearchGoldRejected("RESEARCH_GOLD_ARTIFACT_HASH_MISMATCH")
    rebuilt_id, rebuilt, _available = _build_payload(
        silver,
        underlying=artifact["underlying"],
        start_date=date.fromisoformat(artifact["start_date"]),
        end_date=date.fromisoformat(artifact["end_date"]),
        source_revision_ids=list(artifact["silver_revision_ids"]),
    )
    if rebuilt_id != artifact.get("artifact_id") or rebuilt != _canonical(artifact):
        raise ResearchGoldRejected("RESEARCH_GOLD_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "artifact_id": rebuilt_id,
        "artifact_sha256": expected_sha256,
        "observation_count": len(artifact["observations"]),
        "decision_eligibility_asserted": False,
    }

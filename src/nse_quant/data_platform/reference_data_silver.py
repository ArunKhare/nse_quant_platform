"""Provider-neutral, exact-pinned reference-data Silver assessments.

Dataset-specific normalizers own vendor decoding and semantic validation. This
module owns immutable assessment lineage, bounded canonical output, audit,
supersession and exact replay. It does not select source authority or publish
research/decision-eligible data.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

from nse_quant.data_platform import legacy_silver_common as base
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.data_platform.reference_supersession import (
    AssessmentNode,
    resolve_supersession,
)

VERSION = "provider-reference-data-silver@1"
COMMAND = "normalize.provider_reference_data@1"
ASSESSMENTS = "reference_data_assessments"
RECORDS = "reference_data_records"
MAX_RECORDS = 10_000
MAX_RECORD_BYTES = 1_048_576
MAX_TOTAL_BYTES = 16_777_216
MAX_CONTEXT_BYTES = 16_777_216
MAX_HISTORY = 1000
_SLUG = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_NORMALIZER_VERSION = re.compile(r"^[a-z][a-z0-9_.-]{0,63}@[1-9][0-9]*$")
_REASON = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _clock(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("REFERENCE_SILVER_AWARE_EFFECTIVE_CLOCK_REQUIRED")
    return value.astimezone(UTC).isoformat()


def _parse_clock(value: object) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("REFERENCE_SILVER_CLOCK_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("REFERENCE_SILVER_CLOCK_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("REFERENCE_SILVER_CLOCK_INVALID")
    return parsed.astimezone(UTC)


def _strict_json(raw: bytes) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("REFERENCE_SILVER_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("REFERENCE_SILVER_NONFINITE_JSON")

    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("REFERENCE_SILVER_JSON_INVALID") from exc
    if _canonical(value) != raw:
        raise ValueError("REFERENCE_SILVER_JSON_NOT_CANONICAL")
    return value


@dataclass(frozen=True, slots=True)
class NormalizedReferenceRecord:
    """One normalizer disposition for one retained Bronze source record."""

    source_record_id: str
    record_key: str
    normalized_payload: bytes | None
    effective_from: datetime | None = None
    effective_to: datetime | None = None
    status: str = "ACCEPTED"
    reason_code: str | None = None


@runtime_checkable
class ReferenceDataNormalizer(Protocol):
    """Explicit dataset-specific decoder and semantic validator."""

    @property
    def normalizer_id(self) -> str: ...

    @property
    def version(self) -> str: ...

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]: ...


def _row_document(row: NormalizedReferenceRecord) -> dict[str, Any]:
    if (
        not isinstance(row.source_record_id, str)
        or not row.source_record_id
        or row.source_record_id.strip() != row.source_record_id
        or not isinstance(row.record_key, str)
        or not row.record_key
        or row.record_key.strip() != row.record_key
        or len(row.record_key.encode()) > 256
    ):
        raise ValueError("REFERENCE_SILVER_RECORD_IDENTITY_INVALID")
    if row.status not in {"ACCEPTED", "QUARANTINED"}:
        raise ValueError("REFERENCE_SILVER_DISPOSITION_INVALID")
    effective_from = _clock(row.effective_from)
    effective_to = _clock(row.effective_to)
    if effective_from is not None and effective_to is not None:
        parsed_from = _parse_clock(effective_from)
        parsed_to = _parse_clock(effective_to)
        if parsed_from is None or parsed_to is None or parsed_to <= parsed_from:
            raise ValueError("REFERENCE_SILVER_EFFECTIVE_WINDOW_INVALID")
    if row.status == "ACCEPTED":
        if row.reason_code is not None or not isinstance(row.normalized_payload, bytes):
            raise ValueError("REFERENCE_SILVER_ACCEPTED_ROW_INVALID")
        if not 0 < len(row.normalized_payload) <= MAX_RECORD_BYTES:
            raise ValueError("REFERENCE_SILVER_NORMALIZED_PAYLOAD_BOUND")
        payload = _strict_json(row.normalized_payload)
        if not isinstance(payload, dict):
            raise ValueError("REFERENCE_SILVER_NORMALIZED_OBJECT_REQUIRED")
        payload_hex = row.normalized_payload.hex()
    else:
        if (
            row.normalized_payload is not None
            or not isinstance(row.reason_code, str)
            or _REASON.fullmatch(row.reason_code) is None
        ):
            raise ValueError("REFERENCE_SILVER_QUARANTINE_ROW_INVALID")
        payload_hex = None
    return {
        "source_record_id": row.source_record_id,
        "record_key": row.record_key,
        "effective_from": effective_from,
        "effective_to": effective_to,
        "status": row.status,
        "reason_code": row.reason_code,
        "normalized_payload_hex": payload_hex,
    }


def _normalized_documents(normalizer: ReferenceDataNormalizer, source: dict[str, Any]) -> tuple[bytes, ...]:
    normalizer_id = normalizer.normalizer_id
    normalizer_version = normalizer.version
    if (
        not isinstance(normalizer_id, str)
        or _SLUG.fullmatch(normalizer_id) is None
        or not isinstance(normalizer_version, str)
        or _NORMALIZER_VERSION.fullmatch(normalizer_version) is None
    ):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_IDENTITY_INVALID")
    raw_records = source["records"]
    normalizer_records = tuple(dict(row) for row in raw_records)
    output = normalizer.normalize(
        dataset=source["dataset"],
        subject=source["subject"],
        records=normalizer_records,
    )
    if (normalizer.normalizer_id, normalizer.version) != (normalizer_id, normalizer_version):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_IDENTITY_CHANGED_DURING_RUN")
    if not isinstance(output, tuple) or not 1 <= len(output) <= MAX_RECORDS:
        raise ValueError("REFERENCE_SILVER_NORMALIZER_OUTPUT_BOUND")
    if any(not isinstance(row, NormalizedReferenceRecord) for row in output):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_OUTPUT_INVALID")
    if len(output) != len(raw_records):
        raise ValueError("REFERENCE_SILVER_SOURCE_COVERAGE_MISMATCH")
    expected_ids = [row["source_record_id"] for row in raw_records]
    actual_ids = [row.source_record_id for row in output]
    if len(set(expected_ids)) != len(expected_ids) or actual_ids != expected_ids:
        raise ValueError("REFERENCE_SILVER_SOURCE_IDENTITY_MISMATCH")
    documents = tuple(_canonical(_row_document(row)) for row in output)
    total = sum(len(item) for item in documents)
    if total > MAX_TOTAL_BYTES:
        raise ValueError("REFERENCE_SILVER_TOTAL_PAYLOAD_BOUND")
    keys = []
    for raw in documents:
        row = _strict_json(raw)
        keys.append((row["record_key"], row["effective_from"]))
    if len(keys) != len(set(keys)):
        raise ValueError("REFERENCE_SILVER_DUPLICATE_EFFECTIVE_RECORD")
    return documents


def _context(source: dict[str, Any], normalizer: ReferenceDataNormalizer, rows: tuple[bytes, ...]) -> bytes:
    return _canonical(
        {
            "version": VERSION,
            "batch_key": source["batch_key"],
            "manifest_sha256": source["manifest_sha256"],
            "provider_id": source["provider_id"],
            "dataset": source["dataset"],
            "subject": source["subject"],
            "normalizer_id": normalizer.normalizer_id,
            "normalizer_version": normalizer.version,
            "source_record_ids": [row["source_record_id"] for row in source["records"]],
            "source_payload_hashes": [row["payload_sha256"] for row in source["records"]],
            "normalized_record_hashes": [_sha(row) for row in rows],
        }
    )


def _qualified(conn: Any, schema: str, table: str) -> str:
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None or not row[0]:
        raise ValueError("REFERENCE_SILVER_CATALOG_REQUIRED")
    return ".".join('"' + str(part).replace('"', '""') + '"' for part in (row[0], schema, table))


def initialize_reference_data_silver(target: Any, *, allow_shared_catalog: bool = False) -> None:
    """Initialize reference Silver in a dedicated catalog or the unified owner."""
    if allow_shared_catalog:
        schemas = {
            str(row[0])
            for row in target.execute(
                "SELECT schema_name FROM information_schema.schemata WHERE catalog_name=current_database()"
            ).fetchall()
        }
        if not {"bronze", "silver", "gold", "medallion_audit"}.issubset(schemas):
            raise ValueError("REFERENCE_SILVER_UNIFIED_OWNER_SCHEMA_REQUIRED")
    elif target.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_catalog=current_database() "
        "AND table_schema NOT IN ('silver','medallion_audit') LIMIT 1"
    ).fetchone():
        raise ValueError("REFERENCE_SILVER_DEDICATED_DATABASE_REQUIRED")
    ledger = AuditLedger(target)
    ledger.initialize()
    assessments = _qualified(target, "silver", ASSESSMENTS)
    records = _qualified(target, "silver", RECORDS)
    catalog = assessments.split(".", 1)[0]
    target.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.silver")
    target.execute(
        f"""CREATE TABLE IF NOT EXISTS {assessments} (
            revision_id VARCHAR PRIMARY KEY,
            input_revision_id VARCHAR NOT NULL,
            normalizer_id VARCHAR NOT NULL,
            normalizer_version VARCHAR NOT NULL,
            batch_key VARCHAR NOT NULL,
            manifest_sha256 VARCHAR NOT NULL,
            context BLOB NOT NULL,
            context_sha256 VARCHAR NOT NULL,
            supersedes_json VARCHAR NOT NULL,
            first_job_id VARCHAR NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL
        )"""
    )
    target.execute(
        f"""CREATE TABLE IF NOT EXISTS {records} (
            revision_id VARCHAR NOT NULL,
            ordinal BIGINT NOT NULL,
            source_observation_id VARCHAR NOT NULL,
            record_bytes BLOB NOT NULL,
            record_sha256 VARCHAR NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY(revision_id, ordinal)
        )"""
    )
    target.execute(f"ALTER TABLE {records} ADD COLUMN IF NOT EXISTS source_observation_id VARCHAR")
    target.execute(
        f"UPDATE {records} SET source_observation_id = "
        "json_extract_string(CAST(record_bytes AS VARCHAR), '$.source_record_id') "
        "WHERE source_observation_id IS NULL"
    )
    if target.execute(f"SELECT 1 FROM {records} WHERE source_observation_id IS NULL LIMIT 1").fetchone():
        raise ValueError("REFERENCE_SILVER_SOURCE_OBSERVATION_BACKFILL_FAILED")
    target.execute(f"ALTER TABLE {records} ALTER COLUMN source_observation_id SET NOT NULL")


def _read_header(reader: Any, revision_id: str, expected_sha256: str) -> tuple[Any, ...]:
    rows = reader.execute(
        f"SELECT input_revision_id,normalizer_id,normalizer_version,batch_key,manifest_sha256,"
        f"CASE WHEN octet_length(context)<=? THEN context END,context_sha256,supersedes_json,"
        f"first_job_id,recorded_at FROM {_qualified(reader, 'silver', ASSESSMENTS)} "
        "WHERE revision_id=? LIMIT 2",
        [MAX_CONTEXT_BYTES, revision_id],
    ).fetchall()
    if len(rows) != 1 or rows[0][5] is None:
        raise ValueError("REFERENCE_SILVER_ASSESSMENT_MISSING_OR_AMBIGUOUS")
    row = rows[0]
    context = bytes(row[5])
    if _sha(context) != row[6] or row[6] != expected_sha256:
        raise ValueError("REFERENCE_SILVER_CONTEXT_PIN_MISMATCH")
    expected_revision = _sha(_canonical([VERSION, row[0], row[2], row[6]]))
    if expected_revision != revision_id:
        raise ValueError("REFERENCE_SILVER_REVISION_IDENTITY_MISMATCH")
    if not isinstance(row[7], str) or len(row[7].encode()) > 131072:
        raise ValueError("REFERENCE_SILVER_SUPERSESSION_BOUND")
    return row


def _verify_audit(reader: Any, job_id: str, revision_id: str, context_sha: str) -> None:
    jobs = _qualified(reader, "medallion_audit", "jobs")
    events = _qualified(reader, "medallion_audit", "job_events")
    job = reader.execute(
        f"SELECT command_name,scope_ref,config_hash,created_at FROM {jobs} WHERE job_id=? LIMIT 2",
        [job_id],
    ).fetchall()
    input_revision = reader.execute(
        f"SELECT input_revision_id FROM {_qualified(reader, 'silver', ASSESSMENTS)} WHERE revision_id=?",
        [revision_id],
    ).fetchone()
    if (
        input_revision is None
        or len(job) != 1
        or job[0][:3]
        != (
            COMMAND,
            "sha256:" + input_revision[0],
            context_sha,
        )
    ):
        raise ValueError("REFERENCE_SILVER_AUDIT_IDENTITY_MISMATCH")
    states = reader.execute(
        f"SELECT event_index,state,reason_code,recorded_at FROM {events} WHERE job_id=? ORDER BY event_index LIMIT 5",
        [job_id],
    ).fetchall()
    if [row[:3] for row in states] != [
        (1, "PLANNED", None),
        (2, "RUNNING", None),
        (3, "SUCCEEDED", None),
    ]:
        raise ValueError("REFERENCE_SILVER_AUDIT_NOT_SUCCEEDED")
    timestamps = reader.execute(
        f"SELECT recorded_at FROM {_qualified(reader, 'silver', ASSESSMENTS)} "
        "WHERE revision_id=? UNION ALL SELECT recorded_at FROM "
        f"{_qualified(reader, 'silver', RECORDS)} WHERE revision_id=?",
        [revision_id, revision_id],
    ).fetchall()
    clocks = [job[0][3], *(row[3] for row in states), *(row[0] for row in timestamps)]
    if any(not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None for value in clocks):
        raise ValueError("REFERENCE_SILVER_AUDIT_CLOCK_INVALID")
    created_at, planned_at, running_at, succeeded_at = (
        value.astimezone(UTC) for value in (clocks[0], clocks[1], clocks[2], clocks[3])
    )
    recorded = [value.astimezone(UTC) for value in clocks[4:]]
    if (
        not created_at <= planned_at <= running_at <= succeeded_at
        or not recorded
        or any(not running_at <= value <= succeeded_at for value in recorded)
    ):
        raise ValueError("REFERENCE_SILVER_AUDIT_CLOCK_ORDER_INVALID")


def normalize_reference_data_batch(
    bronze: Any,
    target: Any,
    *,
    batch_key: str,
    manifest_sha256: str,
    normalizer: ReferenceDataNormalizer,
    actor_id: str,
    code_revision: str,
    initialize: bool = False,
    allow_shared_catalog: bool = False,
) -> dict[str, Any]:
    """Normalize one exact Bronze batch into append-only Silver assessments."""
    if not isinstance(normalizer, ReferenceDataNormalizer):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_PROTOCOL_REQUIRED")
    if not actor_id.strip() or not re.fullmatch(r"[a-f0-9]{40}", code_revision):
        raise ValueError("REFERENCE_SILVER_EXECUTION_IDENTITY_REQUIRED")
    if allow_shared_catalog:
        if bronze is not target:
            raise ValueError("REFERENCE_SILVER_SHARED_OWNER_CONNECTION_REQUIRED")
        initialize_reference_data_silver(target, allow_shared_catalog=True)
    else:
        base.separate(bronze, target)
        base.readonly(bronze)
        if initialize:
            initialize_reference_data_silver(target)
        if target.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_catalog=current_database() "
            "AND table_schema NOT IN ('silver','medallion_audit') LIMIT 1"
        ).fetchone():
            raise ValueError("REFERENCE_SILVER_DEDICATED_DATABASE_REQUIRED")
    source = read_reference_data_batch(bronze, batch_key=batch_key, expected_manifest_sha256=manifest_sha256)
    rows = _normalized_documents(normalizer, source)
    context = _context(source, normalizer, rows)
    if len(context) > MAX_CONTEXT_BYTES:
        raise ValueError("REFERENCE_SILVER_CONTEXT_BOUND")
    context_sha = _sha(context)
    input_revision = _sha(_canonical([VERSION, batch_key, manifest_sha256, normalizer.normalizer_id]))
    revision_id = _sha(_canonical([VERSION, input_revision, normalizer.version, context_sha]))
    assessments = _qualified(target, "silver", ASSESSMENTS)
    previous = target.execute(
        f"SELECT revision_id,normalizer_version,context_sha256 FROM {assessments} "
        "WHERE input_revision_id=? ORDER BY revision_id LIMIT ?",
        [input_revision, MAX_HISTORY + 1],
    ).fetchall()
    if len(previous) > MAX_HISTORY:
        raise ValueError("REFERENCE_SILVER_ASSESSMENT_HISTORY_LIMIT")
    same_version = [row for row in previous if row[1] == normalizer.version]
    if same_version and any(row[2] != context_sha for row in same_version):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_VERSION_CONTENT_MISMATCH")
    supersedes = [row[0] for row in previous]
    ledger = AuditLedger(target)
    ledger.register_contract(
        DatasetContract(
            name="silver.provider_reference_data",
            version="1",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("revision_id", "ordinal"),
            required_columns=(
                "revision_id",
                "ordinal",
                "source_observation_id",
                "record_bytes",
                "recorded_at",
            ),
            owner="provider_reference_data",
        )
    )
    existing = target.execute(
        f"SELECT context,context_sha256,first_job_id FROM {assessments} WHERE revision_id=?",
        [revision_id],
    ).fetchone()
    if existing is not None:
        if bytes(existing[0]) != context or existing[1] != context_sha:
            raise ValueError("REFERENCE_SILVER_REVISION_CONTENT_MISMATCH")
        stored = target.execute(
            f"SELECT ordinal,source_observation_id,record_bytes,record_sha256 FROM "
            f"{_qualified(target, 'silver', RECORDS)} "
            "WHERE revision_id=? ORDER BY ordinal",
            [revision_id],
        ).fetchall()
        if [(r[0], r[1], bytes(r[2]), r[3]) for r in stored] != [
            (i, _strict_json(row)["source_record_id"], row, _sha(row)) for i, row in enumerate(rows)
        ]:
            raise ValueError("REFERENCE_SILVER_RECORD_CONTENT_MISMATCH")
        job = str(existing[2])
        _verify_audit(target, job, revision_id, context_sha)
        inserted = False
    else:
        job = ledger.plan_job(
            command_name=COMMAND,
            actor_id=actor_id,
            scope_ref="sha256:" + input_revision,
            code_revision=code_revision,
            config_hash=context_sha,
        )
        with ledger.execution(job):
            target.execute("BEGIN TRANSACTION")
            try:
                target.execute(
                    f"INSERT INTO {assessments} VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [
                        revision_id,
                        input_revision,
                        normalizer.normalizer_id,
                        normalizer.version,
                        batch_key,
                        manifest_sha256,
                        context,
                        context_sha,
                        json.dumps(supersedes, separators=(",", ":")),
                        job,
                        datetime.now(UTC),
                    ],
                )
                for ordinal, row in enumerate(rows):
                    target.execute(
                        f"INSERT INTO {_qualified(target, 'silver', RECORDS)} "
                        "(revision_id,ordinal,source_observation_id,record_bytes,"
                        "record_sha256,recorded_at) VALUES (?,?,?,?,?,?)",
                        [
                            revision_id,
                            ordinal,
                            _strict_json(row)["source_record_id"],
                            row,
                            _sha(row),
                            datetime.now(UTC),
                        ],
                    )
                target.execute("COMMIT")
            except BaseException:
                target.execute("ROLLBACK")
                raise
        inserted = True
    fingerprint = _sha(_canonical([VERSION, revision_id, context_sha]))
    return {
        "revision_id": revision_id,
        "input_revision_id": input_revision,
        "context_sha256": context_sha,
        "recording_fingerprint": fingerprint,
        "job_id": job,
        "record_count": len(rows),
        "inserted": inserted,
        "decision_eligibility_asserted": False,
    }


def read_reference_data_silver(
    bronze: Any,
    reader: Any,
    *,
    revision_id: str,
    expected_context_sha256: str,
    normalizer: ReferenceDataNormalizer,
    allow_shared_catalog: bool = False,
) -> dict[str, Any]:
    """Revalidate exact Bronze source and normalizer output before returning Silver."""
    if not isinstance(normalizer, ReferenceDataNormalizer):
        raise ValueError("REFERENCE_SILVER_NORMALIZER_PROTOCOL_REQUIRED")
    if not base.pin(revision_id) or not base.pin(expected_context_sha256):
        raise ValueError("REFERENCE_SILVER_EXACT_PINS_REQUIRED")
    if not allow_shared_catalog:
        base.separate(bronze, reader)
        base.readonly(bronze)
        base.readonly(reader)
    elif bronze is not reader:
        raise ValueError("REFERENCE_SILVER_SHARED_CATALOG_SAME_CONNECTION_REQUIRED")
    reader.execute("BEGIN TRANSACTION")
    try:
        header = _read_header(reader, revision_id, expected_context_sha256)
        input_revision, normalizer_id, normalizer_version, batch_key, manifest_sha = header[:5]
        if (normalizer.normalizer_id, normalizer.version) != (normalizer_id, normalizer_version):
            raise ValueError("REFERENCE_SILVER_NORMALIZER_VERSION_UNAVAILABLE")
        context = bytes(header[5])
        coverage = reader.execute(
            f"SELECT count(*),coalesce(sum(octet_length(record_bytes)),0),"
            f"coalesce(max(octet_length(record_bytes)),0) FROM "
            f"{_qualified(reader, 'silver', RECORDS)} WHERE revision_id=?",
            [revision_id],
        ).fetchone()
        if (
            coverage is None
            or type(coverage[0]) is not int
            or not 1 <= coverage[0] <= MAX_RECORDS
            or type(coverage[1]) is not int
            or coverage[1] > MAX_TOTAL_BYTES
            or type(coverage[2]) is not int
            or coverage[2] > MAX_RECORD_BYTES
        ):
            raise ValueError("REFERENCE_SILVER_RECORD_RESOURCE_BOUND")
        rows = reader.execute(
            f"SELECT ordinal,source_observation_id,record_bytes,record_sha256 FROM "
            f"{_qualified(reader, 'silver', RECORDS)} "
            "WHERE revision_id=? ORDER BY ordinal LIMIT ?",
            [revision_id, MAX_RECORDS + 1],
        ).fetchall()
        if len(rows) != coverage[0]:
            raise ValueError("REFERENCE_SILVER_RECORD_COVERAGE_MISMATCH")
        record_bytes = tuple(bytes(row[2]) for row in rows if row[2] is not None)
        if len(record_bytes) != len(rows) or any(
            row[0] != index or row[3] != _sha(record_bytes[index]) for index, row in enumerate(rows)
        ):
            raise ValueError("REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH")
        try:
            source_ids = tuple(_strict_json(record_bytes[index])["source_record_id"] for index in range(len(rows)))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH") from exc
        if any(row[1] != source_ids[index] for index, row in enumerate(rows)):
            raise ValueError("REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH")
        _verify_audit(reader, header[8], revision_id, expected_context_sha256)
        history_rows = reader.execute(
            f"SELECT revision_id,input_revision_id,supersedes_json FROM "
            f"{_qualified(reader, 'silver', ASSESSMENTS)} "
            "WHERE input_revision_id=? ORDER BY revision_id LIMIT ?",
            [input_revision, MAX_HISTORY + 1],
        ).fetchall()
        if len(history_rows) > MAX_HISTORY:
            raise ValueError("REFERENCE_SILVER_ASSESSMENT_HISTORY_LIMIT")
        nodes = []
        for item in history_rows:
            links = json.loads(item[2])
            if not isinstance(links, list):
                raise ValueError("REFERENCE_SILVER_SUPERSESSION_INVALID")
            nodes.append(AssessmentNode(item[0], item[1], tuple(links)))
        resolution = resolve_supersession(tuple(nodes), revision_id)
        if resolution.reason_code != "ACTIVE_PINNED_ASSESSMENT":
            raise ValueError("REFERENCE_SILVER_" + resolution.reason_code)
        if _sha(_canonical([VERSION, input_revision, normalizer_version, expected_context_sha256])) != revision_id:
            raise ValueError("REFERENCE_SILVER_REVISION_IDENTITY_MISMATCH")
        reader.execute("COMMIT")
    except BaseException:
        reader.execute("ROLLBACK")
        raise

    source = read_reference_data_batch(bronze, batch_key=batch_key, expected_manifest_sha256=manifest_sha)
    rebuilt = _normalized_documents(normalizer, source)
    rebuilt_context = _context(source, normalizer, rebuilt)
    if rebuilt != record_bytes or rebuilt_context != context or _sha(rebuilt_context) != expected_context_sha256:
        raise ValueError("REFERENCE_SILVER_SOURCE_REPLAY_MISMATCH")
    return {
        "revision_id": revision_id,
        "input_revision_id": input_revision,
        "batch_key": batch_key,
        "manifest_sha256": manifest_sha,
        "provider_id": source["provider_id"],
        "dataset": source["dataset"],
        "subject": source["subject"],
        "records": tuple(_strict_json(row) for row in record_bytes),
        "source_verified": True,
        "supersession_resolved": True,
        "decision_eligibility_asserted": False,
    }

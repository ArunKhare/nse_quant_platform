"""Exact-pinned verification and replay of provider-neutral reference Bronze batches.

This reader verifies the original append-only batch and its audit lineage. It
does not parse provider payloads, normalize datasets, select source authority,
or grant research/decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore

VERSION = "provider-reference-data-bronze-ingestion@1"
COMMAND = "ingest.provider_reference_data@1"
PAYLOAD_FORMAT = "provider-reference-payload@1"
ORIGIN_KIND = "reference_import"
MAX_RECORDS = 10_000
MAX_MANIFEST_BYTES = 16_777_216
_PROVIDER_ID = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ACQUISITION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _strict_json(raw: bytes) -> Any:
    def pairs(values: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in values:
            if key in result:
                raise ValueError("REFERENCE_MANIFEST_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("REFERENCE_MANIFEST_NONFINITE_JSON")

    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("REFERENCE_MANIFEST_MALFORMED") from exc
    if _canonical(value) != raw:
        raise ValueError("REFERENCE_MANIFEST_NOT_CANONICAL")
    return value


def _clock(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("REFERENCE_CLOCK_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("REFERENCE_CLOCK_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("REFERENCE_CLOCK_INVALID")
    return parsed.astimezone(UTC)


def _qualified(connection: Any, schema: str, table: str) -> str:
    row = connection.execute("SELECT current_database()").fetchone()
    if row is None or not row[0]:
        raise ValueError("REFERENCE_BRONZE_CATALOG_REQUIRED")
    return ".".join(
        '"' + str(part).replace('"', '""') + '"' for part in (row[0], schema, table)
    )


def read_reference_data_batch(
    bronze: Any,
    *,
    batch_key: str,
    expected_manifest_sha256: str,
) -> dict[str, Any]:
    """Verify and return exact raw bytes for one immutable reference-data batch.

    The caller supplies both the deterministic batch identity and the manifest
    hash. Any missing, conflicting, altered, unaudited, or unsupported evidence
    blocks the entire batch; no partial records are returned.
    """
    if (
        not isinstance(batch_key, str)
        or len(batch_key) != 64
        or any(char not in "0123456789abcdef" for char in batch_key)
        or not isinstance(expected_manifest_sha256, str)
        or len(expected_manifest_sha256) != 64
        or any(char not in "0123456789abcdef" for char in expected_manifest_sha256)
    ):
        raise ValueError("EXACT_REFERENCE_BATCH_AND_MANIFEST_PINS_REQUIRED")

    store = BronzeEventStore(bronze)
    store.verify_target()
    batches = store.object_name("ingest_batches")
    artifacts = store.object_name("input_artifacts")
    variants = store.object_name("event_variants")
    jobs = _qualified(bronze, "medallion_audit", "jobs")
    job_events = _qualified(bronze, "medallion_audit", "job_events")

    bronze.execute("BEGIN TRANSACTION")
    try:
        batch_rows = bronze.execute(
            f"SELECT batch_fingerprint,input_file_hash,input_events,inserted_variants,"
            f"exact_retries,conflict_variants,last_sequence,job_id "
            f"FROM {batches} WHERE batch_key=? LIMIT 2",
            [batch_key],
        ).fetchall()
        if len(batch_rows) != 1:
            raise ValueError("REFERENCE_BATCH_MISSING_OR_AMBIGUOUS")
        batch = batch_rows[0]
        if batch[1] != expected_manifest_sha256:
            raise ValueError("REFERENCE_MANIFEST_PIN_MISMATCH")
        if (
            type(batch[2]) is not int
            or not 1 <= batch[2] <= MAX_RECORDS
            or batch[3] != batch[2]
            or batch[4] != 0
            or batch[5] != 0
            or type(batch[6]) is not int
            or batch[6] <= 0
        ):
            raise ValueError("REFERENCE_BATCH_COMMIT_CONTRACT_MISMATCH")

        artifact_rows = bronze.execute(
            f"SELECT CASE WHEN octet_length(artifact_bytes)<=? THEN artifact_bytes END,"
            f"first_job_id FROM {artifacts} WHERE artifact_hash=? LIMIT 2",
            [MAX_MANIFEST_BYTES, expected_manifest_sha256],
        ).fetchall()
        if (
            len(artifact_rows) != 1
            or artifact_rows[0][0] is None
            or artifact_rows[0][1] != batch[7]
        ):
            raise ValueError("REFERENCE_MANIFEST_ARTIFACT_MISSING_OR_MISMATCHED")
        manifest_raw = bytes(artifact_rows[0][0])
        if _sha(manifest_raw) != expected_manifest_sha256:
            raise ValueError("REFERENCE_MANIFEST_HASH_MISMATCH")
        manifest = _strict_json(manifest_raw)
        required_manifest = {
            "version",
            "source_label",
            "provider_id",
            "dataset",
            "subject",
            "from",
            "to",
            "records",
        }
        if not isinstance(manifest, dict) or frozenset(manifest) not in {
            frozenset(required_manifest),
            frozenset(required_manifest | {"acquisition_id"}),
        }:
            raise ValueError("REFERENCE_MANIFEST_FIELDS_MISMATCH")
        acquisition_id = manifest.get("acquisition_id")
        if "acquisition_id" in manifest and (
            not isinstance(acquisition_id, str) or _ACQUISITION_ID.fullmatch(acquisition_id) is None
        ):
            raise ValueError("REFERENCE_MANIFEST_ACQUISITION_ID_INVALID")
        if manifest["version"] != VERSION:
            raise ValueError("REFERENCE_MANIFEST_VERSION_UNSUPPORTED")
        provider_id = manifest["provider_id"]
        dataset = manifest["dataset"]
        subject = manifest["subject"]
        if (
            not isinstance(provider_id, str)
            or _PROVIDER_ID.fullmatch(provider_id) is None
            or any(
                not isinstance(value, str)
                or not 1 <= len(value.encode()) <= 128
                or value.strip() != value
                for value in (dataset, subject)
            )
        ):
            raise ValueError("REFERENCE_MANIFEST_IDENTITY_INVALID")
        from_dt = _clock(manifest["from"])
        to_dt = _clock(manifest["to"])
        if from_dt > to_dt:
            raise ValueError("REFERENCE_MANIFEST_RANGE_INVALID")
        scope_document = [
            VERSION,
            provider_id,
            dataset,
            subject,
            from_dt.isoformat(),
            to_dt.isoformat(),
        ]
        if acquisition_id is not None:
            scope_document.append(acquisition_id)
        if _sha(_canonical(scope_document)) != batch_key:
            raise ValueError("REFERENCE_BATCH_SCOPE_MISMATCH")
        source_label = f"reference_data:{provider_id}:{batch_key[:16]}"
        if manifest["source_label"] != source_label:
            raise ValueError("REFERENCE_SOURCE_LABEL_MISMATCH")

        records = manifest["records"]
        if (
            not isinstance(records, list)
            or len(records) != batch[2]
            or len(records) > MAX_RECORDS
        ):
            raise ValueError("REFERENCE_MANIFEST_RECORD_COUNT_MISMATCH")

        job = bronze.execute(
            f"SELECT command_name,scope_ref,config_hash FROM {jobs} WHERE job_id=? LIMIT 2",
            [batch[7]],
        ).fetchall()
        expected_config = _sha(_canonical([VERSION, expected_manifest_sha256]))
        if job != [(COMMAND, "sha256:" + batch_key, expected_config)]:
            raise ValueError("REFERENCE_INGESTION_JOB_MISMATCH")
        states = bronze.execute(
            f"SELECT event_index,state,reason_code FROM {job_events} "
            "WHERE job_id=? ORDER BY event_index LIMIT 5",
            [batch[7]],
        ).fetchall()
        if states != [
            (1, "PLANNED", None),
            (2, "RUNNING", None),
            (3, "SUCCEEDED", None),
        ]:
            raise ValueError("REFERENCE_INGESTION_AUDIT_NOT_SUCCEEDED")

        event_rows = bronze.execute(
            f"SELECT capture_event_id,envelope_hash,source,capture_session_id,"
            f"source_record_id,received_at,recorded_at,exchange_ts,"
            f"CASE WHEN octet_length(payload)<=? THEN payload END,payload_hash,"
            f"payload_format,origin_kind,envelope_json,first_batch_key,first_job_id,ingest_sequence "
            f"FROM {variants} WHERE first_batch_key=? ORDER BY ingest_sequence LIMIT ?",
            [MAX_MANIFEST_BYTES, batch_key, MAX_RECORDS + 1],
        ).fetchall()
        if len(event_rows) != batch[2]:
            raise ValueError("REFERENCE_BATCH_EVENT_COUNT_MISMATCH")

        verified_records: list[dict[str, Any]] = []
        fingerprint_events: list[list[str]] = []
        total_payload_bytes = 0
        for index, row in enumerate(event_rows):
            (
                event_id,
                envelope_hash,
                source,
                session,
                record_id,
                received_at,
                recorded_at,
                source_available_at,
                payload_value,
                payload_hash,
                payload_format,
                origin_kind,
                envelope_json,
                first_batch,
                first_job,
                sequence,
            ) = row
            if payload_value is None:
                raise ValueError("REFERENCE_EVENT_PAYLOAD_RESOURCE_LIMIT")
            payload = bytes(payload_value)
            total_payload_bytes += len(payload)
            if total_payload_bytes > MAX_MANIFEST_BYTES:
                raise ValueError("REFERENCE_BATCH_PAYLOAD_SIZE_BOUND")
            if (
                source != f"reference_data:{provider_id}"
                or session != batch_key
                or not isinstance(record_id, str)
                or not 1 <= len(record_id.encode()) <= 128
                or record_id.strip() != record_id
                or payload_format != PAYLOAD_FORMAT
                or origin_kind != ORIGIN_KIND
                or first_batch != batch_key
                or first_job != batch[7]
                or _sha(payload) != payload_hash
            ):
                raise ValueError("REFERENCE_EVENT_LINEAGE_MISMATCH")
            if (
                not isinstance(received_at, datetime)
                or received_at.tzinfo is None
                or received_at.utcoffset() is None
            ):
                raise ValueError("REFERENCE_EVENT_RECEIPT_CLOCK_INVALID")
            if (
                not isinstance(recorded_at, datetime)
                or recorded_at.tzinfo is None
                or recorded_at.utcoffset() is None
            ):
                raise ValueError("REFERENCE_EVENT_RECORDING_CLOCK_INVALID")
            if source_available_at is not None and (
                not isinstance(source_available_at, datetime)
                or source_available_at.tzinfo is None
                or source_available_at > received_at
            ):
                raise ValueError("REFERENCE_EVENT_SOURCE_CLOCK_INVALID")
            event = BronzeEvent(
                source=source,
                capture_session_id=session,
                source_record_id=record_id,
                received_at=received_at,
                payload=payload,
                payload_format=payload_format,
                origin_kind=origin_kind,
                exchange_ts=source_available_at,
                provider_event_id=record_id,
            )
            if event.capture_event_id != event_id or event.envelope_hash != envelope_hash:
                raise ValueError("REFERENCE_EVENT_ENVELOPE_HASH_MISMATCH")
            try:
                envelope = _strict_json(envelope_json.encode())
            except (TypeError, ValueError) as exc:
                raise ValueError("REFERENCE_EVENT_ENVELOPE_INVALID") from exc
            if envelope != json.loads(event.envelope_json):
                raise ValueError("REFERENCE_EVENT_ENVELOPE_CONTENT_MISMATCH")
            conflicts = bronze.execute(
                f"SELECT count(*) FROM {variants} WHERE capture_event_id=?",
                [event_id],
            ).fetchone()
            if conflicts != (1,):
                raise ValueError("REFERENCE_EVENT_CONFLICT_VARIANT")
            if type(sequence) is not int or sequence <= 0:
                raise ValueError("REFERENCE_EVENT_SEQUENCE_INVALID")
            if verified_records and sequence <= verified_records[-1]["ingest_sequence"]:
                raise ValueError("REFERENCE_EVENT_SEQUENCE_ORDER_INVALID")

            manifest_record = records[index]
            if (
                not isinstance(manifest_record, dict)
                or set(manifest_record)
                != {
                    "source_record_id",
                    "payload_sha256",
                    "payload_bytes",
                    "source_available_at",
                    "received_at",
                }
                or manifest_record["source_record_id"] != record_id
                or not isinstance(manifest_record["payload_sha256"], str)
                or len(manifest_record["payload_sha256"]) != 64
                or manifest_record["payload_sha256"] != payload_hash
                or type(manifest_record["payload_bytes"]) is not int
                or manifest_record["payload_bytes"] != len(payload)
                or (
                    _clock(manifest_record["source_available_at"]) != source_available_at.astimezone(UTC)
                    if source_available_at is not None
                    else manifest_record["source_available_at"] is not None
                )
                or _clock(manifest_record["received_at"]) != received_at.astimezone(UTC)
            ):
                raise ValueError("REFERENCE_MANIFEST_EVENT_MISMATCH")

            fingerprint_events.append([event_id, envelope_hash])
            verified_records.append(
                {
                    "source_record_id": record_id,
                    "capture_event_id": event_id,
                    "envelope_hash": envelope_hash,
                    "payload_sha256": payload_hash,
                    "payload": payload,
                    "source_available_at": source_available_at,
                    "received_at": received_at,
                    "recorded_at": recorded_at,
                    "ingest_sequence": sequence,
                }
            )

        expected_fingerprint = _sha(
            _canonical(
                {
                    "input_file_hash": expected_manifest_sha256,
                    "events": fingerprint_events,
                }
            )
        )
        batch_max_sequence = max(record["ingest_sequence"] for record in verified_records)
        global_max_sequence = bronze.execute(
            f"SELECT max(ingest_sequence) FROM {variants}"
        ).fetchone()[0]
        if (
            expected_fingerprint != batch[0]
            or batch_max_sequence > batch[6]
            or global_max_sequence is None
            or batch[6] > global_max_sequence
        ):
            raise ValueError("REFERENCE_BATCH_FINGERPRINT_MISMATCH")
        bronze.execute("COMMIT")
    except BaseException:
        bronze.execute("ROLLBACK")
        raise

    return {
        "version": "provider-reference-data-bronze-reader@1",
        "batch_key": batch_key,
        "manifest_sha256": expected_manifest_sha256,
        "source_label": source_label,
        "provider_id": provider_id,
        "dataset": dataset,
        "subject": subject,
        "from_dt": from_dt,
        "to_dt": to_dt,
        "acquisition_id": acquisition_id,
        "job_id": batch[7],
        "batch_fingerprint": batch[0],
        "records": tuple(verified_records),
        "source_verified": True,
        "decision_eligibility_asserted": False,
    }

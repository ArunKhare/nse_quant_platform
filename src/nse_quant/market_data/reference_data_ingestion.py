"""Governed raw reference-data ingestion into append-only Bronze.

This boundary preserves provider bytes and source/receipt clocks. It does not
normalize calendars, rates, forwards or corporate actions, select source
authority, or grant research/decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import (
    BronzeEvent,
    BronzeEventStore,
    configured_bronze_max_payload_bytes,
)
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderPayload,
    ProviderRequest,
    ReferenceDataProvider,
    select_provider_for_requests,
)

logger = logging.getLogger(__name__)

VERSION = "provider-reference-data-bronze-ingestion@1"
COMMAND = "ingest.provider_reference_data@1"
PAYLOAD_FORMAT = "provider-reference-payload@1"
ORIGIN_KIND = "reference_import"
MAX_RECORDS = 10_000
MAX_ARTIFACT_BYTES = 16_777_216
MAX_BATCH_PAYLOAD_BYTES = 16_777_216
_REVISION = re.compile(r"^[a-f0-9]{40}$")
_ACQUISITION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _aware(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value


def _qualified(connection: Any, schema: str, table: str) -> str:
    row = connection.execute("SELECT current_database()").fetchone()
    if row is None or not row[0]:
        raise ValueError("REFERENCE_BRONZE_CATALOG_REQUIRED")
    return ".".join('"' + str(part).replace('"', '""') + '"' for part in (row[0], schema, table))


def ingest_reference_data(
    registry: MarketDataProviderRegistry,
    bronze: Any,
    *,
    provider_id: str,
    dataset: str,
    subject: str,
    from_dt: datetime,
    to_dt: datetime,
    actor_id: str,
    code_revision: str,
    acquisition_id: str | None = None,
    max_payload_bytes: int | None = None,
) -> dict[str, Any]:
    """Fetch one named reference source and retain its exact payloads in Bronze.

    Each request window is a first-write-only scope. Re-importing the same
    provider/dataset/subject/window is rejected; changed bytes require a new,
    explicitly reviewed scope rather than an overwrite or silent correction.
    """
    for value, code in (
        (from_dt, "REFERENCE_FROM_CLOCK_REQUIRED"),
        (to_dt, "REFERENCE_TO_CLOCK_REQUIRED"),
    ):
        _aware(value, code)
    if from_dt > to_dt:
        raise ValueError("REFERENCE_RANGE_INVALID")
    from_utc = from_dt.astimezone(UTC)
    to_utc = to_dt.astimezone(UTC)
    if not isinstance(dataset, str) or not 1 <= len(dataset.encode()) <= 128 or dataset.strip() != dataset:
        raise ValueError("REFERENCE_DATASET_REQUIRED")
    if not isinstance(subject, str) or not 1 <= len(subject.encode()) <= 128 or subject.strip() != subject:
        raise ValueError("REFERENCE_SUBJECT_REQUIRED")
    if not isinstance(actor_id, str) or not 1 <= len(actor_id.encode()) <= 128 or actor_id.strip() != actor_id:
        raise ValueError("REFERENCE_ACTOR_REQUIRED")
    if not isinstance(code_revision, str) or _REVISION.fullmatch(code_revision) is None:
        raise ValueError("REFERENCE_CODE_REVISION_REQUIRED")
    if acquisition_id is not None and (
        not isinstance(acquisition_id, str) or _ACQUISITION_ID.fullmatch(acquisition_id) is None
    ):
        raise ValueError("REFERENCE_ACQUISITION_ID_INVALID")
    payload_limit = (
        min(configured_bronze_max_payload_bytes(), MAX_BATCH_PAYLOAD_BYTES)
        if max_payload_bytes is None
        else max_payload_bytes
    )
    if (
        isinstance(payload_limit, bool)
        or not isinstance(payload_limit, int)
        or not 1 <= payload_limit <= MAX_BATCH_PAYLOAD_BYTES
    ):
        raise ValueError("REFERENCE_PAYLOAD_LIMIT_INVALID")

    scope_document = [
        VERSION,
        provider_id,
        dataset,
        subject,
        from_utc.isoformat(),
        to_utc.isoformat(),
    ]
    if acquisition_id is not None:
        scope_document.append(acquisition_id)
    scope = _sha(_canonical(scope_document))
    source_label = f"reference_data:{provider_id}:{scope[:16]}"

    request = ProviderRequest("reference", dataset, "reference")
    provider = select_provider_for_requests(registry, provider_id, (request,))
    if not isinstance(provider, ReferenceDataProvider):
        raise TypeError("REFERENCE_DATA_PROVIDER_PROTOCOL_REQUIRED")

    store = BronzeEventStore(bronze)
    store.verify_target()
    jobs = _qualified(bronze, "medallion_audit", "jobs")
    variants = store.object_name("event_variants")
    batches = store.object_name("ingest_batches")
    for table, field, scope_value in (
        (jobs, "scope_ref", "sha256:" + scope),
        (variants, "capture_session_id", scope),
        (batches, "batch_key", scope),
    ):
        if bronze.execute(f'SELECT 1 FROM {table} WHERE "{field}"=? LIMIT 1', [scope_value]).fetchone():
            raise ValueError("REFERENCE_DATA_FIRST_WRITE_ORIGINAL_OBLIGATION")

    payloads = provider.fetch_reference_data(dataset, subject, from_utc, to_utc)
    if not isinstance(payloads, tuple) or not payloads:
        raise ValueError("REFERENCE_DATA_PAYLOADS_REQUIRED")
    if len(payloads) > MAX_RECORDS:
        raise ValueError("REFERENCE_DATA_RECORD_BOUND")

    prepared: list[ProviderPayload] = []
    seen_ids: set[str] = set()
    total_payload_bytes = 0
    source = f"reference_data:{provider_id}"

    for item in payloads:
        if not isinstance(item, ProviderPayload):
            raise TypeError("REFERENCE_PROVIDER_PAYLOAD_MODEL_REQUIRED")
        if len(item.source_record_id.encode()) > 128:
            raise ValueError("REFERENCE_SOURCE_RECORD_ID_BOUND")
        if item.source_record_id in seen_ids:
            raise ValueError("REFERENCE_DUPLICATE_SOURCE_RECORD_ID")
        seen_ids.add(item.source_record_id)
        if len(item.payload) > payload_limit:
            raise ValueError("REFERENCE_PAYLOAD_SIZE_BOUND")
        total_payload_bytes += len(item.payload)
        if total_payload_bytes > MAX_BATCH_PAYLOAD_BYTES:
            raise ValueError("REFERENCE_BATCH_PAYLOAD_SIZE_BOUND")
        received_utc = _aware(item.received_at, "REFERENCE_RECEIPT_CLOCK_REQUIRED").astimezone(UTC)
        source_available_at = item.source_available_at
        if source_available_at is not None:
            source_utc = _aware(source_available_at, "REFERENCE_SOURCE_CLOCK_REQUIRED").astimezone(UTC)
            if source_utc > received_utc:
                raise ValueError("REFERENCE_SOURCE_CLOCK_AFTER_RECEIPT")
        prepared.append(item)

    events = tuple(
        BronzeEvent(
            source=source,
            capture_session_id=scope,
            source_record_id=item.source_record_id,
            received_at=item.received_at,
            payload=item.payload,
            payload_format=PAYLOAD_FORMAT,
            origin_kind=ORIGIN_KIND,
            exchange_ts=item.source_available_at,
            provider_event_id=item.source_record_id,
        )
        for item in prepared
    )
    manifest = _canonical(
        {
            "version": VERSION,
            "source_label": source_label,
            "provider_id": provider_id,
            "dataset": dataset,
            "subject": subject,
            "from": from_utc.isoformat(),
            "to": to_utc.isoformat(),
            **({"acquisition_id": acquisition_id} if acquisition_id is not None else {}),
            "records": [
                {
                    "source_record_id": item.source_record_id,
                    "payload_sha256": _sha(item.payload),
                    "payload_bytes": len(item.payload),
                    "source_available_at": (item.source_available_at.isoformat() if item.source_available_at else None),
                    "received_at": item.received_at.isoformat(),
                }
                for item in prepared
            ],
        }
    )
    if len(manifest) > MAX_ARTIFACT_BYTES:
        raise ValueError("REFERENCE_MANIFEST_SIZE_BOUND")
    manifest_hash = _sha(manifest)
    artifacts = store.object_name("input_artifacts")
    if bronze.execute(f'SELECT 1 FROM {artifacts} WHERE "artifact_hash"=? LIMIT 1', [manifest_hash]).fetchone():
        raise ValueError("REFERENCE_DATA_FIRST_WRITE_ORIGINAL_OBLIGATION")

    ledger = AuditLedger(bronze)
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        code_revision=code_revision,
        scope_ref="sha256:" + scope,
        config_hash=_sha(_canonical([VERSION, manifest_hash])),
    )
    with ledger.execution(job):
        receipt = store.append_batch(
            events,
            batch_key=scope,
            input_artifact=manifest,
            job_id=job,
            max_payload_bytes=payload_limit,
        )
        if (
            receipt.inserted_variants != len(events)
            or receipt.exact_retries
            or receipt.conflict_variants
            or receipt.already_committed
        ):
            raise ValueError("REFERENCE_DATA_UNEXPECTED_BRONZE_BATCH_REUSE")

    logger.debug(
        "Ingested reference data provider_id=%s dataset=%s subject=%s records=%d job_id=%s",
        provider_id,
        dataset,
        subject,
        len(events),
        job,
    )
    return {
        "source_label": source_label,
        "provider_id": provider_id,
        "dataset": dataset,
        "subject": subject,
        "acquisition_id": acquisition_id,
        "batch_key": receipt.batch_key,
        "batch_fingerprint": receipt.batch_fingerprint,
        "manifest_sha256": manifest_hash,
        "job_id": job,
        "record_count": len(events),
        "records": tuple(
            {
                "source_record_id": event.source_record_id,
                "capture_event_id": event.capture_event_id,
                "envelope_hash": event.envelope_hash,
                "payload_sha256": event.payload_hash,
                "source_available_at": event.exchange_ts,
                "received_at": event.received_at,
            }
            for event in events
        ),
        "decision_eligibility_asserted": False,
    }

"""Explicit, restartable Bronze/Silver workflows for native surface references.

Provider selection is supplied by the caller. This module never registers a
provider globally, chooses source precedence, or schedules owner work.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.native_surface_reference_normalizers import (
    MatchedForwardNormalizer,
    NSEExpiryCalendarNormalizer,
)
from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.data_platform.reference_data_silver import (
    initialize_reference_data_silver,
    normalize_reference_data_batch,
)
from nse_quant.market_data.provider_registry import MarketDataProviderRegistry, ReferenceDataProvider
from nse_quant.market_data.reference_data_ingestion import VERSION as INGESTION_VERSION
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data

CALENDAR_DATASET = "expiry_calendar"
FORWARD_DATASET = "forward_observation"
NSE_CONTRACT_MASTER_MAX_BYTES = 16_000_000


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _batch_key(
    *,
    provider_id: str,
    dataset: str,
    subject: str,
    from_dt: datetime,
    to_dt: datetime,
    acquisition_id: str | None = None,
) -> str:
    if (
        from_dt.tzinfo is None
        or from_dt.utcoffset() is None
        or to_dt.tzinfo is None
        or to_dt.utcoffset() is None
        or from_dt > to_dt
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_AWARE_RANGE_REQUIRED")
    scope = [
        INGESTION_VERSION,
        provider_id,
        dataset,
        subject,
        from_dt.astimezone(UTC).isoformat(),
        to_dt.astimezone(UTC).isoformat(),
    ]
    if acquisition_id is not None:
        if (
            not isinstance(acquisition_id, str)
            or not acquisition_id.strip()
            or acquisition_id.strip() != acquisition_id
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_ACQUISITION_ID_INVALID")
        scope.append(acquisition_id)
    return hashlib.sha256(_canonical(scope)).hexdigest()


def _acquire_and_normalize(
    bronze: Any,
    silver: Any,
    *,
    provider: ReferenceDataProvider,
    dataset: str,
    subject: str,
    from_dt: datetime,
    to_dt: datetime,
    normalizer: Any,
    actor_id: str,
    code_revision: str,
    acquisition_id: str | None = None,
    max_payload_bytes: int | None = None,
    owner_managed: bool = False,
) -> dict[str, Any]:
    initialize_reference_data_silver(silver, owner_managed=owner_managed)
    provider_id = provider.provider_id
    batch_key = _batch_key(
        provider_id=provider_id,
        dataset=dataset,
        subject=subject,
        from_dt=from_dt,
        to_dt=to_dt,
        acquisition_id=acquisition_id,
        owner_managed=owner_managed,
    )
    store = BronzeEventStore(bronze)
    store.verify_target()
    batches = store.object_name("ingest_batches")
    existing = bronze.execute(
        f"SELECT input_file_hash FROM {batches} WHERE batch_key=? LIMIT 2", [batch_key]
    ).fetchall()
    if len(existing) > 1:
        raise ValueError("NATIVE_SURFACE_REFERENCE_BATCH_AMBIGUOUS")

    if existing:
        manifest_sha256 = str(existing[0][0])
        source = read_reference_data_batch(bronze, batch_key=batch_key, expected_manifest_sha256=manifest_sha256)
        if (
            source["provider_id"] != provider_id
            or source["dataset"] != dataset
            or source["subject"] != subject
            or source.get("acquisition_id") != acquisition_id
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_EXISTING_BATCH_SCOPE_MISMATCH")
        acquisition = {
            "batch_key": batch_key,
            "manifest_sha256": manifest_sha256,
            "record_count": len(source["records"]),
            "acquisition_id": acquisition_id,
            "recovered_existing_bronze_batch": True,
        }
    else:
        registry = MarketDataProviderRegistry()
        registry.register(provider)
        acquisition = ingest_reference_data(
            registry,
            bronze,
            provider_id=provider_id,
            dataset=dataset,
            subject=subject,
            from_dt=from_dt,
            to_dt=to_dt,
            actor_id=actor_id,
            code_revision=code_revision,
            acquisition_id=acquisition_id,
            max_payload_bytes=max_payload_bytes,
        )
        if acquisition.get("batch_key") != batch_key:
            raise ValueError("NATIVE_SURFACE_REFERENCE_INGESTION_SCOPE_MISMATCH")
        acquisition = {**acquisition, "recovered_existing_bronze_batch": False}

    assessment = normalize_reference_data_batch(
        bronze,
        silver,
        batch_key=batch_key,
        manifest_sha256=str(acquisition["manifest_sha256"]),
        normalizer=normalizer,
        actor_id=actor_id,
        code_revision=code_revision,
        initialize=False,
        owner_managed=owner_managed,
    )
    if assessment.get("decision_eligibility_asserted") is not False:
        raise ValueError("NATIVE_SURFACE_REFERENCE_ELIGIBILITY_MUST_REMAIN_FALSE")
    return {
        "provider_id": provider_id,
        "dataset": dataset,
        "subject": subject,
        "acquisition": acquisition,
        "assessment": assessment,
        "assessment_pin": {
            "revision_id": assessment["revision_id"],
            "context_sha256": assessment["context_sha256"],
        },
        "decision_eligibility_asserted": False,
    }


def acquire_and_normalize_nse_expiry_calendar(
    bronze: Any,
    silver: Any,
    *,
    provider: ReferenceDataProvider,
    underlying: str,
    from_dt: datetime,
    to_dt: datetime,
    actor_id: str,
    code_revision: str,
    acquisition_id: str | None = None,
    owner_managed: bool = False,
) -> dict[str, Any]:
    """Ingest and normalize one exact NSE contract-master expiry snapshot."""
    return _acquire_and_normalize(
        bronze,
        silver,
        provider=provider,
        dataset=CALENDAR_DATASET,
        subject=underlying,
        from_dt=from_dt,
        to_dt=to_dt,
        normalizer=NSEExpiryCalendarNormalizer(),
        actor_id=actor_id,
        code_revision=code_revision,
        acquisition_id=acquisition_id,
        max_payload_bytes=NSE_CONTRACT_MASTER_MAX_BYTES,
        owner_managed=owner_managed,
    )


def acquire_and_normalize_kite_matched_forwards(
    bronze: Any,
    silver: Any,
    *,
    provider: ReferenceDataProvider,
    underlying: str,
    from_dt: datetime,
    to_dt: datetime,
    actor_id: str,
    code_revision: str,
    acquisition_id: str | None = None,
    owner_managed: bool = False,
) -> dict[str, Any]:
    """Ingest and normalize explicitly observed Kite NFO futures forwards."""
    return _acquire_and_normalize(
        bronze,
        silver,
        provider=provider,
        dataset=FORWARD_DATASET,
        subject=underlying,
        from_dt=from_dt,
        to_dt=to_dt,
        normalizer=MatchedForwardNormalizer(),
        actor_id=actor_id,
        code_revision=code_revision,
        acquisition_id=acquisition_id,
        owner_managed=owner_managed,
    )

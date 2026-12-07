"""Owner-managed acquisition and normalization of the RBI 91-day reference rate.

The deterministic daily request scope makes Bronze first-write-only ingestion
restartable: after a committed Bronze batch, the owner verifies and replays that
exact batch rather than fetching a second observation for the same scope.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.rbi_91day_tbill_proxy import (
    DATASET,
    NORMALIZER_ID,
    NORMALIZER_VERSION,
    RBI91DayTBillYieldNormalizer,
)
from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.data_platform.reference_data_silver import (
    ASSESSMENTS,
    initialize_reference_data_silver,
    normalize_reference_data_batch,
)
from nse_quant.market_data.provider_registry import MarketDataProviderRegistry
from nse_quant.market_data.rbi_tbill_auction_provider import RBI91DayTBillAuctionProvider
from nse_quant.market_data.reference_data_ingestion import VERSION as INGESTION_VERSION
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data

PROVIDER_ID = "rbi_tbill_auction"
SUBJECT = "INR"
MAX_LOOKBACK_DAYS = 10


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def rbi_reference_request_window(session_day: date) -> tuple[datetime, datetime]:
    """Return a deterministic UTC window covering the preceding 10 calendar days."""
    if not isinstance(session_day, date) or isinstance(session_day, datetime):
        raise ValueError("RBI_REFERENCE_SESSION_DATE_REQUIRED")
    start_day = session_day - timedelta(days=MAX_LOOKBACK_DAYS)
    return (
        datetime.combine(start_day, time.min, tzinfo=UTC),
        datetime.combine(session_day, time.max, tzinfo=UTC),
    )


def rbi_reference_batch_key(
    *, from_dt: datetime, to_dt: datetime
) -> str:
    """Reproduce the provider-neutral ingestion scope identity exactly."""
    if (
        from_dt.tzinfo is None
        or from_dt.utcoffset() is None
        or to_dt.tzinfo is None
        or to_dt.utcoffset() is None
        or from_dt > to_dt
    ):
        raise ValueError("RBI_REFERENCE_AWARE_REQUEST_WINDOW_REQUIRED")
    scope = [
        INGESTION_VERSION,
        PROVIDER_ID,
        DATASET,
        SUBJECT,
        from_dt.astimezone(UTC).isoformat(),
        to_dt.astimezone(UTC).isoformat(),
    ]
    return _sha(_canonical(scope))


def _recover_unassessed_rbi_batches(
    bronze: Any,
    silver: Any,
    *,
    actor_id: str,
    code_revision: str,
    exclude_batch_key: str,
    owner_managed: bool = False,
) -> list[dict[str, Any]]:
    """Resume committed RBI Bronze batches whose Silver assessment is absent."""
    store = BronzeEventStore(bronze)
    batches = store.object_name("ingest_batches")
    variants = store.object_name("event_variants")
    pending = bronze.execute(
        f"SELECT b.batch_key,b.input_file_hash FROM {batches} AS b "
        f"WHERE b.batch_key<>? AND EXISTS ("
        f"SELECT 1 FROM {variants} AS e WHERE e.first_batch_key=b.batch_key "
        "AND e.source=?) ORDER BY b.committed_at,b.batch_key",
        [exclude_batch_key, f"reference_data:{PROVIDER_ID}"],
    ).fetchall()
    assessed = {
        str(row[0])
        for row in silver.execute(
            f"SELECT batch_key FROM silver.{ASSESSMENTS} "
            "WHERE normalizer_id=? AND normalizer_version=?",
            [NORMALIZER_ID, NORMALIZER_VERSION],
        ).fetchall()
    }
    recovered: list[dict[str, Any]] = []
    for batch_key_value, manifest_value in pending:
        batch_key = str(batch_key_value)
        if batch_key in assessed:
            continue
        manifest_sha256 = str(manifest_value)
        source = read_reference_data_batch(
            bronze,
            batch_key=batch_key,
            expected_manifest_sha256=manifest_sha256,
        )
        if (
            source["provider_id"] != PROVIDER_ID
            or source["dataset"] != DATASET
            or source["subject"] != SUBJECT
        ):
            raise ValueError("RBI_REFERENCE_PENDING_BATCH_SCOPE_MISMATCH")
        result = normalize_reference_data_batch(
            bronze,
            silver,
            batch_key=batch_key,
            manifest_sha256=manifest_sha256,
            normalizer=RBI91DayTBillYieldNormalizer(),
            actor_id=actor_id,
            code_revision=code_revision,
            initialize=False,
            owner_managed=owner_managed,
        )
        if result.get("decision_eligibility_asserted") is not False:
            raise ValueError("RBI_REFERENCE_SILVER_ELIGIBILITY_MUST_REMAIN_FALSE")
        recovered.append(
            {
                "batch_key": batch_key,
                "manifest_sha256": manifest_sha256,
                "silver_revision_id": result["revision_id"],
                "record_count": result["record_count"],
                "decision_eligibility_asserted": False,
            }
        )
    return recovered


def acquire_and_normalize_rbi_reference(
    bronze: Any,
    silver: Any,
    *,
    session_day: date,
    actor_id: str,
    code_revision: str,
    owner_managed: bool = False,
) -> dict[str, Any]:
    """Acquire once per deterministic daily scope, then idempotently normalize.

    A pre-existing Bronze batch is never re-fetched. Its manifest and events are
    verified through the exact Bronze reader before Silver normalization resumes.
    """
    from_dt, to_dt = rbi_reference_request_window(session_day)
    batch_key = rbi_reference_batch_key(from_dt=from_dt, to_dt=to_dt)
    recovered_prior_batches = _recover_unassessed_rbi_batches(
        bronze,
        silver,
        actor_id=actor_id,
        code_revision=code_revision,
        exclude_batch_key=batch_key,
        owner_managed=owner_managed,
    )
    store = BronzeEventStore(bronze)
    store.verify_target()
    batch_table = store.object_name("ingest_batches")
    existing = bronze.execute(
        f"SELECT input_file_hash FROM {batch_table} WHERE batch_key=? LIMIT 2",
        [batch_key],
    ).fetchall()
    if len(existing) > 1:
        raise ValueError("RBI_REFERENCE_BRONZE_BATCH_AMBIGUOUS")

    if existing:
        manifest_sha256 = str(existing[0][0])
        source = read_reference_data_batch(
            bronze,
            batch_key=batch_key,
            expected_manifest_sha256=manifest_sha256,
        )
        if (
            source["provider_id"] != PROVIDER_ID
            or source["dataset"] != DATASET
            or source["subject"] != SUBJECT
        ):
            raise ValueError("RBI_REFERENCE_BRONZE_BATCH_SCOPE_MISMATCH")
        acquisition = {
            "batch_key": batch_key,
            "manifest_sha256": manifest_sha256,
            "record_count": len(source["records"]),
            "recovered_existing_bronze_batch": True,
            "decision_eligibility_asserted": False,
        }
    else:
        registry = MarketDataProviderRegistry()
        registry.register(RBI91DayTBillAuctionProvider())
        acquisition = ingest_reference_data(
            registry,
            bronze,
            provider_id=PROVIDER_ID,
            dataset=DATASET,
            subject=SUBJECT,
            from_dt=from_dt,
            to_dt=to_dt,
            actor_id=actor_id,
            code_revision=code_revision,
        )
        if acquisition["batch_key"] != batch_key:
            raise ValueError("RBI_REFERENCE_INGESTION_SCOPE_MISMATCH")
        acquisition = {
            **acquisition,
            "recovered_existing_bronze_batch": False,
        }

    silver_result = normalize_reference_data_batch(
        bronze,
        silver,
        batch_key=batch_key,
        manifest_sha256=str(acquisition["manifest_sha256"]),
        normalizer=RBI91DayTBillYieldNormalizer(),
        actor_id=actor_id,
        code_revision=code_revision,
        initialize=False,
        owner_managed=owner_managed,
    )
    if silver_result.get("decision_eligibility_asserted") is not False:
        raise ValueError("RBI_REFERENCE_SILVER_ELIGIBILITY_MUST_REMAIN_FALSE")
    return {
        "status": "NORMALIZED",
        "provider_id": PROVIDER_ID,
        "dataset": DATASET,
        "subject": SUBJECT,
        "session_day": session_day.isoformat(),
        "request_from": from_dt.isoformat(),
        "request_to": to_dt.isoformat(),
        "acquisition": acquisition,
        "silver": silver_result,
        "assessment_pin": {
            "revision_id": silver_result["revision_id"],
            "context_sha256": silver_result["context_sha256"],
        },
        "recovered_prior_batches": recovered_prior_batches,
        "decision_eligibility_asserted": False,
    }


def initialize_rbi_reference_silver(
    silver: Any, *, owner_managed: bool = False
) -> None:
    """Initialize reference Silver in the selected owner-controlled catalog."""
    initialize_reference_data_silver(silver, owner_managed=owner_managed)

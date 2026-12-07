from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.reference_data_silver import (
    NormalizedReferenceRecord,
    initialize_reference_data_silver,
    normalize_reference_data_batch,
)
from nse_quant.data_platform.reference_data_silver_migration import (
    inventory_reference_data_silver,
    migrate_reference_data_silver,
)
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data


class Provider:
    provider_id = "migration_fixture"
    capabilities = (ProviderCapability(("reference",), ("expiry_calendar",), ("reference",)),)

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        assert (dataset, subject) == ("expiry_calendar", "NIFTY")
        return (
            ProviderPayload(
                "calendar-001",
                b'{"expiry":"2026-12-31"}',
                datetime(2026, 11, 30, tzinfo=UTC),
                datetime(2026, 11, 30, 0, 1, tzinfo=UTC),
            ),
        )


class Normalizer:
    normalizer_id = "migration_fixture"
    version = "migration-fixture@1"

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        assert (dataset, subject) == ("expiry_calendar", "NIFTY")
        return tuple(
            NormalizedReferenceRecord(
                source_record_id=row["source_record_id"],
                record_key=subject,
                normalized_payload=json.dumps(
                    {"expiry": json.loads(row["payload"])["expiry"], "subject": subject},
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode(),
                effective_from=row["source_available_at"],
            )
            for row in records
        )


def _ingest(database: Any) -> dict[str, Any]:
    registry = MarketDataProviderRegistry()
    registry.register(Provider())
    return ingest_reference_data(
        registry,
        database,
        provider_id="migration_fixture",
        dataset="expiry_calendar",
        subject="NIFTY",
        from_dt=datetime(2026, 11, 1, tzinfo=UTC),
        to_dt=datetime(2026, 12, 1, tzinfo=UTC),
        actor_id="migration-test",
        code_revision="a" * 40,
    )


def test_reference_silver_migration_preserves_exact_assessments_and_audit(tmp_path: Path):
    source_bronze_writer = duckdb.connect(str(tmp_path / "legacy_bronze.duckdb"))
    AuditLedger(source_bronze_writer).initialize()
    BronzeEventStore(source_bronze_writer).initialize()
    source_receipt = _ingest(source_bronze_writer)
    source_bronze_writer.close()

    source_bronze = duckdb.connect(str(tmp_path / "legacy_bronze.duckdb"), read_only=True)
    target = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    legacy = duckdb.connect(str(tmp_path / "reference_data.duckdb"))
    AuditLedger(target).initialize()
    BronzeEventStore(target).initialize()
    initialize_reference_data_silver(target, owner_managed=True)
    try:
        target_receipt = _ingest(target)
        assert target_receipt["batch_key"] == source_receipt["batch_key"]
        assert target_receipt["manifest_sha256"] == source_receipt["manifest_sha256"]
        source = normalize_reference_data_batch(
            source_bronze,
            legacy,
            batch_key=source_receipt["batch_key"],
            manifest_sha256=source_receipt["manifest_sha256"],
            normalizer=Normalizer(),
            actor_id="migration-test",
            code_revision="b" * 40,
            initialize=True,
        )
        before = inventory_reference_data_silver(source_bronze, legacy, target)
        assert before["status"] == "READY"
        assert before["missing_target_revision_count"] == 1

        migrated = migrate_reference_data_silver(source_bronze, legacy, target)
        assert migrated["status"] == "MIGRATED"
        assert migrated["inserted_assessment_count"] == 1
        assert migrated["inserted_record_count"] == 1
        assert migrated["inserted_audit_job_count"] == 1
        assert migrated["inserted_audit_event_count"] == 3

        target_assessment = target.execute(
            "SELECT revision_id,context,context_sha256,supersedes_json,first_job_id "
            "FROM silver.reference_data_assessments"
        ).fetchone()
        legacy_assessment = legacy.execute(
            "SELECT revision_id,context,context_sha256,supersedes_json,first_job_id "
            "FROM silver.reference_data_assessments"
        ).fetchone()
        assert target_assessment == legacy_assessment
        assert target.execute(
            "SELECT record_bytes,record_sha256,source_observation_id "
            "FROM silver.reference_data_records WHERE revision_id=?",
            [source["revision_id"]],
        ).fetchone() == legacy.execute(
            "SELECT record_bytes,record_sha256,source_observation_id "
            "FROM silver.reference_data_records WHERE revision_id=?",
            [source["revision_id"]],
        ).fetchone()

        retried = migrate_reference_data_silver(source_bronze, legacy, target)
        assert retried["exact_retry"] is True
        assert retried["inserted_assessment_count"] == 0
        assert retried["inserted_record_count"] == 0
    finally:
        source_bronze.close()
        legacy.close()
        target.close()

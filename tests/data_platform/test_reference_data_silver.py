"""Provider-neutral reference Silver assessment integration tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.reference_data_silver import (
    NormalizedReferenceRecord,
    normalize_reference_data_batch,
    read_reference_data_silver,
)
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data


class Provider:
    provider_id = "rates_archive"
    capabilities = (ProviderCapability(("reference",), ("risk_free_rate",), ("reference",)),)

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        assert (dataset, subject) == ("risk_free_rate", "NIFTY")
        return (
            ProviderPayload(
                "rate-001",
                b'{"annual_rate":0.0625,"convention":"annual_continuously_compounded"}',
                datetime(2026, 1, 1, tzinfo=UTC),
                datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
            ),
            ProviderPayload(
                "rate-002",
                b'{"annual_rate":0.06,"convention":"annual_continuously_compounded"}',
                datetime(2026, 1, 2, tzinfo=UTC),
                datetime(2026, 1, 2, 0, 1, tzinfo=UTC),
            ),
        )


class RateNormalizer:
    normalizer_id = "canonical_rate"
    version = "canonical-rate@1"

    def __init__(self, adjustment: float = 0.0) -> None:
        self.adjustment = adjustment

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        assert dataset == "risk_free_rate"
        output = []
        for row in records:
            source = json.loads(row["payload"])
            payload = json.dumps(
                {
                    "annual_rate": source["annual_rate"] + self.adjustment,
                    "convention": source["convention"],
                    "subject": subject,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
            output.append(
                NormalizedReferenceRecord(
                    source_record_id=row["source_record_id"],
                    record_key=subject,
                    effective_from=row["source_available_at"],
                    normalized_payload=payload,
                )
            )
        return tuple(output)


class QuarantineNormalizer:
    normalizer_id = "strict_rate"
    version = "strict-rate@1"

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        return tuple(
            NormalizedReferenceRecord(
                source_record_id=row["source_record_id"],
                record_key=row["source_record_id"],
                normalized_payload=None,
                status="QUARANTINED",
                reason_code="SOURCE_FORMAT_UNSUPPORTED",
            )
            for row in records
        )


def _connections(tmp_path: Path) -> tuple[Any, Path, Path]:
    bronze_path = tmp_path / "bronze.duckdb"
    silver_path = tmp_path / "silver.duckdb"
    bronze = duckdb.connect(str(bronze_path))
    AuditLedger(bronze).initialize()
    BronzeEventStore(bronze).initialize()
    return bronze, bronze_path, silver_path


def _ingest(bronze: Any) -> dict[str, Any]:
    registry = MarketDataProviderRegistry()
    registry.register(Provider())
    return ingest_reference_data(
        registry,
        bronze,
        provider_id="rates_archive",
        dataset="risk_free_rate",
        subject="NIFTY",
        from_dt=datetime(2026, 1, 1, tzinfo=UTC),
        to_dt=datetime(2026, 1, 31, tzinfo=UTC),
        actor_id="test-operator",
        code_revision="a" * 40,
    )


def _persist(bronze_path: Path, silver_path: Path, receipt: dict[str, Any], normalizer: Any) -> dict[str, Any]:
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(silver_path)) as silver,
    ):
        return normalize_reference_data_batch(
            bronze,
            silver,
            batch_key=receipt["batch_key"],
            manifest_sha256=receipt["manifest_sha256"],
            normalizer=normalizer,
            actor_id="test-operator",
            code_revision="b" * 40,
            initialize=True,
        )


def test_reference_silver_normalizes_and_replays_exact_bronze_batch(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    persisted = _persist(bronze_path, silver_path, receipt, RateNormalizer())

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
    ):
        result = read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=RateNormalizer(),
        )

    assert result["source_verified"] is True
    assert result["supersession_resolved"] is True
    assert result["decision_eligibility_asserted"] is False
    assert len(result["records"]) == 2
    first = result["records"][0]
    assert first["status"] == "ACCEPTED"
    assert json.loads(bytes.fromhex(first["normalized_payload_hex"]))["annual_rate"] == 0.0625


def test_reference_silver_can_normalize_and_replay_on_unified_owner_connection(
    tmp_path: Path,
) -> None:
    conn = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    AuditLedger(conn).initialize()
    BronzeEventStore(conn).initialize()
    try:
        receipt = _ingest(conn)
        persisted = normalize_reference_data_batch(
            conn,
            conn,
            batch_key=receipt["batch_key"],
            manifest_sha256=receipt["manifest_sha256"],
            normalizer=RateNormalizer(),
            actor_id="medallion_store_owner",
            code_revision="b" * 40,
            initialize=True,
            owner_managed=True,
        )
        replayed = read_reference_data_silver(
            conn,
            conn,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=RateNormalizer(),
            owner_managed=True,
        )
        assert replayed["source_verified"] is True
        assert replayed["supersession_resolved"] is True
        assert replayed["decision_eligibility_asserted"] is False
        assert len(replayed["records"]) == 2
        assert conn.execute(
            "SELECT count(*) FROM silver.reference_data_assessments"
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM silver.reference_data_records"
        ).fetchone() == (2,)
    finally:
        conn.close()


def test_reference_silver_owner_mode_rejects_distinct_connections(tmp_path: Path) -> None:
    bronze = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    silver = duckdb.connect(str(tmp_path / "other.duckdb"))
    AuditLedger(bronze).initialize()
    BronzeEventStore(bronze).initialize()
    try:
        with pytest.raises(
            ValueError, match="REFERENCE_SILVER_UNIFIED_OWNER_CONNECTION_REQUIRED"
        ):
            normalize_reference_data_batch(
                bronze,
                silver,
                batch_key="a" * 64,
                manifest_sha256="b" * 64,
                normalizer=RateNormalizer(),
                actor_id="medallion_store_owner",
                code_revision="b" * 40,
                owner_managed=True,
            )
    finally:
        silver.close()
        bronze.close()


def test_reference_silver_retains_quarantine_without_promoting_it(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    persisted = _persist(bronze_path, silver_path, receipt, QuarantineNormalizer())

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
    ):
        result = read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=QuarantineNormalizer(),
        )

    assert {row["status"] for row in result["records"]} == {"QUARANTINED"}
    assert {row["reason_code"] for row in result["records"]} == {"SOURCE_FORMAT_UNSUPPORTED"}
    assert result["decision_eligibility_asserted"] is False


def test_new_normalizer_version_supersedes_old_assessment(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    old = _persist(bronze_path, silver_path, receipt, RateNormalizer())

    class RateNormalizerV2(RateNormalizer):
        version = "canonical-rate@2"

    new = _persist(bronze_path, silver_path, receipt, RateNormalizerV2())

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
        pytest.raises(ValueError, match="REFERENCE_SILVER_ASSESSMENT_SUPERSEDED"),
    ):
        read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=old["revision_id"],
            expected_context_sha256=old["context_sha256"],
            normalizer=RateNormalizer(),
        )

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
    ):
        current = read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=new["revision_id"],
            expected_context_sha256=new["context_sha256"],
            normalizer=RateNormalizerV2(),
        )
    assert current["supersession_resolved"] is True


def test_same_normalizer_version_cannot_emit_different_content(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    _persist(bronze_path, silver_path, receipt, RateNormalizer())
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path)) as silver,
        pytest.raises(ValueError, match="REFERENCE_SILVER_NORMALIZER_VERSION_CONTENT_MISMATCH"),
    ):
        normalize_reference_data_batch(
            bronze_reader,
            silver,
            batch_key=receipt["batch_key"],
            manifest_sha256=receipt["manifest_sha256"],
            normalizer=RateNormalizer(adjustment=0.001),
            actor_id="test-operator",
            code_revision="b" * 40,
        )


def test_reference_silver_exact_retry_reuses_original_audit_job(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    first = _persist(bronze_path, silver_path, receipt, RateNormalizer())
    second = _persist(bronze_path, silver_path, receipt, RateNormalizer())
    assert second["inserted"] is False
    assert second["revision_id"] == first["revision_id"]
    assert second["job_id"] == first["job_id"]


def test_reference_silver_reader_rejects_tampered_source_observation_id(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    persisted = _persist(bronze_path, silver_path, receipt, RateNormalizer())
    with duckdb.connect(str(silver_path)) as writer:
        writer.execute(
            'UPDATE "silver"."silver".reference_data_records '
            "SET source_observation_id='tampered' "
            "WHERE revision_id=? AND ordinal=0",
            [persisted["revision_id"]],
        )

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
        pytest.raises(ValueError, match="REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH"),
    ):
        read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=RateNormalizer(),
        )


def test_reference_silver_reader_rejects_tampered_normalized_record(tmp_path: Path) -> None:
    bronze, bronze_path, silver_path = _connections(tmp_path)
    receipt = _ingest(bronze)
    bronze.close()
    persisted = _persist(bronze_path, silver_path, receipt, RateNormalizer())
    with duckdb.connect(str(silver_path)) as writer:
        writer.execute(
            'UPDATE "silver"."silver".reference_data_records '
            "SET record_bytes=? WHERE revision_id=? AND ordinal=0",
            [b"tampered", persisted["revision_id"]],
        )

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
        pytest.raises(ValueError, match="REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH"),
    ):
        read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=RateNormalizer(),
        )

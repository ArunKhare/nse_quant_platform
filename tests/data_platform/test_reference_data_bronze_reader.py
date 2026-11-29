"""Exact-pinned reference Bronze reader integration tests."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data


class ReferenceProvider:
    provider_id = "reference_archive"
    capabilities = (
        ProviderCapability(
            ("reference",),
            ("expiry_calendar",),
            ("reference",),
        ),
    )

    def __init__(self) -> None:
        self.payloads = (
            ProviderPayload(
                "calendar-001",
                b'{"expiry":"2026-01-29","close":"2026-01-29T10:00:00+05:30"}',
                datetime(2025, 12, 20, 9, tzinfo=UTC),
                datetime(2026, 1, 1, 10, tzinfo=UTC) + timedelta(hours=5, minutes=30),
            ),
            ProviderPayload(
                "calendar-002",
                b"opaque-provider-bytes\x00\xff",
                None,
                datetime(2026, 1, 1, 10, 1, tzinfo=UTC),
            ),
        )

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        assert dataset == "expiry_calendar"
        assert subject in {"NIFTY", "BANKNIFTY"}
        return self.payloads


def _bronze(path: Path) -> Any:
    connection = duckdb.connect(str(path))
    AuditLedger(connection).initialize()
    BronzeEventStore(connection).initialize()
    return connection


def _ingest(connection: Any) -> dict[str, Any]:
    registry = MarketDataProviderRegistry()
    registry.register(ReferenceProvider())
    return ingest_reference_data(
        registry,
        connection,
        provider_id="reference_archive",
        dataset="expiry_calendar",
        subject="NIFTY",
        from_dt=datetime(2026, 1, 1, tzinfo=UTC),
        to_dt=datetime(2026, 1, 31, 23, 59, tzinfo=UTC),
        actor_id="test-operator",
        code_revision="a" * 40,
    )


def test_reference_bronze_reader_verifies_and_returns_exact_provider_bytes(tmp_path: Path) -> None:
    path = tmp_path / "bronze.duckdb"
    with _bronze(path) as writer:
        receipt = _ingest(writer)

    with duckdb.connect(str(path), read_only=True) as reader:
        result = read_reference_data_batch(
            reader,
            batch_key=receipt["batch_key"],
            expected_manifest_sha256=receipt["manifest_sha256"],
        )

    assert result["source_verified"] is True
    assert result["decision_eligibility_asserted"] is False
    assert len(result["records"]) == 2
    assert [row["payload"] for row in result["records"]] == [
        b'{"expiry":"2026-01-29","close":"2026-01-29T10:00:00+05:30"}',
        b"opaque-provider-bytes\x00\xff",
    ]
    assert result["records"][0]["source_available_at"] == datetime(2025, 12, 20, 9, tzinfo=UTC)
    assert result["records"][1]["source_available_at"] is None


def test_reference_bronze_reader_rejects_wrong_manifest_pin(tmp_path: Path) -> None:
    path = tmp_path / "bronze.duckdb"
    with _bronze(path) as writer:
        receipt = _ingest(writer)

    with duckdb.connect(str(path), read_only=True) as reader:
        with pytest.raises(ValueError, match="REFERENCE_MANIFEST_PIN_MISMATCH"):
            read_reference_data_batch(
                reader,
                batch_key=receipt["batch_key"],
                expected_manifest_sha256="f" * 64,
            )


def test_reference_bronze_reader_rejects_payload_tampering_without_partial_result(
    tmp_path: Path,
) -> None:
    path = tmp_path / "bronze.duckdb"
    with _bronze(path) as writer:
        receipt = _ingest(writer)
        table = BronzeEventStore(writer).object_name("event_variants")
        writer.execute(
            f"UPDATE {table} SET payload=? WHERE source_record_id=?",
            [b"tampered", "calendar-001"],
        )

    with duckdb.connect(str(path), read_only=True) as reader:
        with pytest.raises(ValueError, match="REFERENCE_EVENT_LINEAGE_MISMATCH"):
            read_reference_data_batch(
                reader,
                batch_key=receipt["batch_key"],
                expected_manifest_sha256=receipt["manifest_sha256"],
            )


def test_reference_bronze_reader_rejects_incomplete_audit(tmp_path: Path) -> None:
    path = tmp_path / "bronze.duckdb"
    with _bronze(path) as writer:
        receipt = _ingest(writer)
        writer.execute(
            "UPDATE medallion_audit.job_events SET state='FAILED' "
            "WHERE job_id=? AND event_index=3",
            [receipt["job_id"]],
        )

    with duckdb.connect(str(path), read_only=True) as reader:
        with pytest.raises(ValueError, match="REFERENCE_INGESTION_AUDIT_NOT_SUCCEEDED"):
            read_reference_data_batch(
                reader,
                batch_key=receipt["batch_key"],
                expected_manifest_sha256=receipt["manifest_sha256"],
            )


def test_older_reference_batch_remains_verifiable_after_later_append(tmp_path: Path) -> None:
    path = tmp_path / "bronze.duckdb"
    with _bronze(path) as writer:
        first = _ingest(writer)
        registry = MarketDataProviderRegistry()
        registry.register(ReferenceProvider())
        ingest_reference_data(
            registry,
            writer,
            provider_id="reference_archive",
            dataset="expiry_calendar",
            subject="BANKNIFTY",
            from_dt=datetime(2026, 1, 1, tzinfo=UTC),
            to_dt=datetime(2026, 1, 31, 23, 59, tzinfo=UTC),
            actor_id="test-operator",
            code_revision="a" * 40,
        )

    with duckdb.connect(str(path), read_only=True) as reader:
        result = read_reference_data_batch(
            reader,
            batch_key=first["batch_key"],
            expected_manifest_sha256=first["manifest_sha256"],
        )

    assert len(result["records"]) == 2
    assert result["batch_key"] == first["batch_key"]

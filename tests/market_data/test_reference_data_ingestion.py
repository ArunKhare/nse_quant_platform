"""Governed reference-data provider ingestion tests."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.market_data import reference_data_ingestion as reference_ingestion
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data

FROM = datetime(2026, 1, 1, tzinfo=UTC)
TO = datetime(2026, 1, 31, 23, 59, tzinfo=UTC)
REVISION = "a" * 40


class ReferenceProvider:
    provider_id = "reference_archive"
    capabilities = (
        ProviderCapability(
            ("reference",),
            ("expiry_calendar", "risk_free_rate", "forward_observation", "corporate_actions"),
            ("reference",),
        ),
    )

    def __init__(self, payloads: tuple[ProviderPayload, ...]) -> None:
        self.payloads = payloads
        self.calls: list[tuple[str, str, datetime, datetime]] = []

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        self.calls.append((dataset, subject, from_dt, to_dt))
        return self.payloads


def _payloads() -> tuple[ProviderPayload, ...]:
    return (
        ProviderPayload(
            source_record_id="calendar-record-001",
            payload=b'{"expiry":"2026-01-29","session":"regular"}',
            source_available_at=datetime(2025, 12, 20, 9, tzinfo=UTC),
            received_at=datetime(2026, 1, 1, 10, tzinfo=UTC),
        ),
        ProviderPayload(
            source_record_id="calendar-record-002",
            payload=b"opaque-provider-bytes\x00\xff",
            source_available_at=None,
            received_at=datetime(2026, 1, 1, 10, 1, tzinfo=UTC),
        ),
    )


def _bronze(path: Path) -> Any:
    connection = duckdb.connect(str(path))
    AuditLedger(connection).initialize()
    BronzeEventStore(connection).initialize()
    return connection


def test_reference_provider_ingests_exact_raw_bytes_and_clocks(tmp_path: Path) -> None:
    provider = ReferenceProvider(_payloads())
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        receipt = ingest_reference_data(
            registry,
            bronze,
            provider_id="reference_archive",
            dataset="expiry_calendar",
            subject="NIFTY",
            from_dt=FROM,
            to_dt=TO,
            actor_id="test-operator",
            code_revision=REVISION,
        )
        assert receipt["record_count"] == 2
        assert receipt["decision_eligibility_asserted"] is False
        assert provider.calls == [("expiry_calendar", "NIFTY", FROM, TO)]
        table = BronzeEventStore(bronze).object_name("event_variants")
        rows = bronze.execute(
            f"SELECT source_record_id, payload, exchange_ts, received_at, payload_format, "
            f"origin_kind FROM {table} ORDER BY source_record_id"
        ).fetchall()
        assert rows == [
            (
                "calendar-record-001",
                _payloads()[0].payload,
                _payloads()[0].source_available_at,
                _payloads()[0].received_at,
                "provider-reference-payload@1",
                "reference_import",
            ),
            (
                "calendar-record-002",
                _payloads()[1].payload,
                None,
                _payloads()[1].received_at,
                "provider-reference-payload@1",
                "reference_import",
            ),
        ]
        assert len(receipt["records"]) == 2
    finally:
        bronze.close()


def test_reference_ingestion_rejects_unadvertised_dataset_before_fetch_or_write(
    tmp_path: Path,
) -> None:
    provider = ReferenceProvider(_payloads())
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match="provider_capability_not_supported"):
            ingest_reference_data(
                registry,
                bronze,
                provider_id="reference_archive",
                dataset="unsupported_dataset",
                subject="NIFTY",
                from_dt=FROM,
                to_dt=TO,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        assert provider.calls == []
        table = BronzeEventStore(bronze).object_name("event_variants")
        assert bronze.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
    finally:
        bronze.close()


@pytest.mark.parametrize(
    ("payloads", "error"),
    [
        ((), "REFERENCE_DATA_PAYLOADS_REQUIRED"),
        (
            (
                ProviderPayload(
                    source_record_id="duplicate",
                    payload=b"first",
                    source_available_at=None,
                    received_at=datetime(2026, 1, 1, tzinfo=UTC),
                ),
                ProviderPayload(
                    source_record_id="duplicate",
                    payload=b"second",
                    source_available_at=None,
                    received_at=datetime(2026, 1, 2, tzinfo=UTC),
                ),
            ),
            "REFERENCE_DUPLICATE_SOURCE_RECORD_ID",
        ),
        (
            (
                ProviderPayload(
                    source_record_id="future-source-clock",
                    payload=b"bad-clock",
                    source_available_at=datetime(2026, 1, 2, tzinfo=UTC),
                    received_at=datetime(2026, 1, 1, tzinfo=UTC),
                ),
            ),
            "REFERENCE_SOURCE_CLOCK_AFTER_RECEIPT",
        ),
    ],
)
def test_reference_ingestion_rejects_invalid_provider_payloads_before_write(
    tmp_path: Path, payloads: tuple[ProviderPayload, ...], error: str
) -> None:
    provider = ReferenceProvider(payloads)
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match=error):
            ingest_reference_data(
                registry,
                bronze,
                provider_id="reference_archive",
                dataset="expiry_calendar",
                subject="NIFTY",
                from_dt=FROM,
                to_dt=TO,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        table = BronzeEventStore(bronze).object_name("event_variants")
        assert bronze.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
        assert bronze.execute("SELECT count(*) FROM medallion_audit.jobs").fetchone() == (0,)
    finally:
        bronze.close()


def test_reference_ingestion_scope_is_first_write_only(tmp_path: Path) -> None:
    provider = ReferenceProvider(_payloads())
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        kwargs: dict[str, Any] = dict(
            provider_id="reference_archive",
            dataset="expiry_calendar",
            subject="NIFTY",
            from_dt=FROM,
            to_dt=TO,
            actor_id="test-operator",
            code_revision=REVISION,
        )
        ingest_reference_data(registry, bronze, **kwargs)
        with pytest.raises(ValueError, match="FIRST_WRITE"):
            ingest_reference_data(registry, bronze, **kwargs)
        assert len(provider.calls) == 1
        table = BronzeEventStore(bronze).object_name("event_variants")
        assert bronze.execute(f"SELECT count(*) FROM {table}").fetchone() == (2,)
    finally:
        bronze.close()


def test_reference_ingestion_rejects_aggregate_payload_overflow_before_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payloads = (
        ProviderPayload(
            source_record_id="record-1",
            payload=b"1234",
            source_available_at=None,
            received_at=datetime(2026, 1, 1, tzinfo=UTC),
        ),
        ProviderPayload(
            source_record_id="record-2",
            payload=b"5678",
            source_available_at=None,
            received_at=datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
        ),
    )
    monkeypatch.setattr(reference_ingestion, "MAX_BATCH_PAYLOAD_BYTES", 7)
    provider = ReferenceProvider(payloads)
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match="REFERENCE_BATCH_PAYLOAD_SIZE_BOUND"):
            ingest_reference_data(
                registry,
                bronze,
                provider_id="reference_archive",
                dataset="expiry_calendar",
                subject="NIFTY",
                from_dt=FROM,
                to_dt=TO,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        table = BronzeEventStore(bronze).object_name("event_variants")
        assert bronze.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
        assert bronze.execute("SELECT count(*) FROM medallion_audit.jobs").fetchone() == (0,)
    finally:
        bronze.close()



def test_reference_ingestion_allows_distinct_explicit_acquisition_scopes(tmp_path: Path) -> None:
    provider = ReferenceProvider(_payloads())
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        common: dict[str, Any] = dict(
            provider_id="reference_archive",
            dataset="forward_observation",
            subject="NIFTY",
            from_dt=FROM,
            to_dt=TO,
            actor_id="test-operator",
            code_revision=REVISION,
        )
        first = ingest_reference_data(
            registry, bronze, **common, acquisition_id="NIFTY:2026-01-01"
        )
        second = ingest_reference_data(
            registry, bronze, **common, acquisition_id="NIFTY:2026-01-02"
        )
        assert first["batch_key"] != second["batch_key"]
        assert first["acquisition_id"] == "NIFTY:2026-01-01"
        assert second["acquisition_id"] == "NIFTY:2026-01-02"
        replay = read_reference_data_batch(
            bronze,
            batch_key=first["batch_key"],
            expected_manifest_sha256=first["manifest_sha256"],
        )
        assert replay["acquisition_id"] == "NIFTY:2026-01-01"
        assert len(provider.calls) == 2
        table = BronzeEventStore(bronze).object_name("event_variants")
        assert bronze.execute(f"SELECT count(*) FROM {table}").fetchone() == (4,)
    finally:
        bronze.close()


def test_reference_ingestion_rejects_malformed_acquisition_identity(tmp_path: Path) -> None:
    provider = ReferenceProvider(_payloads())
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match="REFERENCE_ACQUISITION_ID_INVALID"):
            ingest_reference_data(
                registry,
                bronze,
                provider_id="reference_archive",
                dataset="forward_observation",
                subject="NIFTY",
                from_dt=FROM,
                to_dt=TO,
                actor_id="test-operator",
                code_revision=REVISION,
                acquisition_id="bad acquisition id",
            )
        assert provider.calls == []
    finally:
        bronze.close()



def test_reference_ingestion_uses_explicit_bounded_source_payload_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payloads = (
        ProviderPayload(
            source_record_id="large-reference-record",
            payload=b"12345678",
            source_available_at=None,
            received_at=datetime(2026, 1, 1, tzinfo=UTC),
        ),
    )
    monkeypatch.setattr(reference_ingestion, "configured_bronze_max_payload_bytes", lambda: 4)
    provider = ReferenceProvider(payloads)
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        receipt = ingest_reference_data(
            registry,
            bronze,
            provider_id="reference_archive",
            dataset="expiry_calendar",
            subject="NIFTY",
            from_dt=FROM,
            to_dt=TO,
            actor_id="test-operator",
            code_revision=REVISION,
            max_payload_bytes=8,
        )
        assert receipt["record_count"] == 1
    finally:
        bronze.close()

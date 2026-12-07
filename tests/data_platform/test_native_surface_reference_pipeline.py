from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb

from nse_quant.data_platform import native_surface_reference_pipeline as pipeline
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.market_data.native_surface_reference_providers import (
    KiteMatchedFuturesForwardProvider,
    NSEExpiryCalendarProvider,
)

REVISION = "a" * 40
ACTOR = "medallion_store_owner"


def _stores(tmp_path):
    bronze = duckdb.connect(str(tmp_path / "bronze.duckdb"))
    BronzeEventStore(bronze).initialize()
    AuditLedger(bronze).initialize()
    silver = duckdb.connect(str(tmp_path / "reference_data.duckdb"))
    return bronze, silver


def _assessment():
    return {
        "revision_id": "b" * 64,
        "context_sha256": "c" * 64,
        "decision_eligibility_asserted": False,
    }


def _assert_provider_pipeline(monkeypatch, bronze, silver, *, provider, dataset, subject, operation):
    ingest_calls: list[tuple[Any, dict[str, Any]]] = []
    normalize_calls: list[dict[str, Any]] = []

    def ingest(registry, conn, **kwargs):
        ingest_calls.append((registry, kwargs))
        assert registry.get(provider.provider_id) is provider
        return {
            "batch_key": pipeline._batch_key(
                provider_id=provider.provider_id,
                dataset=kwargs["dataset"],
                subject=kwargs["subject"],
                from_dt=kwargs["from_dt"],
                to_dt=kwargs["to_dt"],
                acquisition_id=kwargs.get("acquisition_id"),
            ),
            "manifest_sha256": "d" * 64,
            "record_count": 1,
        }

    def normalize(*args, **kwargs):
        normalize_calls.append(kwargs)
        return _assessment()

    monkeypatch.setattr(pipeline, "ingest_reference_data", ingest)
    monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)
    start = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)
    end = start + timedelta(days=45)
    result = operation(
        bronze,
        silver,
        provider=provider,
        underlying=subject,
        from_dt=start,
        to_dt=end,
        actor_id=ACTOR,
        code_revision=REVISION,
        acquisition_id=f"{provider.provider_id}:session-2026-11-30",
    )
    assert len(ingest_calls) == 1
    assert len(normalize_calls) == 1
    registry, request = ingest_calls[0]
    assert registry.get(provider.provider_id) is provider
    assert request["dataset"] == dataset
    assert request["subject"] == subject
    assert request["acquisition_id"] == f"{provider.provider_id}:session-2026-11-30"
    normalizer = normalize_calls[0]["normalizer"]
    assert getattr(normalizer, "version", None) in {"nse-expiry-calendar@1", "native-matched-forward@1"}
    assert result["assessment_pin"] == {"revision_id": "b" * 64, "context_sha256": "c" * 64}
    assert result["decision_eligibility_asserted"] is False


def test_nse_calendar_provider_uses_governed_bronze_silver_pipeline(tmp_path, monkeypatch):
    bronze, silver = _stores(tmp_path)
    try:
        first_seen = datetime(2026, 11, 30, 8, 0, tzinfo=UTC)
        provider = NSEExpiryCalendarProvider(
            lambda: (b"raw-contract-master", "NSE_FO_contract_30112026.csv.gz", first_seen),
            clock=lambda: first_seen + timedelta(minutes=1),
        )
        _assert_provider_pipeline(
            monkeypatch,
            bronze,
            silver,
            provider=provider,
            dataset="expiry_calendar",
            subject="NIFTY",
            operation=pipeline.acquire_and_normalize_nse_expiry_calendar,
        )
    finally:
        silver.close()
        bronze.close()


def test_kite_matched_forward_provider_uses_governed_bronze_silver_pipeline(tmp_path, monkeypatch):
    bronze, silver = _stores(tmp_path)
    try:
        class FakeKite:
            def instruments(self, exchange):
                assert exchange == "NFO"
                return []

            def quote(self, keys):
                return {}

        provider = KiteMatchedFuturesForwardProvider(FakeKite())
        _assert_provider_pipeline(
            monkeypatch,
            bronze,
            silver,
            provider=provider,
            dataset="forward_observation",
            subject="NIFTY",
            operation=pipeline.acquire_and_normalize_kite_matched_forwards,
        )
    finally:
        silver.close()
        bronze.close()


def test_native_reference_pipeline_propagates_unified_owner_mode(tmp_path, monkeypatch):
    owner_conn = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    BronzeEventStore(owner_conn).initialize()
    AuditLedger(owner_conn).initialize()
    try:
        provider = NSEExpiryCalendarProvider(
            lambda: (
                b"raw-contract-master",
                "NSE_FO_contract_30112026.csv.gz",
                datetime(2026, 11, 30, 8, 0, tzinfo=UTC),
            ),
            clock=lambda: datetime(2026, 11, 30, 8, 1, tzinfo=UTC),
        )
        normalize_calls = []

        def ingest(_registry, _conn, **kwargs):
            return {
                "batch_key": pipeline._batch_key(
                    provider_id=provider.provider_id,
                    dataset=kwargs["dataset"],
                    subject=kwargs["subject"],
                    from_dt=kwargs["from_dt"],
                    to_dt=kwargs["to_dt"],
                    acquisition_id=kwargs.get("acquisition_id"),
                ),
                "manifest_sha256": "d" * 64,
                "record_count": 1,
            }

        def normalize(*_args, **kwargs):
            normalize_calls.append(kwargs)
            return _assessment()

        monkeypatch.setattr(pipeline, "ingest_reference_data", ingest)
        monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)
        result = pipeline.acquire_and_normalize_nse_expiry_calendar(
            owner_conn,
            owner_conn,
            provider=provider,
            underlying="NIFTY",
            from_dt=datetime(2026, 11, 30, 9, 0, tzinfo=UTC),
            to_dt=datetime(2027, 1, 14, 9, 0, tzinfo=UTC),
            actor_id=ACTOR,
            code_revision=REVISION,
            acquisition_id="NSE:2026-11-30",
            owner_managed=True,
        )
        assert result["decision_eligibility_asserted"] is False
        assert len(normalize_calls) == 1
        assert normalize_calls[0]["owner_managed"] is True
    finally:
        owner_conn.close()


def test_native_reference_batch_key_is_session_scoped_when_requested():
    start = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)
    end = start + timedelta(days=550)
    first = pipeline._batch_key(
        provider_id="kite_matched_futures_forward",
        dataset="forward_observation",
        subject="NIFTY",
        from_dt=start,
        to_dt=end,
        acquisition_id="NIFTY:2026-11-30",
    )
    second = pipeline._batch_key(
        provider_id="kite_matched_futures_forward",
        dataset="forward_observation",
        subject="NIFTY",
        from_dt=start,
        to_dt=end,
        acquisition_id="NIFTY:2026-12-01",
    )
    assert first != second

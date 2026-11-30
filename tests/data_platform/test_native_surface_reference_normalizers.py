"""Replay tests for canonical native surface reference normalizers."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.native_surface_reference_normalizers import (
    CALENDAR_DATASET,
    FORWARD_DATASET,
    RATE_CONVENTION,
    RATE_DATASET,
    ExpiryCalendarNormalizer,
    MatchedForwardNormalizer,
    RiskFreeRateNormalizer,
)
from nse_quant.data_platform.reference_data_silver import (
    ReferenceDataNormalizer,
    normalize_reference_data_batch,
    read_reference_data_silver,
)
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data

AVAILABLE = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)
RECEIVED = datetime(2026, 11, 30, 9, 1, tzinfo=UTC)
EXPIRY = "2026-12-31T10:00:00+05:30"


class OneRecordProvider:
    def __init__(self, dataset: str, payload: bytes, *, source_time: datetime = AVAILABLE) -> None:
        self.provider_id = "test_reference"
        self.capabilities = (ProviderCapability(("reference",), (dataset,), ("reference",)),)
        self.dataset = dataset
        self.payload = payload
        self.source_time = source_time

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        assert dataset == self.dataset
        return (ProviderPayload("source-record-1", self.payload, self.source_time, RECEIVED),)


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _assess(
    tmp_path: Path,
    *,
    dataset: str,
    subject: str,
    payload: bytes,
    normalizer: ReferenceDataNormalizer,
    source_time: datetime = AVAILABLE,
) -> dict[str, Any]:
    bronze_path = tmp_path / f"{dataset}.bronze.duckdb"
    silver_path = tmp_path / f"{dataset}.silver.duckdb"
    with duckdb.connect(str(bronze_path)) as bronze:
        AuditLedger(bronze).initialize()
        BronzeEventStore(bronze).initialize()
        registry = MarketDataProviderRegistry()
        registry.register(OneRecordProvider(dataset, payload, source_time=source_time))
        receipt = ingest_reference_data(
            registry,
            bronze,
            provider_id="test_reference",
            dataset=dataset,
            subject=subject,
            from_dt=AVAILABLE,
            to_dt=RECEIVED,
            actor_id="test-operator",
            code_revision="a" * 40,
        )
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path)) as silver,
    ):
        persisted = normalize_reference_data_batch(
            bronze_reader,
            silver,
            batch_key=receipt["batch_key"],
            manifest_sha256=receipt["manifest_sha256"],
            normalizer=normalizer,
            actor_id="test-operator",
            code_revision="b" * 40,
            initialize=True,
        )
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
    ):
        return read_reference_data_silver(
            bronze_reader,
            silver_reader,
            revision_id=persisted["revision_id"],
            expected_context_sha256=persisted["context_sha256"],
            normalizer=normalizer,
        )


def test_expiry_calendar_normalizer_persists_and_replays_canonical_closes(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "source": "calendar-feed-test",
            "available_at": AVAILABLE.isoformat(),
            "closes": [EXPIRY, "2027-01-28T10:00:00+05:30"],
        }
    )
    result = _assess(
        tmp_path,
        dataset=CALENDAR_DATASET,
        subject="NSE",
        payload=payload,
        normalizer=ExpiryCalendarNormalizer(),
    )
    record = result["records"][0]
    normalized = json.loads(bytes.fromhex(record["normalized_payload_hex"]))
    assert record["status"] == "ACCEPTED"
    assert normalized == {
        "source": "calendar-feed-test",
        "available_at": AVAILABLE.isoformat(),
        "closes": ["2026-12-31T04:30:00+00:00", "2027-01-28T04:30:00+00:00"],
    }
    assert result["source_verified"] is True
    assert result["supersession_resolved"] is True
    assert result["decision_eligibility_asserted"] is False


def test_risk_free_rate_normalizer_emits_surface_compatible_rate_evidence(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "expiry_close": EXPIRY,
            "annual_rate": 0.0625,
            "convention": RATE_CONVENTION,
            "source": "rate-feed-test",
            "available_at": AVAILABLE.isoformat(),
        }
    )
    result = _assess(
        tmp_path,
        dataset=RATE_DATASET,
        subject="NIFTY",
        payload=payload,
        normalizer=RiskFreeRateNormalizer(),
    )
    record = result["records"][0]
    normalized = json.loads(bytes.fromhex(record["normalized_payload_hex"]))
    assert record["status"] == "ACCEPTED"
    assert normalized == {
        "expiry_close": "2026-12-31T04:30:00+00:00",
        "annual_rate": 0.0625,
        "convention": RATE_CONVENTION,
        "source": "rate-feed-test",
        "available_at": AVAILABLE.isoformat(),
    }
    # The downstream resolver projects these rate fields into the per-expiry map.
    assert set(normalized) == {"expiry_close", "annual_rate", "convention", "source", "available_at"}
    assert result["decision_eligibility_asserted"] is False


def test_matched_forward_normalizer_emits_forward_bundle_evidence(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "expiry_close": EXPIRY,
            "underlying": "NIFTY",
            "forward": 26250.0,
            "source": "exchange-forward-test",
            "source_time": AVAILABLE.isoformat(),
            "received_at": RECEIVED.isoformat(),
        }
    )
    result = _assess(
        tmp_path,
        dataset=FORWARD_DATASET,
        subject="NIFTY",
        payload=payload,
        normalizer=MatchedForwardNormalizer(),
    )
    record = result["records"][0]
    normalized = json.loads(bytes.fromhex(record["normalized_payload_hex"]))
    assert record["status"] == "ACCEPTED"
    assert normalized == {
        "expiry_close": "2026-12-31T04:30:00+00:00",
        "kind": "matched_forward_observation",
        "evidence": {
            "underlying": "NIFTY",
            "forward": 26250.0,
            "source": "exchange-forward-test",
            "source_time": AVAILABLE.isoformat(),
            "received_at": RECEIVED.isoformat(),
        },
    }
    assert result["source_verified"] is True
    assert result["decision_eligibility_asserted"] is False


def test_calendar_normalizer_quarantines_duplicate_expiry_local_dates(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "source": "calendar-feed-test",
            "available_at": AVAILABLE.isoformat(),
            "closes": [EXPIRY, "2026-12-31T15:00:00+05:30"],
        }
    )
    result = _assess(
        tmp_path,
        dataset=CALENDAR_DATASET,
        subject="NSE",
        payload=payload,
        normalizer=ExpiryCalendarNormalizer(),
    )
    record = result["records"][0]
    assert record["status"] == "QUARANTINED"
    assert record["reason_code"] == "CALENDAR_CLOSES_NOT_UNIQUE_ORDERED"
    assert record["normalized_payload_hex"] is None
    assert result["decision_eligibility_asserted"] is False


def test_rate_normalizer_quarantines_unsupported_compounding_convention(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "expiry_close": EXPIRY,
            "annual_rate": 0.0625,
            "convention": "simple_annual",
            "source": "rate-feed-test",
            "available_at": AVAILABLE.isoformat(),
        }
    )
    result = _assess(
        tmp_path,
        dataset=RATE_DATASET,
        subject="NIFTY",
        payload=payload,
        normalizer=RiskFreeRateNormalizer(),
    )
    record = result["records"][0]
    assert record["status"] == "QUARANTINED"
    assert record["reason_code"] == "RISK_FREE_RATE_CONVENTION_UNSUPPORTED"
    assert result["decision_eligibility_asserted"] is False


def test_forward_normalizer_quarantines_underlying_subject_mismatch(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "expiry_close": EXPIRY,
            "underlying": "BANKNIFTY",
            "forward": 56250.0,
            "source": "exchange-forward-test",
            "source_time": AVAILABLE.isoformat(),
            "received_at": RECEIVED.isoformat(),
        }
    )
    result = _assess(
        tmp_path,
        dataset=FORWARD_DATASET,
        subject="NIFTY",
        payload=payload,
        normalizer=MatchedForwardNormalizer(),
    )
    record = result["records"][0]
    assert record["status"] == "QUARANTINED"
    assert record["reason_code"] == "FORWARD_UNDERLYING_SUBJECT_MISMATCH"
    assert result["decision_eligibility_asserted"] is False



def test_matched_forward_normalizer_quarantines_stale_observation(tmp_path: Path) -> None:
    payload = _canonical(
        {
            "expiry_close": EXPIRY,
            "underlying": "NIFTY",
            "forward": 26250.0,
            "source": "exchange-forward-test",
            "source_time": (RECEIVED - timedelta(minutes=6)).isoformat(),
            "received_at": RECEIVED.isoformat(),
        }
    )
    result = _assess(
        tmp_path,
        dataset=FORWARD_DATASET,
        subject="NIFTY",
        payload=payload,
        normalizer=MatchedForwardNormalizer(),
        source_time=RECEIVED - timedelta(minutes=6),
    )
    record = result["records"][0]
    assert record["status"] == "QUARANTINED"
    assert record["reason_code"] == "FORWARD_OBSERVATION_STALE"
    assert result["decision_eligibility_asserted"] is False

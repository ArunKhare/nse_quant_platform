"""Native S2 surface recording: Bronze-linked capture, audit and exact replay."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pytest

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import india_vix_recording as common
from nse_quant.data_platform import native_option_chain_snapshot as codec
from nse_quant.data_platform import native_option_chain_snapshot_bronze as bronze_api
from nse_quant.data_platform import native_surface_quack
from nse_quant.data_platform import native_surface_recording as surface
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    read_recording_bytes as read_medallion_recording_bytes,
)
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.data_platform.native_surface_iv30_provider import NativeSurfaceIV30Provider
from nse_quant.data_platform.native_surface_reference_normalizers import (
    CALENDAR_DATASET,
    FORWARD_DATASET,
    RATE_DATASET,
    ExpiryCalendarNormalizer,
    MatchedForwardNormalizer,
    RiskFreeRateNormalizer,
)
from nse_quant.data_platform.native_surface_reference_resolver import (
    SilverAssessmentPin,
    resolve_native_surface_reference_artifacts,
)
from nse_quant.data_platform.reference_data_silver import normalize_reference_data_batch
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
)
from nse_quant.market_data.reference_data_ingestion import ingest_reference_data
from nse_quant.research.medallion_research_readiness import _native_iv30_coverage

REVISION = "a" * 40
IST = ZoneInfo("Asia/Kolkata")
AS_OF = datetime(2026, 11, 24, 9, 15, tzinfo=IST)


def _source_fixture(tmp_path: Path) -> tuple[Path, list[dict[str, str]], dict[str, tuple[bytes, str]], dict[str, Any]]:
    bronze_path = tmp_path / "option_bronze.duckdb"
    pins: list[dict[str, str]] = []
    expiries: list[datetime] = []

    with duckdb.connect(str(bronze_path)) as writer:
        AuditLedger(writer).initialize()
        BronzeEventStore(writer).initialize()
        for days in (25, 40, 80, 100):
            expiry_date = AS_OF.date() + timedelta(days=days)
            expiry_close = datetime.combine(expiry_date, time(15, 30), IST)
            expiries.append(expiry_close)
            quotes: list[dict[str, Any]] = []
            for option_type in ("CE", "PE"):
                for strike in (22000.0, 23500.0, 25000.0, 26500.0, 28000.0):
                    premium = cm.black76_price(
                        25000.0,
                        strike,
                        (expiry_close.astimezone(UTC) - AS_OF.astimezone(UTC)).total_seconds() / cm.YEAR_SECONDS,
                        0.05,
                        0.25,
                        option_type,
                    )
                    token = len(quotes) + 1 + (days * 10)
                    quotes.append(
                        dict(
                            instrument=dict(
                                tradingsymbol=f"NIFTY-{days}-{option_type}-{strike:g}",
                                instrument_token=token,
                                underlying="NIFTY",
                                expiry=expiry_date.isoformat(),
                                strike=strike,
                                option_type=option_type,
                                lot_size=75,
                            ),
                            ltp=float(premium),
                            bid=float(premium),
                            ask=float(premium),
                            volume=1000,
                            oi=500,
                            exchange_ts=AS_OF.isoformat(),
                            trade_ts=AS_OF.isoformat(),
                            received_at=AS_OF.isoformat(),
                        )
                    )
            document = dict(
                ts=AS_OF.isoformat(),
                underlying="NIFTY",
                spot=25000.0,
                expiry=expiry_date.isoformat(),
                is_market_open=True,
                quotes=quotes,
            )
            source_label = f"synthetic-expiry-{days}"
            payload = codec.make_snapshot(source_label, document)
            receipt = bronze_api.preserve_option_chain_snapshot(
                writer,
                source_label=source_label,
                payload=payload,
                expected_snapshot_id=codec.snapshot_id(payload),
                imported_at=AS_OF.astimezone(UTC),
                actor_id="surface-test",
                code_revision=REVISION,
                origin_kind="historical_import",
            )
            pins.append(
                dict(
                    source_label=receipt["source_label"],
                    snapshot_id=receipt["snapshot_id"],
                    capture_event_id=receipt["capture_event_id"],
                    envelope_hash=receipt["envelope_hash"],
                    expected_recording_fingerprint=receipt["recording_fingerprint"],
                )
            )

    closes = [value.isoformat() for value in expiries]
    calendar = dict(source="synthetic-reviewed-calendar", available_at=AS_OF.isoformat(), closes=closes)
    forwards = [
        dict(
            expiry_close=close,
            kind="matched_forward_observation",
            evidence=dict(
                underlying="NIFTY",
                forward=25000.0,
                source="synthetic-forward-source",
                source_time=AS_OF.isoformat(),
                received_at=AS_OF.isoformat(),
            ),
        )
        for close in closes
    ]
    rates = {
        close: dict(
            annual_rate=0.05,
            convention="annual_continuously_compounded",
            source="RBI_91D_TBILL_PRIMARY_AUCTION:synthetic-release",
            available_at=AS_OF.isoformat(),
        )
        for close in closes
    }
    artifacts = {}
    for kind, data in (("calendar", calendar), ("forward", forwards), ("rate", rates)):
        raw = common.canonical(dict(kind=kind, data=data))
        artifacts[kind] = (raw, surface.bundle.sha256(raw))
    policy = dict(
        as_of=AS_OF.isoformat(),
        max_age_seconds=300,
        max_source_gap_seconds=30,
        kernel=cm.VERSION,
        delta=cm.DELTA_CONVENTION,
    )
    return bronze_path, pins, artifacts, policy


@pytest.fixture
def surface_case(tmp_path: Path):
    bronze_path, pins, artifacts, policy = _source_fixture(tmp_path)
    target_path = tmp_path / "surface_silver.duckdb"
    with duckdb.connect(str(target_path)) as writer:
        surface.initialize(writer, actor_id="surface-test", code_revision=REVISION)
    return bronze_path, target_path, pins, artifacts, policy


def _record(bronze_path, target_path, pins, artifacts, policy, observation_id="b" * 64):
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path)) as target,
    ):
        expected = surface.assemble(bronze, snapshots=pins, artifacts=artifacts, policy=policy)
        return surface.persist(
            bronze,
            target,
            observation_id=observation_id,
            expected_sha256=surface.bundle.sha256(expected),
            actor_id="surface-test",
            code_revision=REVISION,
            snapshots=pins,
            artifacts=artifacts,
            policy=policy,
        ), expected


def test_native_surface_recording_and_readonly_replay(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    receipt, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    assert receipt == dict(conflicted=False, exact_retry=False, decision_eligibility_asserted=False)

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path), read_only=True) as reader,
    ):
        result = surface.replay(
            bronze,
            reader,
            observation_id="b" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )
    assert result["iv30"]["iv"] == pytest.approx(0.25)
    assert result["iv90"]["iv"] == pytest.approx(0.25)
    assert result["rr25"] == pytest.approx(0.0)
    assert result["decision_eligibility_asserted"] is False


def test_native_surface_recording_pins_provisional_rbi_session_freeze(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    freeze = {
        "session_freeze_id": "c" * 64,
        "record_sha256": "d" * 64,
        "underlying": "NIFTY",
        "session_id": "2026-11-24",
        "rate_artifact_sha256": artifacts["rate"][1],
        "rate_methodology_id": "rbi-91d-tbill-flat-proxy@1",
        "quality_status": "PROVISIONAL_RBI_91D_FLAT_PROXY",
        "session_frozen_at": AS_OF.isoformat(),
        "rbi_source_record_id": "rbi-91d-auction-record",
        "rbi_source_release_id": "synthetic-release",
        "decision_eligibility_asserted": False,
    }
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path)) as target,
    ):
        expected = surface.assemble(
            bronze,
            snapshots=pins,
            artifacts=artifacts,
            policy=policy,
            session_freeze=freeze,
        )
        receipt = surface.persist(
            bronze,
            target,
            observation_id="e" * 64,
            expected_sha256=surface.bundle.sha256(expected),
            actor_id="surface-test",
            code_revision=REVISION,
            snapshots=pins,
            artifacts=artifacts,
            policy=policy,
            session_freeze=freeze,
        )
        assert receipt["conflicted"] is False

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path), read_only=True) as reader,
    ):
        document, _job_id = surface.read_recording_metadata(
            reader,
            observation_id="e" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )
        assert document["session_freeze"] == freeze
        result = surface.replay(
            bronze,
            reader,
            observation_id="e" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )
        assert result["decision_eligibility_asserted"] is False

    changed_freeze = dict(freeze, rate_artifact_sha256="f" * 64)
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        pytest.raises(ValueError, match="SESSION_FREEZE_PROVENANCE_MISMATCH"),
    ):
        surface.assemble(
            bronze,
            snapshots=pins,
            artifacts=artifacts,
            policy=policy,
            session_freeze=changed_freeze,
        )

    changed_scope = dict(freeze, session_id="2026-11-25")
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        pytest.raises(ValueError, match="SESSION_FREEZE_SURFACE_SCOPE_MISMATCH"),
    ):
        surface.assemble(
            bronze,
            snapshots=pins,
            artifacts=artifacts,
            policy=policy,
            session_freeze=changed_scope,
        )


def test_native_surface_exact_retry_is_idempotent(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    first, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    second, _ = _record(bronze_path, target_path, pins, artifacts, policy)
    assert first["exact_retry"] is False
    assert second == dict(conflicted=False, exact_retry=True, decision_eligibility_asserted=False)

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path), read_only=True) as reader,
    ):
        surface.replay(
            bronze,
            reader,
            observation_id="b" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )


def test_native_surface_changed_evidence_quarantines_observation_id(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    _, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    changed_policy = dict(policy, max_age_seconds=301)
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path)) as target,
    ):
        changed = surface.assemble(bronze, snapshots=pins, artifacts=artifacts, policy=changed_policy)
        receipt = surface.persist(
            bronze,
            target,
            observation_id="b" * 64,
            expected_sha256=surface.bundle.sha256(changed),
            actor_id="surface-test",
            code_revision=REVISION,
            snapshots=pins,
            artifacts=artifacts,
            policy=changed_policy,
        )
    assert receipt["conflicted"] is True
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path), read_only=True) as reader,
        pytest.raises(ValueError, match="MISSING_CONFLICTED_OR_WRONG_PIN"),
    ):
        surface.replay(
            bronze,
            reader,
            observation_id="b" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )


def test_native_surface_rejects_changed_artifact_pin(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    changed = dict(artifacts)
    raw, _pin = changed["calendar"]
    changed["calendar"] = (raw + b" ", surface.bundle.sha256(raw))
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        pytest.raises(ValueError, match="ARTIFACT_PIN_OR_BOUND_MISMATCH"),
    ):
        surface.assemble(bronze, snapshots=pins, artifacts=changed, policy=policy)


def test_native_surface_replay_requires_successful_original_audit(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    _, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    with duckdb.connect(str(target_path)) as writer:
        writer.execute(
            """
            UPDATE medallion_audit.job_events
            SET state='FAILED', reason_code='EXECUTION_ERROR'
            WHERE job_id=(SELECT job_id FROM silver.s2_surface_variants)
              AND event_index=3
            """
        )
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze,
        duckdb.connect(str(target_path), read_only=True) as reader,
        pytest.raises(ValueError, match="SUCCESSFUL_ORIGINAL_AUDIT_REQUIRED"),
    ):
        surface.replay(
            bronze,
            reader,
            observation_id="b" * 64,
            expected_sha256=surface.bundle.sha256(expected),
        )


def test_native_surface_iv30_provider_returns_only_exact_replayed_recording(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    _, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    expected_sha256 = surface.bundle.sha256(expected)
    provider = NativeSurfaceIV30Provider(
        bronze_reader=lambda: duckdb.connect(str(bronze_path), read_only=True),
        silver_reader=lambda: duckdb.connect(str(target_path), read_only=True),
        observation_id="b" * 64,
        expected_sha256=expected_sha256,
    )

    envelope = provider("NIFTY", AS_OF + timedelta(seconds=10))

    assert envelope["replayed"] is True
    assert envelope["observation_id"] == "b" * 64
    assert envelope["surface_sha256"] == expected_sha256
    assert envelope["recording_job_id"]
    assert envelope["result"]["iv30"]["days"] == 30
    assert envelope["result"]["iv30"]["iv"] == pytest.approx(0.25)
    assert envelope["result"]["decision_eligibility_asserted"] is False


def test_native_surface_iv30_provider_rejects_underlying_mismatch(surface_case):
    bronze_path, target_path, pins, artifacts, policy = surface_case
    _, expected = _record(bronze_path, target_path, pins, artifacts, policy)
    provider = NativeSurfaceIV30Provider(
        bronze_reader=lambda: duckdb.connect(str(bronze_path), read_only=True),
        silver_reader=lambda: duckdb.connect(str(target_path), read_only=True),
        observation_id="b" * 64,
        expected_sha256=surface.bundle.sha256(expected),
    )

    with pytest.raises(ValueError, match="SURFACE_REPLAY_UNDERLYING_MISMATCH"):
        provider("BANKNIFTY", AS_OF + timedelta(seconds=10))


def _resolved_reference_artifacts(tmp_path: Path, expiry_closes: list[datetime]) -> dict[str, tuple[bytes, str]]:
    """Build real, replay-verified Silver assessments and resolve their exact pins."""
    bronze_path = tmp_path / "native_reference_bronze.duckdb"
    silver_path = tmp_path / "native_reference_silver.duckdb"
    source_at = AS_OF.astimezone(UTC)
    source_time = source_at.isoformat()
    closes = [value.astimezone(UTC).isoformat() for value in expiry_closes]

    class ReferenceProvider:
        def __init__(self, dataset: str, records: tuple[ProviderPayload, ...]) -> None:
            self.provider_id = f"test_{dataset}"
            self.capabilities = (ProviderCapability(("reference",), (dataset,), ("reference",)),)
            self.dataset = dataset
            self.records = records

        def fetch_reference_data(
            self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
        ) -> tuple[ProviderPayload, ...]:
            assert dataset == self.dataset
            return self.records

    calendar_payload = common.canonical(
        {
            "source": "synthetic-reviewed-calendar",
            "available_at": source_time,
            "closes": [value.isoformat() for value in expiry_closes],
        }
    )
    forward_payloads = tuple(
        ProviderPayload(
            f"forward-{index}",
            common.canonical(
                {
                    "expiry_close": close.isoformat(),
                    "underlying": "NIFTY",
                    "forward": 25000.0,
                    "source": "synthetic-forward-source",
                    "source_time": source_time,
                    "received_at": source_time,
                }
            ),
            source_at,
            source_at,
        )
        for index, close in enumerate(expiry_closes, start=1)
    )
    rate_payloads = tuple(
        ProviderPayload(
            f"rate-{index}",
            common.canonical(
                {
                    "expiry_close": close.isoformat(),
                    "annual_rate": 0.05,
                    "convention": "annual_continuously_compounded",
                    "source": "synthetic-rate-source",
                    "available_at": source_time,
                }
            ),
            source_at,
            source_at,
        )
        for index, close in enumerate(expiry_closes, start=1)
    )
    providers = (
        ReferenceProvider(
            CALENDAR_DATASET,
            (ProviderPayload("calendar-1", calendar_payload, source_at, source_at),),
        ),
        ReferenceProvider(FORWARD_DATASET, forward_payloads),
        ReferenceProvider(RATE_DATASET, rate_payloads),
    )
    registry = MarketDataProviderRegistry()
    for provider in providers:
        registry.register(provider)

    with duckdb.connect(str(bronze_path)) as bronze:
        AuditLedger(bronze).initialize()
        BronzeEventStore(bronze).initialize()
        assessments: dict[str, tuple[dict[str, Any], Any]] = {}
        specs = (
            (CALENDAR_DATASET, "NSE", ExpiryCalendarNormalizer()),
            (FORWARD_DATASET, "NIFTY", MatchedForwardNormalizer()),
            (RATE_DATASET, "NIFTY", RiskFreeRateNormalizer()),
        )
        for dataset, subject, normalizer in specs:
            receipt = ingest_reference_data(
                registry,
                bronze,
                provider_id=f"test_{dataset}",
                dataset=dataset,
                subject=subject,
                from_dt=source_at,
                to_dt=source_at + timedelta(seconds=1),
                actor_id="surface-reference-test",
                code_revision=REVISION,
            )
            assessments[dataset] = (receipt, normalizer)

    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path)) as silver_writer,
    ):
        resolved_pins: dict[str, SilverAssessmentPin] = {}
        for dataset, (receipt, normalizer) in assessments.items():
            result = normalize_reference_data_batch(
                bronze_reader,
                silver_writer,
                batch_key=receipt["batch_key"],
                manifest_sha256=receipt["manifest_sha256"],
                normalizer=normalizer,
                actor_id="surface-reference-test",
                code_revision=REVISION,
                initialize=True,
            )
            resolved_pins[dataset] = SilverAssessmentPin(result["revision_id"], result["context_sha256"])

    forward_ids = {close: f"forward-{index}" for index, close in enumerate(closes, start=1)}
    rate_ids = {close: f"rate-{index}" for index, close in enumerate(closes, start=1)}
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path), read_only=True) as silver_reader,
    ):
        return resolve_native_surface_reference_artifacts(
            bronze_reader,
            silver_reader,
            underlying="NIFTY",
            calendar_subject="NSE",
            as_of=AS_OF,
            calendar_pin=resolved_pins[CALENDAR_DATASET],
            calendar_source_record_id="calendar-1",
            forward_pin=resolved_pins[FORWARD_DATASET],
            forward_source_record_ids=forward_ids,
            rate_pin=resolved_pins[RATE_DATASET],
            rate_source_record_ids=rate_ids,
        )


def _unified_surface_case(tmp_path: Path):
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    medallion_root = tmp_path / "medallion"
    medallion_path = medallion_root / "medallion.duckdb"
    sidecar_path = tmp_path / "sidecar_option_bronze.duckdb"
    sidecar_pins: list[dict[str, str]] = []
    expiry_closes: list[datetime] = []
    source_at = AS_OF.astimezone(UTC)
    source_time = source_at.isoformat()

    with duckdb.connect(str(sidecar_path)) as sidecar:
        AuditLedger(sidecar).initialize()
        BronzeEventStore(sidecar).initialize()
        for days in (25, 40, 80, 100):
            expiry_date = AS_OF.date() + timedelta(days=days)
            expiry_close = datetime.combine(expiry_date, time(15, 30), IST)
            expiry_closes.append(expiry_close)
            session_id = f"native-surface-{days}"
            source_label = f"kite_live_option_chain:{session_id}:{source_time}:{expiry_date.isoformat()}"
            quotes: list[dict[str, Any]] = []
            for option_type in ("CE", "PE"):
                for strike in (22000.0, 23500.0, 25000.0, 26500.0, 28000.0):
                    premium = cm.black76_price(
                        25000.0,
                        strike,
                        (expiry_close.astimezone(UTC) - source_at).total_seconds() / cm.YEAR_SECONDS,
                        0.05,
                        0.25,
                        option_type,
                    )
                    token = len(quotes) + 1 + (days * 10)
                    quotes.append(
                        dict(
                            instrument=dict(
                                tradingsymbol=f"NIFTY-{days}-{option_type}-{strike:g}",
                                instrument_token=token,
                                underlying="NIFTY",
                                expiry=expiry_date.isoformat(),
                                strike=strike,
                                option_type=option_type,
                                lot_size=75,
                            ),
                            ltp=float(premium),
                            bid=float(premium),
                            ask=float(premium),
                            volume=1000,
                            oi=500,
                            exchange_ts=source_time,
                            trade_ts=source_time,
                            received_at=source_time,
                        )
                    )
            payload = codec.make_snapshot(
                source_label,
                dict(
                    ts=source_time,
                    underlying="NIFTY",
                    spot=25000.0,
                    expiry=expiry_date.isoformat(),
                    is_market_open=True,
                    quotes=quotes,
                ),
            )
            sidecar_receipt = bronze_api.preserve_option_chain_snapshot(
                sidecar,
                source_label=source_label,
                payload=payload,
                expected_snapshot_id=codec.snapshot_id(payload),
                imported_at=source_at,
                actor_id="surface-test",
                code_revision=REVISION,
                origin_kind="live_provider",
            )
            sidecar_pins.append(
                dict(
                    source_label=sidecar_receipt["source_label"],
                    snapshot_id=sidecar_receipt["snapshot_id"],
                    capture_event_id=sidecar_receipt["capture_event_id"],
                    envelope_hash=sidecar_receipt["envelope_hash"],
                    expected_recording_fingerprint=sidecar_receipt["recording_fingerprint"],
                )
            )

            session_dir = journal_root / session_id
            journal = RawFrameJournal(session_dir, session_id)
            audit_conn = duckdb.connect(str(session_dir / "audit.duckdb"))
            try:
                ledger = AuditLedger(audit_conn)
                ledger.initialize()
                capture_job = ledger.plan_job(
                    command_name="capture.kite_source_observations@1",
                    actor_id="kite_stream",
                    scope_ref=session_id,
                    code_revision=REVISION,
                    config_hash="c" * 64,
                )
                ledger.transition(capture_job, JobState.RUNNING)
                worker = RawFrameJournalWorker(journal, audit_job_id=capture_job)
                assert worker.submit_observation(
                    payload,
                    payload_format=codec.VERSION,
                    received_at=source_at,
                    instrument_ref=f"NIFTY:{expiry_date.isoformat()}",
                )
                assert worker.close(clean=True)
                ledger.transition(capture_job, JobState.SUCCEEDED)
            finally:
                audit_conn.close()

    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_path,
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
    )
    outcomes = consumer.run_once()
    consumer.native_surface_underlyings = ("NIFTY",)
    ingested = [item for item in outcomes if item.get("status") == "INGESTED"]
    assert len(ingested) == 4

    unified_pins: list[dict[str, str]] = []
    with duckdb.connect(str(medallion_path), read_only=True) as reader:
        for sidecar_pin in sidecar_pins:
            payload_hash = sidecar_pin["snapshot_id"]
            rows = reader.execute(
                "SELECT capture_event_id, envelope_hash, payload FROM bronze.event_variants WHERE payload_hash = ?",
                [payload_hash],
            ).fetchall()
            assert len(rows) == 1
            capture_event_id, envelope_hash, retained_payload = rows[0]
            assert hashlib.sha256(bytes(retained_payload)).hexdigest() == payload_hash
            fingerprint, replayed_payload = read_medallion_recording_bytes(
                reader,
                source_label=sidecar_pin["source_label"],
                snapshot_id=payload_hash,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
            )
            assert replayed_payload == bytes(retained_payload)
            unified_pins.append(
                dict(
                    source_label=sidecar_pin["source_label"],
                    snapshot_id=payload_hash,
                    capture_event_id=capture_event_id,
                    envelope_hash=envelope_hash,
                    expected_recording_fingerprint=fingerprint,
                )
            )

    artifacts = _resolved_reference_artifacts(tmp_path, expiry_closes)
    policy = dict(
        as_of=AS_OF.isoformat(),
        max_age_seconds=300,
        max_source_gap_seconds=30,
        kernel=cm.VERSION,
        delta=cm.DELTA_CONVENTION,
    )
    return medallion_path, sidecar_path, consumer, sidecar_pins, unified_pins, artifacts, policy


def test_unified_medallion_surface_persist_replay_matches_sidecar_result(tmp_path):
    (
        medallion_path,
        sidecar_path,
        consumer,
        sidecar_pins,
        unified_pins,
        artifacts,
        policy,
    ) = _unified_surface_case(tmp_path)
    sidecar_target_path = tmp_path / "sidecar_surface_silver.duckdb"
    observation_id = "e" * 64

    with duckdb.connect(str(sidecar_target_path)) as target:
        surface.initialize(target, actor_id="surface-test", code_revision=REVISION)
    with (
        duckdb.connect(str(sidecar_path), read_only=True) as bronze,
        duckdb.connect(str(sidecar_target_path)) as target,
    ):
        sidecar_raw = surface.assemble(bronze, snapshots=sidecar_pins, artifacts=artifacts, policy=policy)
        sidecar_sha = surface.bundle.sha256(sidecar_raw)
        sidecar_receipt = surface.persist(
            bronze,
            target,
            observation_id=observation_id,
            expected_sha256=sidecar_sha,
            actor_id="surface-test",
            code_revision=REVISION,
            snapshots=sidecar_pins,
            artifacts=artifacts,
            policy=policy,
        )
        assert sidecar_receipt["decision_eligibility_asserted"] is False

    with (
        duckdb.connect(str(sidecar_path), read_only=True) as bronze,
        duckdb.connect(str(sidecar_target_path), read_only=True) as reader,
    ):
        sidecar_result = surface.replay(
            bronze,
            reader,
            observation_id=observation_id,
            expected_sha256=sidecar_sha,
        )

    with consumer._owner_lock():
        owner_conn, _store, _ledger = consumer._open_store()
        try:
            # The sidecar API must remain read-only; owner access is routed
            # through the dedicated unified-Medallion reader below.
            with pytest.raises(ValueError, match="READONLY_SILVER_READER_REQUIRED"):
                bronze_api.read_option_chain_snapshot_bronze(owner_conn, **unified_pins[0])
            unified_raw = surface.assemble(
                owner_conn,
                snapshots=unified_pins,
                artifacts=artifacts,
                policy=policy,
                owner_connection=True,
            )
            unified_doc = json.loads(unified_raw)
            unified_result_before_persist = unified_doc["bundle"]["result"]
            assert {key: value for key, value in unified_result_before_persist.items() if key != "batch_id"} == {
                key: value for key, value in sidecar_result.items() if key != "batch_id"
            }
            assert unified_result_before_persist["batch_id"] != sidecar_result["batch_id"]
            unified_sha = surface.bundle.sha256(unified_raw)
            persist_kwargs = dict(
                observation_id=observation_id,
                expected_sha256=unified_sha,
                actor_id="medallion_store_owner",
                code_revision=REVISION,
                snapshots=unified_pins,
                artifacts=artifacts,
                policy=policy,
            )
            first = surface.persist_medallion(owner_conn, **persist_kwargs)
            second = surface.persist_medallion(owner_conn, **persist_kwargs)
            assert first == dict(
                conflicted=False,
                exact_retry=False,
                decision_eligibility_asserted=False,
            )
            assert second == dict(
                conflicted=False,
                exact_retry=True,
                decision_eligibility_asserted=False,
            )
            owner_document, owner_job = surface.read_recording_metadata_owner(
                owner_conn,
                observation_id=observation_id,
                expected_sha256=unified_sha,
            )
            owner_result = surface.replay_medallion_owner(
                owner_conn,
                observation_id=observation_id,
                expected_sha256=unified_sha,
            )
            assert owner_document["bundle"]["result"] == owner_result
            assert owner_job

            quack_conn = duckdb.connect(":memory:")
            try:
                publisher = native_surface_quack.NativeSurfaceSnapshotPublisher(quack_conn)
                publisher.initialize()
                publisher.publish_medallion(
                    owner_conn,
                    observation_id=observation_id,
                    expected_sha256=unified_sha,
                    available_at=AS_OF + timedelta(seconds=5),
                )
                quack_row = quack_conn.execute(native_surface_quack.NATIVE_SURFACE_IV30_READ_SQL).fetchone()
                assert quack_row is not None
                quack_receipt = json.loads(quack_row[0])
                assert quack_receipt["observation_id"] == observation_id
                assert quack_receipt["surface_sha256"] == unified_sha
                assert quack_receipt["result"] == owner_result
                assert quack_receipt["replayed"] is True
                assert quack_receipt["decision_eligibility_asserted"] is False
            finally:
                quack_conn.close()
        finally:
            owner_conn.close()

    with duckdb.connect(str(medallion_path), read_only=True) as reader:
        unified_result = surface.replay_medallion(
            reader,
            observation_id=observation_id,
            expected_sha256=unified_sha,
        )
    assert {key: value for key, value in unified_result.items() if key != "batch_id"} == {
        key: value for key, value in sidecar_result.items() if key != "batch_id"
    }
    assert unified_result["batch_id"] != sidecar_result["batch_id"]
    assert unified_result["iv30"]["iv"] == pytest.approx(0.25)
    assert unified_result["iv90"]["iv"] == pytest.approx(0.25)
    assert unified_result["decision_eligibility_asserted"] is False

    with duckdb.connect(str(medallion_path), read_only=True) as reader:
        coverage = _native_iv30_coverage(
            reader,
            underlying="NIFTY",
            sessions=[SimpleNamespace(session_date=AS_OF.date())],
            as_of=AS_OF + timedelta(seconds=10),
        )
    assert coverage["observed_surface_count"] == 1
    assert coverage["verified_surface_count"] == 1
    assert coverage["failed_surface_count"] == 0
    assert coverage["all_observed_surfaces_replay_verified"] is True
    assert coverage["rbi_proxy_surface_count"] == 0
    assert coverage["surface_completeness_asserted"] is False

    provider = NativeSurfaceIV30Provider(
        medallion_reader=lambda: duckdb.connect(str(medallion_path), read_only=True),
        observation_id=observation_id,
        expected_sha256=unified_sha,
    )
    envelope = provider("NIFTY", AS_OF + timedelta(seconds=10))
    assert envelope["replayed"] is True
    assert {key: value for key, value in envelope["result"].items() if key != "batch_id"} == {
        key: value for key, value in sidecar_result.items() if key != "batch_id"
    }
    assert envelope["result"]["batch_id"] == unified_result["batch_id"]
    assert envelope["result"]["decision_eligibility_asserted"] is False


def test_native_iv30_sidecar_migration_preserves_exact_surface_replay(surface_case):
    from nse_quant.data_platform.native_iv30_migration import (
        migrate_native_iv30_sidecars,
        reconcile_native_iv30_sidecars,
    )

    source_bronze_path, source_silver_path, pins, artifacts, policy = surface_case
    _record(source_bronze_path, source_silver_path, pins, artifacts, policy)
    source_bronze_sha = hashlib.sha256(source_bronze_path.read_bytes()).hexdigest()
    source_silver_sha = hashlib.sha256(source_silver_path.read_bytes()).hexdigest()
    with (
        duckdb.connect(str(source_bronze_path), read_only=True) as source_bronze,
        duckdb.connect(str(source_silver_path), read_only=True) as source_silver,
    ):
        source_rows = source_silver.execute(
            "SELECT scope, digest FROM silver.s2_surface_variants"
        ).fetchall()
        assert len(source_rows) == 1
        observation_id, surface_sha256 = source_rows[0]
        source_result = surface.replay(
            source_bronze,
            source_silver,
            observation_id=observation_id,
            expected_sha256=surface_sha256,
        )

    target_path = source_bronze_path.parent / "unified_medallion.duckdb"
    with duckdb.connect(str(target_path)) as target:
        BronzeEventStore(target).initialize()
        AuditLedger(target).initialize()
        surface.initialize(
            target,
            actor_id="md02-migration-test",
            code_revision=REVISION,
            medallion_owner=True,
        )
        first = migrate_native_iv30_sidecars(
            source_bronze_path,
            source_silver_path,
            target,
            actor_id="md02-migration-test",
            code_revision=REVISION,
        )
        assert first["bronze"]["source_event_count"] == 4
        assert first["bronze"]["migrated_event_count"] == 4
        assert first["silver"]["source_surface_count"] == 1
        assert first["silver"]["migrated_surface_count"] == 1
        assert first["decision_eligibility_asserted"] is False
        target_result = surface.replay_medallion_owner(
            target,
            observation_id=observation_id,
            expected_sha256=surface_sha256,
        )
        assert target_result == source_result
        second = migrate_native_iv30_sidecars(
            source_bronze_path,
            source_silver_path,
            target,
            actor_id="md02-migration-test",
            code_revision=REVISION,
        )
        assert second["bronze"]["exact_retry_count"] == 4
        assert second["silver"]["exact_retry_count"] == 1

    reconciliation = reconcile_native_iv30_sidecars(
        source_bronze_path,
        source_silver_path,
        target_path,
    )
    assert reconciliation["status"] == "PASS"
    assert reconciliation["source_bronze_event_count"] == 4
    assert reconciliation["source_surface_record_count"] == 1
    assert reconciliation["sidecar_retirement_authorized"] is False
    assert reconciliation["report_sha256"]

    assert hashlib.sha256(source_bronze_path.read_bytes()).hexdigest() == source_bronze_sha
    assert hashlib.sha256(source_silver_path.read_bytes()).hexdigest() == source_silver_sha

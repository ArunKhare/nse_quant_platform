from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.data_platform import legacy_silver_common as silver_base
from nse_quant.data_platform import native_option_chain_snapshot_silver as silver
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.market_data.historical_option_chain_ingestion import (
    ingest_historical_option_chain,
)
from nse_quant.market_data.provider_registry import (
    MarketDataProviderRegistry,
    ProviderCapability,
)

AT = datetime(2026, 1, 5, 9, 15, tzinfo=UTC)
REVISION = "a" * 40


class HistoricalProvider:
    provider_id = "history_vendor"

    def __init__(self, snapshots: list[ChainSnapshot]) -> None:
        self.snapshots = snapshots
        self.capabilities = (
            ProviderCapability(
                ("index_options",),
                ("option_chain_snapshot",),
                ("historical",),
            ),
        )
        self.request: tuple[str, datetime, datetime] | None = None

    def get_historical_chain_snapshots(
        self, underlying: str, from_dt: datetime, to_dt: datetime
    ) -> list[ChainSnapshot]:
        self.request = (underlying, from_dt, to_dt)
        return self.snapshots


def _snapshot(*, underlying: str = "NIFTY", at: datetime = AT) -> ChainSnapshot:
    instrument = Instrument(
        tradingsymbol="NIFTY26JAN25000CE",
        instrument_token=101,
        underlying=underlying,
        expiry=date(2026, 1, 29),
        strike=25000.0,
        option_type=OptionType.CE,
        lot_size=65,
    )
    quote = OptionQuote(
        instrument_token=instrument.instrument_token,
        instrument=instrument,
        ltp=100.0,
        bid=99.5,
        ask=100.5,
        volume=100,
        oi=200,
        exchange_ts=at,
        trade_ts=at,
        received_at=at,
    )
    return ChainSnapshot(
        run_id="stable-source-record-001",
        ts=at,
        underlying=underlying,
        spot=25010.0,
        expiry=instrument.expiry,
        quotes=[quote],
        is_market_open=True,
    )


def _bronze(path: Path) -> Any:
    connection = duckdb.connect(str(path))
    AuditLedger(connection).initialize()
    BronzeEventStore(connection).initialize()
    return connection


def test_historical_option_chain_ingests_to_native_bronze(tmp_path: Path) -> None:
    provider = HistoricalProvider([_snapshot()])
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        result = ingest_historical_option_chain(
            registry,
            bronze,
            provider_id="history_vendor",
            asset_class="index_options",
            underlying="NIFTY",
            from_dt=AT,
            to_dt=AT,
            imported_at=datetime(2026, 1, 6, tzinfo=UTC),
            actor_id="test-operator",
            code_revision=REVISION,
        )
        assert len(result) == 1
        receipt = result[0]
        assert receipt["decision_eligibility_asserted"] is False
        assert receipt["source_label"] == "historical_option_chain:history_vendor:stable-source-record-001"
        row = bronze.execute(
            f"SELECT origin_kind, payload_format FROM {BronzeEventStore(bronze).object_name('event_variants')} \
            WHERE capture_event_id=?",
            [receipt["capture_event_id"]],
        ).fetchone()
        assert row == ("historical_import", "native-option-chain-snapshot@1")
        assert provider.request == ("NIFTY", AT, AT)
    finally:
        bronze.close()


def test_historical_option_chain_rejects_unadvertised_capability_before_write(
    tmp_path: Path,
) -> None:
    provider = HistoricalProvider([_snapshot()])
    provider.capabilities = (ProviderCapability(("index_options",), ("option_chain_snapshot",), ("snapshot",)),)
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match="provider_capability_not_supported"):
            ingest_historical_option_chain(
                registry,
                bronze,
                provider_id="history_vendor",
                asset_class="index_options",
                underlying="NIFTY",
                from_dt=AT,
                to_dt=AT,
                imported_at=AT,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        assert bronze.execute(
            f"SELECT count(*) FROM {BronzeEventStore(bronze).object_name('event_variants')}"
        ).fetchone() == (0,)
    finally:
        bronze.close()


@pytest.mark.parametrize(
    ("snapshots", "error"),
    [
        ([], "SNAPSHOTS_REQUIRED"),
        ([_snapshot(underlying="BANKNIFTY")], "UNDERLYING_MISMATCH"),
        (
            [_snapshot(at=datetime(2026, 1, 4, tzinfo=UTC))],
            "OUTSIDE_REQUEST_RANGE",
        ),
    ],
)
def test_historical_option_chain_rejects_invalid_provider_results(
    tmp_path: Path, snapshots: list[ChainSnapshot], error: str
) -> None:
    provider = HistoricalProvider(snapshots)
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match=error):
            ingest_historical_option_chain(
                registry,
                bronze,
                provider_id="history_vendor",
                asset_class="index_options",
                underlying="NIFTY",
                from_dt=AT,
                to_dt=AT,
                imported_at=AT,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        assert bronze.execute(
            f"SELECT count(*) FROM {BronzeEventStore(bronze).object_name('event_variants')}"
        ).fetchone() == (0,)
    finally:
        bronze.close()


def test_historical_option_chain_rejects_duplicate_source_record_ids(
    tmp_path: Path,
) -> None:
    provider = HistoricalProvider([_snapshot(), _snapshot(at=datetime(2026, 1, 5, 9, 16, tzinfo=UTC))])
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze = _bronze(tmp_path / "bronze.duckdb")
    try:
        with pytest.raises(ValueError, match="STABLE_RUN_ID_REQUIRED"):
            ingest_historical_option_chain(
                registry,
                bronze,
                provider_id="history_vendor",
                asset_class="index_options",
                underlying="NIFTY",
                from_dt=AT,
                to_dt=datetime(2026, 1, 5, 9, 30, tzinfo=UTC),
                imported_at=AT,
                actor_id="test-operator",
                code_revision=REVISION,
            )
        assert bronze.execute(
            f"SELECT count(*) FROM {BronzeEventStore(bronze).object_name('event_variants')}"
        ).fetchone() == (0,)
    finally:
        bronze.close()


def test_historical_provider_artifact_flows_through_existing_native_silver(
    tmp_path: Path,
) -> None:
    provider = HistoricalProvider([_snapshot()])
    registry = MarketDataProviderRegistry()
    registry.register(provider)
    bronze_path = tmp_path / "bronze.duckdb"
    bronze = _bronze(bronze_path)
    try:
        result = ingest_historical_option_chain(
            registry,
            bronze,
            provider_id="history_vendor",
            asset_class="index_options",
            underlying="NIFTY",
            from_dt=AT,
            to_dt=AT,
            imported_at=datetime(2026, 1, 6, tzinfo=UTC),
            actor_id="test-operator",
            code_revision=REVISION,
        )[0]
    finally:
        bronze.close()

    pins = silver_base.SilverPins(
        source_label=result["source_label"],
        snapshot_id=result["snapshot_id"],
        capture_event_id=result["capture_event_id"],
        envelope_hash=result["envelope_hash"],
        recording_fingerprint=result["recording_fingerprint"],
    )
    silver_path = tmp_path / "option_chain_silver.duckdb"
    with (
        duckdb.connect(str(bronze_path), read_only=True) as bronze_reader,
        duckdb.connect(str(silver_path)) as silver_writer,
    ):
        silver.initialize_option_chain_snapshot_silver(silver_writer)
        context = silver.observe_option_chain_snapshot_bronze(bronze_reader, pins=pins)
        silver_receipt = silver.persist_option_chain_snapshot_silver(
            bronze_reader,
            silver_writer,
            pins=pins,
            expected_context_sha256=silver_base.sha(context),
            actor_id="test-operator",
            code_revision=REVISION,
        )

    with duckdb.connect(str(silver_path), read_only=True) as silver_reader:
        records = silver.read_option_chain_snapshot_silver(
            silver_reader,
            revision_id=silver_receipt["revision_id"],
            expected_recording_fingerprint=silver_receipt["recording_fingerprint"],
        )
    assert len(records) == 1
    assert silver_receipt["decision_eligibility_asserted"] is False

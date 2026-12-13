"""Contract and explicit-selection tests for market-data providers."""

from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Event, Thread
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from nse_quant.core.models import ChainSnapshot
from nse_quant.core.settings import KiteAcquisitionSettings, ProviderAcquisitionSettings
from nse_quant.market_data import kite_provider as kite_provider_module
from nse_quant.market_data.acquisition import (
    KiteHistoricalRequestPacer,
    ProviderRequestLimiter,
    get_shared_provider_request_limiter,
)
from nse_quant.market_data.kite_provider import KiteMarketDataProvider
from nse_quant.market_data.provider_registry import (
    DuplicateProviderError,
    HistoricalCandleProvider,
    HistoricalOptionChainProvider,
    LiveOptionChainProvider,
    MarketDataProviderRegistry,
    ProviderCapability,
    ProviderPayload,
    ProviderRegistryError,
    ProviderRequest,
    ReferenceDataProvider,
    UnknownProviderError,
    UnsupportedProviderCapability,
    kite_market_data_capabilities,
    select_provider_for_requests,
)


@dataclass(frozen=True)
class FakeProvider:
    provider_id: str
    capabilities: tuple[ProviderCapability, ...]


def test_registry_selects_explicit_provider_and_capability() -> None:
    provider = FakeProvider("kite", kite_market_data_capabilities(("1m", "5m", "day")))
    registry = MarketDataProviderRegistry()
    registry.register(provider)

    selected = registry.select(
        "kite",
        ProviderRequest("index", "historical_ohlcv", "historical", "5m"),
    )
    assert selected is provider
    assert registry.provider_ids() == ("kite",)


def test_historical_option_chain_backfill_is_not_advertised() -> None:
    registry = MarketDataProviderRegistry()
    registry.register(FakeProvider("kite", kite_market_data_capabilities()))

    with pytest.raises(UnsupportedProviderCapability):
        registry.select("kite", ProviderRequest("index_options", "option_chain_snapshot", "historical"))


def test_kite_option_chain_is_snapshot_only() -> None:
    registry = MarketDataProviderRegistry()
    registry.register(FakeProvider("kite", kite_market_data_capabilities()))

    assert (
        registry.select(
            "kite",
            ProviderRequest("equity_options", "option_chain_snapshot", "snapshot"),
        ).provider_id
        == "kite"
    )
    with pytest.raises(UnsupportedProviderCapability):
        registry.select("kite", ProviderRequest("equity_options", "option_chain_snapshot", "streaming"))


def test_unknown_explicit_provider_never_falls_back() -> None:
    registry = MarketDataProviderRegistry()
    registry.register(FakeProvider("kite", kite_market_data_capabilities()))

    with pytest.raises(UnknownProviderError):
        registry.select("archive", ProviderRequest("equity", "historical_ohlcv", "historical", "day"))


def test_duplicate_provider_is_rejected() -> None:
    registry = MarketDataProviderRegistry()
    provider = FakeProvider("kite", kite_market_data_capabilities())
    registry.register(provider)

    with pytest.raises(DuplicateProviderError):
        registry.register(provider)


@pytest.mark.parametrize("provider_id", ["Kite", "bad-id", "", "1provider"])
def test_provider_id_must_be_canonical(provider_id: str) -> None:
    registry = MarketDataProviderRegistry()

    with pytest.raises(ProviderRegistryError, match="provider_id"):
        registry.register(FakeProvider(provider_id, kite_market_data_capabilities()))


def test_capability_rejects_invalid_asset_and_mode() -> None:
    with pytest.raises(ValueError, match="asset_classes"):
        ProviderCapability(("crypto",), ("spot_quote",), ("snapshot",))
    with pytest.raises(ValueError, match="acquisition_modes"):
        ProviderCapability(("equity",), ("spot_quote",), ("download",))


def test_interval_must_be_declared() -> None:
    registry = MarketDataProviderRegistry()
    capability = ProviderCapability(("equity",), ("historical_ohlcv",), ("historical",), ("1d",))
    registry.register(FakeProvider("archive", (capability,)))

    with pytest.raises(UnsupportedProviderCapability):
        registry.select("archive", ProviderRequest("equity", "historical_ohlcv", "historical", "5m"))


def test_kite_adapter_declares_real_supported_capabilities(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = SimpleNamespace(
        market_data=SimpleNamespace(
            kite=SimpleNamespace(
                candle_intervals={"1m": object(), "5m": object()},
                historical_request_min_interval_seconds=0.34,
            ),
            acquisition=SimpleNamespace(max_in_flight_requests=1),
        ),
        universe=SimpleNamespace(underlying="NIFTY"),
    )
    monkeypatch.setattr(kite_provider_module, "get_settings", lambda: settings)
    adapter = KiteMarketDataProvider(Mock())
    registry = MarketDataProviderRegistry()
    registry.register(adapter)

    assert adapter.provider_id == "kite"
    assert isinstance(adapter, HistoricalCandleProvider)
    assert isinstance(adapter, LiveOptionChainProvider)
    assert not isinstance(adapter, HistoricalOptionChainProvider)
    assert registry.select("kite", ProviderRequest("index", "spot_quote", "snapshot")) is adapter
    assert registry.select("kite", ProviderRequest("equity", "historical_ohlcv", "historical", "5m")) is adapter
    assert registry.select("kite", ProviderRequest("index_options", "option_chain_snapshot", "snapshot")) is adapter
    assert registry.select("kite", ProviderRequest("index", "spot_quote", "streaming")) is adapter
    assert registry.select("kite", ProviderRequest("equity_options", "option_quote", "streaming")) is adapter
    with pytest.raises(UnsupportedProviderCapability):
        registry.select("kite", ProviderRequest("equity_options", "option_chain_snapshot", "historical"))
    with pytest.raises(UnsupportedProviderCapability):
        registry.select("kite", ProviderRequest("reference", "expiry_calendar", "reference"))


class FakeReferenceDataProvider:
    provider_id = "reference_archive"
    capabilities = (
        ProviderCapability(
            ("reference",),
            ("expiry_calendar", "risk_free_rate", "forward_observation", "corporate_actions"),
            ("reference",),
        ),
    )

    def fetch_reference_data(
        self, dataset: str, subject: str, from_dt: datetime, to_dt: datetime
    ) -> tuple[ProviderPayload, ...]:
        return (
            ProviderPayload(
                source_record_id=f"{dataset}:{subject}",
                payload=b'{"source":"fixture"}',
                source_available_at=datetime(2026, 1, 2, tzinfo=UTC),
                received_at=datetime(2026, 1, 2, 12, tzinfo=UTC),
            ),
        )


def test_reference_data_provider_preserves_raw_payload_and_source_clocks() -> None:
    provider = FakeReferenceDataProvider()
    registry = MarketDataProviderRegistry()
    registry.register(provider)

    selected = registry.select(
        "reference_archive",
        ProviderRequest("reference", "expiry_calendar", "reference"),
    )
    assert isinstance(selected, ReferenceDataProvider)
    payload = selected.fetch_reference_data(
        "expiry_calendar",
        "NIFTY",
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 12, 31, tzinfo=UTC),
    )[0]
    assert payload.source_record_id == "expiry_calendar:NIFTY"
    assert payload.payload == b'{"source":"fixture"}'
    assert payload.source_available_at == datetime(2026, 1, 2, tzinfo=UTC)
    assert payload.received_at == datetime(2026, 1, 2, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        (
            {
                "source_record_id": "",
                "payload": b"x",
                "source_available_at": None,
                "received_at": datetime(2026, 1, 1, tzinfo=UTC),
            },
            "source_record_id",
        ),
        (
            {
                "source_record_id": "id",
                "payload": b"",
                "source_available_at": None,
                "received_at": datetime(2026, 1, 1, tzinfo=UTC),
            },
            "non_empty_bytes",
        ),
        (
            {
                "source_record_id": "id",
                "payload": b"x",
                "source_available_at": None,
                "received_at": datetime(2026, 1, 1),
            },
            "receipt_clock",
        ),
        (
            {
                "source_record_id": "id",
                "payload": b"x",
                "source_available_at": datetime(2026, 1, 1),
                "received_at": datetime(2026, 1, 1, tzinfo=UTC),
            },
            "source_clock",
        ),
    ],
)
def test_reference_payload_requires_identity_bytes_and_aware_clocks(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        ProviderPayload(**kwargs)


class FakeHistoricalOptionsProvider:
    provider_id = "archive"
    capabilities = (
        ProviderCapability(
            ("index_options", "equity_options"),
            ("option_chain_snapshot",),
            ("historical",),
        ),
    )

    def get_historical_chain_snapshots(
        self, underlying: str, from_dt: datetime, to_dt: datetime
    ) -> list[ChainSnapshot]:
        return []


def test_historical_option_chain_provider_contract_is_available_for_future_adapters() -> None:
    provider = FakeHistoricalOptionsProvider()
    registry = MarketDataProviderRegistry()
    registry.register(provider)

    selected = registry.select(
        "archive",
        ProviderRequest("index_options", "option_chain_snapshot", "historical"),
    )
    assert isinstance(selected, HistoricalOptionChainProvider)
    assert selected is provider


def test_provider_selection_requires_all_run_capabilities() -> None:
    provider = FakeProvider("kite", kite_market_data_capabilities(("1m", "5m")))
    registry = MarketDataProviderRegistry()
    registry.register(provider)

    selected = select_provider_for_requests(
        registry,
        "kite",
        (
            ProviderRequest("index", "spot_quote", "snapshot"),
            ProviderRequest("index_options", "option_chain_snapshot", "snapshot"),
            ProviderRequest("index", "historical_ohlcv", "historical", "5m"),
        ),
    )
    assert selected is provider


def test_provider_selection_rejects_run_if_any_capability_is_unsupported() -> None:
    provider = FakeProvider("kite", kite_market_data_capabilities(("1m",)))
    registry = MarketDataProviderRegistry()
    registry.register(provider)

    with pytest.raises(UnsupportedProviderCapability, match="historical_ohlcv"):
        select_provider_for_requests(
            registry,
            "kite",
            (
                ProviderRequest("index", "spot_quote", "snapshot"),
                ProviderRequest("index", "historical_ohlcv", "historical", "5m"),
            ),
        )


def test_provider_selection_requires_at_least_one_capability() -> None:
    registry = MarketDataProviderRegistry()

    with pytest.raises(ProviderRegistryError, match="at_least_one_request"):
        select_provider_for_requests(registry, "kite", ())


@pytest.mark.parametrize("limit", [0, 17, True, 1.5, "2"])
def test_provider_request_limiter_rejects_invalid_limits(limit: object) -> None:
    with pytest.raises(ValueError, match="max_in_flight_requests"):
        ProviderRequestLimiter(limit)


def test_provider_request_limiter_admits_request_context() -> None:
    limiter = ProviderRequestLimiter(1)
    with limiter:
        assert limiter.max_in_flight_requests == 1
    with limiter:
        assert limiter.max_in_flight_requests == 1


def test_provider_adapters_reuse_one_process_wide_request_limiter() -> None:
    limiter = get_shared_provider_request_limiter(1)
    assert get_shared_provider_request_limiter(1) is limiter


def test_provider_request_limiter_blocks_excess_in_flight_calls() -> None:
    limiter = ProviderRequestLimiter(1)
    first_entered = Event()
    release_first = Event()
    second_entered = Event()

    def first_request() -> None:
        with limiter:
            first_entered.set()
            release_first.wait(timeout=2)

    def second_request() -> None:
        with limiter:
            second_entered.set()

    first = Thread(target=first_request)
    second = Thread(target=second_request)
    first.start()
    assert first_entered.wait(timeout=1)
    second.start()
    try:
        assert not second_entered.wait(timeout=0.05)
    finally:
        release_first.set()
    first.join(timeout=1)
    second.join(timeout=1)
    assert not first.is_alive()
    assert not second.is_alive()
    assert second_entered.is_set()


def test_process_wide_limiter_rejects_conflicting_configuration() -> None:
    limiter = get_shared_provider_request_limiter(1)
    assert limiter.max_in_flight_requests == 1
    with pytest.raises(ValueError, match="configuration_conflict"):
        get_shared_provider_request_limiter(2)


def test_provider_acquisition_settings_parse_nested_environment_strings() -> None:
    settings = ProviderAcquisitionSettings(max_in_flight_requests="2")
    assert settings.max_in_flight_requests == 2
    kite = KiteAcquisitionSettings(
        authentication_timeout_seconds="15",
        websocket_reconnect_max_tries="0",
    )
    assert kite.authentication_timeout_seconds == 15
    assert kite.websocket_reconnect_max_tries == 0


@pytest.mark.parametrize("value", [True, 0, 17, "1.5", ""])
def test_provider_acquisition_limit_rejects_invalid_values(value: object) -> None:
    with pytest.raises(ValueError):
        ProviderAcquisitionSettings(max_in_flight_requests=value)


def test_kite_historical_request_pacer_enforces_shared_minimum_interval() -> None:
    current = [10.0]
    delays: list[float] = []

    def clock() -> float:
        return current[0]

    def sleeper(seconds: float) -> None:
        delays.append(seconds)
        current[0] += seconds

    pacer = KiteHistoricalRequestPacer(0.34, clock=clock, sleeper=sleeper)

    pacer.wait()
    pacer.wait()
    pacer.wait()

    assert delays == pytest.approx([0.34, 0.34])
    assert current[0] == pytest.approx(10.68)


@pytest.mark.parametrize("interval", [-0.1, 60.1, True, "0.34"])
def test_kite_historical_request_pacer_rejects_invalid_intervals(interval: object) -> None:
    with pytest.raises(ValueError, match="interval"):
        KiteHistoricalRequestPacer(interval)

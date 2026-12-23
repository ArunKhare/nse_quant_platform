"""Vendor-neutral market-data provider contracts and explicit registry."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime
from threading import RLock
from typing import Any, Protocol, runtime_checkable

from nse_quant.core.models import ChainSnapshot

logger = logging.getLogger(__name__)

_PROVIDER_ID = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_VALID_ASSET_CLASSES = frozenset({"index", "equity", "index_options", "equity_options", "reference"})
_VALID_ACQUISITION_MODES = frozenset({"snapshot", "streaming", "historical", "reference"})


class ProviderRegistryError(ValueError):
    """Base error for provider registration and selection."""


class DuplicateProviderError(ProviderRegistryError):
    """A provider identifier is already registered."""


class UnknownProviderError(ProviderRegistryError):
    """The explicitly requested provider is not registered."""


class UnsupportedProviderCapability(ProviderRegistryError):
    """A provider does not declare the requested capability."""


@dataclass(frozen=True, slots=True)
class ProviderCapability:
    """One independently selectable data capability."""

    asset_classes: tuple[str, ...]
    datasets: tuple[str, ...]
    acquisition_modes: tuple[str, ...]
    intervals: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for values, code in (
            (self.asset_classes, "asset_class"),
            (self.datasets, "dataset"),
            (self.acquisition_modes, "acquisition_mode"),
            (self.intervals, "interval"),
        ):
            if not isinstance(values, tuple):
                raise ValueError(f"provider_capability_{code}_must_be_tuple")
            if len(set(values)) != len(values):
                raise ValueError(f"provider_capability_duplicate_{code}")
        if not self.asset_classes or not set(self.asset_classes) <= _VALID_ASSET_CLASSES:
            raise ValueError("provider_capability_asset_classes_invalid")
        if not self.datasets or any(
            not isinstance(item, str) or not item or item.strip() != item for item in self.datasets
        ):
            raise ValueError("provider_capability_datasets_required")
        if not self.acquisition_modes or not set(self.acquisition_modes) <= _VALID_ACQUISITION_MODES:
            raise ValueError("provider_capability_acquisition_modes_invalid")
        if any(not isinstance(item, str) or not item or item.strip() != item for item in self.intervals):
            raise ValueError("provider_capability_interval_invalid")


@dataclass(frozen=True, slots=True)
class ProviderRequest:
    """A precise capability request; source selection is always explicit."""

    asset_class: str
    dataset: str
    acquisition_mode: str
    interval: str | None = None

    def __post_init__(self) -> None:
        if self.asset_class not in _VALID_ASSET_CLASSES:
            raise ValueError("provider_request_asset_class_invalid")
        if not isinstance(self.dataset, str) or not self.dataset or self.dataset.strip() != self.dataset:
            raise ValueError("provider_request_dataset_required")
        if self.acquisition_mode not in _VALID_ACQUISITION_MODES:
            raise ValueError("provider_request_acquisition_mode_invalid")
        if self.interval is not None and (
            not isinstance(self.interval, str) or not self.interval or self.interval.strip() != self.interval
        ):
            raise ValueError("provider_request_interval_invalid")


@runtime_checkable
class MarketDataProviderAdapter(Protocol):
    """Minimal metadata contract; data methods remain domain-specific."""

    @property
    def provider_id(self) -> str: ...

    @property
    def capabilities(self) -> tuple[ProviderCapability, ...]: ...


@dataclass(frozen=True, slots=True)
class ProviderPayload:
    """Immutable provider response envelope retaining source and receipt clocks."""

    source_record_id: str
    payload: bytes
    source_available_at: datetime | None
    received_at: datetime

    def __post_init__(self) -> None:
        if (
            not isinstance(self.source_record_id, str)
            or not self.source_record_id
            or self.source_record_id.strip() != self.source_record_id
        ):
            raise ValueError("provider_payload_source_record_id_required")
        if not isinstance(self.payload, bytes) or not self.payload:
            raise ValueError("provider_payload_non_empty_bytes_required")
        if self.source_available_at is not None and (
            not isinstance(self.source_available_at, datetime)
            or self.source_available_at.tzinfo is None
            or self.source_available_at.utcoffset() is None
        ):
            raise ValueError("provider_payload_source_clock_must_be_timezone_aware")
        if (
            not isinstance(self.received_at, datetime)
            or self.received_at.tzinfo is None
            or self.received_at.utcoffset() is None
        ):
            raise ValueError("provider_payload_receipt_clock_must_be_timezone_aware")


@runtime_checkable
class ReferenceDataProvider(MarketDataProviderAdapter, Protocol):
    """External calendar, rate, corporate-action and other reference-data feed."""

    def fetch_reference_data(
        self,
        dataset: str,
        subject: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> tuple[ProviderPayload, ...]: ...


@runtime_checkable
class HistoricalCandleProvider(MarketDataProviderAdapter, Protocol):
    """Historical OHLCV capability contract consumed by backfill workflows."""

    def resolve_spot_instrument_token(self, symbol: str) -> int: ...

    def get_historical_candles(
        self,
        symbol: str,
        interval: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> list[dict[str, Any]]: ...


@runtime_checkable
class HistoricalOptionChainProvider(MarketDataProviderAdapter, Protocol):
    """Historical options capability contract for future backfill adapters."""

    def get_historical_chain_snapshots(
        self,
        underlying: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> list[ChainSnapshot]: ...


@runtime_checkable
class LiveOptionChainProvider(MarketDataProviderAdapter, Protocol):
    """Live option-chain capability contract used by the Kite stream owner."""

    @property
    def underlying(self) -> str: ...

    def resolve_spot_instrument_token(self, symbol: str) -> int: ...

    def get_chain_snapshots(self) -> list[ChainSnapshot]: ...


class MarketDataProviderRegistry:
    """Process-local registry with deterministic, explicit source selection."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._providers: dict[str, MarketDataProviderAdapter] = {}

    def register(self, provider: MarketDataProviderAdapter) -> None:
        provider_id = provider.provider_id
        capabilities = provider.capabilities
        if not isinstance(provider_id, str) or _PROVIDER_ID.fullmatch(provider_id) is None:
            raise ProviderRegistryError("provider_id_must_be_lowercase_slug")
        if not isinstance(capabilities, tuple) or not capabilities:
            raise ProviderRegistryError("provider_capabilities_required")
        if any(not isinstance(item, ProviderCapability) for item in capabilities):
            raise ProviderRegistryError("provider_capability_contract_invalid")
        with self._lock:
            if provider_id in self._providers:
                raise DuplicateProviderError(f"provider_already_registered:{provider_id}")
            self._providers[provider_id] = provider
        logger.debug(
            "Registered market-data provider provider_id=%s capabilities=%d",
            provider_id,
            len(capabilities),
        )

    def get(self, provider_id: str) -> MarketDataProviderAdapter:
        with self._lock:
            try:
                return self._providers[provider_id]
            except KeyError as exc:
                raise UnknownProviderError(f"unknown_provider:{provider_id}") from exc

    def select(self, provider_id: str, request: ProviderRequest) -> MarketDataProviderAdapter:
        """Return only the named provider, or fail; never choose a fallback."""
        provider = self.get(provider_id)
        if not any(self._supports(capability, request) for capability in provider.capabilities):
            raise UnsupportedProviderCapability(
                f"provider_capability_not_supported:{provider_id}:"
                f"{request.asset_class}:{request.dataset}:{request.acquisition_mode}:{request.interval or '-'}"
            )
        return provider

    def provider_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._providers))

    @staticmethod
    def _supports(capability: ProviderCapability, request: ProviderRequest) -> bool:
        if request.asset_class not in capability.asset_classes or request.dataset not in capability.datasets:
            return False
        if request.acquisition_mode not in capability.acquisition_modes:
            return False
        return request.interval is None or "*" in capability.intervals or request.interval in capability.intervals


def kite_market_data_capabilities(intervals: tuple[str, ...] = ()) -> tuple[ProviderCapability, ...]:
    """Kite snapshot, WebSocket quote-stream and candle capabilities; no historical options backfill."""
    return (
        ProviderCapability(("index", "equity"), ("spot_quote",), ("snapshot", "streaming")),
        ProviderCapability(("index", "equity"), ("historical_ohlcv",), ("historical",), intervals),
        ProviderCapability(("index_options", "equity_options"), ("option_chain_snapshot",), ("snapshot",)),
        ProviderCapability(("index_options", "equity_options"), ("option_quote",), ("streaming",)),
    )


def select_provider_for_requests(
    registry: MarketDataProviderRegistry,
    provider_id: str,
    requests: tuple[ProviderRequest, ...],
) -> MarketDataProviderAdapter:
    """Select one named provider only when it satisfies every run requirement."""
    if not requests:
        raise ProviderRegistryError("provider_selection_requires_at_least_one_request")
    selected = registry.select(provider_id, requests[0])
    for request in requests[1:]:
        candidate = registry.select(provider_id, request)
        if candidate is not selected:
            raise ProviderRegistryError("provider_selection_must_resolve_to_one_adapter")
    return selected

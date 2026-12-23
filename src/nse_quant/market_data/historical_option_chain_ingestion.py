"""Governed historical option-chain ingestion into native Bronze artifacts.

This boundary accepts only an explicitly selected historical provider. It stores
canonical option-chain snapshots as historical_import Bronze artifacts and
never grants publication or decision eligibility.
"""

from __future__ import annotations

import logging
import math
from datetime import datetime
from typing import Any

from nse_quant.core.models import ChainSnapshot
from nse_quant.data_platform.native_option_chain_snapshot import make_snapshot, snapshot_id
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    preserve_option_chain_snapshot,
)
from nse_quant.market_data.provider_registry import (
    HistoricalOptionChainProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)

logger = logging.getLogger(__name__)


def _require_aware_clock(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value


def _require_finite_float(value: object, code: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(code)
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(code)
    return number


def _snapshot_document(snapshot: ChainSnapshot) -> dict[str, Any]:
    snapshot_ts = _require_aware_clock(snapshot.ts, "HISTORICAL_OPTION_SNAPSHOT_CLOCK_REQUIRED")
    spot = _require_finite_float(snapshot.spot, "HISTORICAL_OPTION_SNAPSHOT_SPOT_INVALID")
    quotes: list[dict[str, Any]] = []
    for quote in snapshot.quotes:
        instrument = quote.instrument
        if instrument.underlying != snapshot.underlying or instrument.expiry != snapshot.expiry:
            raise ValueError("HISTORICAL_OPTION_SNAPSHOT_CONTRACT_COHORT_MISMATCH")
        strike = _require_finite_float(instrument.strike, "HISTORICAL_OPTION_QUOTE_STRIKE_INVALID")
        for clock in (quote.exchange_ts, quote.trade_ts):
            if clock is not None:
                _require_aware_clock(clock, "HISTORICAL_OPTION_QUOTE_CLOCK_REQUIRED")
        received_at = _require_aware_clock(quote.received_at, "HISTORICAL_OPTION_QUOTE_CLOCK_REQUIRED")
        quotes.append(
            {
                "instrument": {
                    "tradingsymbol": instrument.tradingsymbol,
                    "instrument_token": instrument.instrument_token,
                    "underlying": instrument.underlying,
                    "expiry": instrument.expiry.isoformat(),
                    "strike": strike,
                    "option_type": str(instrument.option_type),
                    "lot_size": instrument.lot_size,
                },
                "ltp": quote.ltp,
                "bid": quote.bid,
                "ask": quote.ask,
                "volume": quote.volume,
                "oi": quote.oi,
                "exchange_ts": quote.exchange_ts.isoformat() if quote.exchange_ts else None,
                "trade_ts": quote.trade_ts.isoformat() if quote.trade_ts else None,
                "received_at": received_at.isoformat(),
            }
        )
    return {
        "ts": snapshot_ts.isoformat(),
        "underlying": snapshot.underlying,
        "spot": spot,
        "expiry": snapshot.expiry.isoformat(),
        "is_market_open": snapshot.is_market_open,
        "quotes": quotes,
    }


def ingest_historical_option_chain(
    registry: MarketDataProviderRegistry,
    bronze: Any,
    *,
    provider_id: str,
    asset_class: str,
    underlying: str,
    from_dt: datetime,
    to_dt: datetime,
    imported_at: datetime,
    actor_id: str,
    code_revision: str,
) -> tuple[dict[str, Any], ...]:
    """Select one historical provider and preserve each returned snapshot in Bronze.

    Source labels use provider identity and the provider's stable snapshot run_id.
    The native Bronze first-write obligation intentionally rejects re-imports into
    an already-used source-label scope; no existing artifact is overwritten.
    """
    if asset_class not in {"index_options", "equity_options"}:
        raise ValueError("HISTORICAL_OPTION_ASSET_CLASS_REQUIRED")
    from_dt = _require_aware_clock(from_dt, "FROM_CLOCK_REQUIRED")
    to_dt = _require_aware_clock(to_dt, "TO_CLOCK_REQUIRED")
    imported_at = _require_aware_clock(imported_at, "IMPORT_CLOCK_REQUIRED")
    if from_dt > to_dt:
        raise ValueError("HISTORICAL_OPTION_RANGE_INVALID")
    request = ProviderRequest(
        asset_class=asset_class,
        dataset="option_chain_snapshot",
        acquisition_mode="historical",
    )
    provider = select_provider_for_requests(registry, provider_id, (request,))
    if not isinstance(provider, HistoricalOptionChainProvider):
        raise TypeError("HISTORICAL_OPTION_CHAIN_PROVIDER_PROTOCOL_REQUIRED")
    snapshots = provider.get_historical_chain_snapshots(underlying, from_dt, to_dt)
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError("HISTORICAL_OPTION_CHAIN_SNAPSHOTS_REQUIRED")
    prepared: list[tuple[str, bytes]] = []
    seen_run_ids: set[str] = set()
    previous_ts: datetime | None = None
    for snapshot in snapshots:
        if not isinstance(snapshot, ChainSnapshot):
            raise TypeError("HISTORICAL_OPTION_CHAIN_SNAPSHOT_MODEL_REQUIRED")
        snapshot_ts = _require_aware_clock(snapshot.ts, "HISTORICAL_OPTION_SNAPSHOT_CLOCK_REQUIRED")
        if snapshot.underlying != underlying:
            raise ValueError("HISTORICAL_OPTION_CHAIN_UNDERLYING_MISMATCH")
        if snapshot_ts < from_dt or snapshot_ts > to_dt:
            raise ValueError("HISTORICAL_OPTION_CHAIN_OUTSIDE_REQUEST_RANGE")
        if previous_ts is not None and snapshot_ts < previous_ts:
            raise ValueError("HISTORICAL_OPTION_CHAIN_ORDER_INVALID")
        previous_ts = snapshot_ts
        if not snapshot.quotes:
            raise ValueError("HISTORICAL_OPTION_CHAIN_QUOTES_REQUIRED")
        run_id = snapshot.run_id
        if not isinstance(run_id, str) or not run_id or run_id.strip() != run_id or run_id in seen_run_ids:
            raise ValueError("HISTORICAL_OPTION_CHAIN_STABLE_RUN_ID_REQUIRED")
        seen_run_ids.add(run_id)
        source_label = f"historical_option_chain:{provider_id}:{run_id}"
        payload = make_snapshot(source_label, _snapshot_document(snapshot))
        prepared.append((source_label, payload))

    # Validate the complete provider response before the first irreversible Bronze write.
    results = [
        preserve_option_chain_snapshot(
            bronze,
            source_label=source_label,
            payload=payload,
            expected_snapshot_id=snapshot_id(payload),
            imported_at=imported_at,
            actor_id=actor_id,
            code_revision=code_revision,
            origin_kind="historical_import",
        )
        for source_label, payload in prepared
    ]
    logger.debug(
        "Ingested historical option-chain snapshots provider_id=%s asset_class=%s underlying=%s count=%d",
        provider_id,
        asset_class,
        underlying,
        len(results),
    )
    return tuple(results)

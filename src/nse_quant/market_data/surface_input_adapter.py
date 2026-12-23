"""Explicit adapter from one persisted operational batch to S2 observations."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import date, datetime
from typing import TYPE_CHECKING

from nse_quant.analytics.constant_maturity_inputs import (
    ForwardPoint,
    PremiumPoint,
    SurfaceInputError,
    SurfaceInputs,
    build_surface_inputs,
    constant_maturity,
)
from nse_quant.core.constants import IST

if TYPE_CHECKING:
    from nse_quant.core.models import ChainSnapshot

logger = logging.getLogger(__name__)


def _resolve_expiry_close(
    expiry: date,
    expiry_closes: Mapping[date, datetime],
    cache: dict[date, datetime],
) -> datetime:
    cached = cache.get(expiry)
    if cached is not None:
        return cached
    close = expiry_closes.get(expiry)
    if (
        not isinstance(close, datetime)
        or close.tzinfo is None
        or close.utcoffset() is None
        or close.astimezone(IST).date() != expiry
    ):
        raise SurfaceInputError("actual_expiry_close_required")
    cache[expiry] = close
    return close


def surface_from_batch(
    snapshots: Iterable[ChainSnapshot],
    forwards: Iterable[ForwardPoint],
    *,
    expiry_closes: Mapping[date, datetime],
    calendar_reference_id: str,
    as_of: datetime,
    max_age_seconds: float = 300,
    max_source_gap_seconds: float = 30,
) -> SurfaceInputs:
    """Retain the combined-snapshot interface; do not mutate or relabel the batch.

    Caller supplies actual expiry closes from versioned contract/calendar
    evidence and forward records. This adapter does not infer a calendar,
    calculate a synthetic forward, write a store, or authorize an entry.
    """
    batches = list(snapshots)
    if not batches:
        raise SurfaceInputError("one_persisted_run_and_underlying_required")
    acquisition_ids = {getattr(item, "acquisition_id", None) or item.run_id for item in batches}
    if len({item.underlying for item in batches}) != 1 or len(acquisition_ids) != 1:
        raise SurfaceInputError("one_persisted_run_and_underlying_required")
    acquisition_id = next(iter(acquisition_ids))
    if not isinstance(acquisition_id, str) or not acquisition_id.strip():
        raise SurfaceInputError("one_persisted_run_and_underlying_required")
    if not isinstance(calendar_reference_id, str) or not calendar_reference_id.strip():
        raise SurfaceInputError("calendar_reference_required")
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise SurfaceInputError("aware_datetime_required")

    validated_closes: dict[date, datetime] = {}
    closes: set[datetime] = set()
    for snapshot in batches:
        if (
            not isinstance(snapshot.ts, datetime)
            or snapshot.ts.tzinfo is None
            or snapshot.ts.utcoffset() is None
            or snapshot.ts > as_of
        ):
            raise SurfaceInputError("invalid_or_future_batch_timestamp")
        for quote in snapshot.quotes:
            close = _resolve_expiry_close(quote.instrument.expiry, expiry_closes, validated_closes)
            closes.add(close)

    brackets = [constant_maturity(((close, 1.0) for close in closes), as_of=as_of, days=days) for days in (30, 90)]
    required = {close for bracket in brackets for close in (bracket.lower_expiry, bracket.upper_expiry)}

    rows: list[PremiumPoint] = []
    for snapshot in batches:
        for quote in snapshot.quotes:
            instrument = quote.instrument
            if quote.instrument_token != instrument.instrument_token or instrument.underlying != snapshot.underlying:
                raise SurfaceInputError("quote_instrument_identity_mismatch")
            close = _resolve_expiry_close(instrument.expiry, expiry_closes, validated_closes)
            if close not in required:
                continue
            source = quote.exchange_ts or quote.trade_ts
            if source is None or quote.received_at is None:
                raise SurfaceInputError("genuine_quote_source_and_receive_times_required")
            if quote.bid is None or quote.ask is None:
                raise SurfaceInputError("two_sided_premium_required")
            rows.append(
                PremiumPoint(
                    quote.instrument_token,
                    snapshot.underlying,
                    acquisition_id,
                    close,
                    instrument.strike,
                    instrument.option_type.value,
                    quote.bid,
                    quote.ask,
                    source,
                    quote.received_at,
                )
            )

    result = build_surface_inputs(
        rows,
        forwards,
        as_of=as_of,
        max_age_seconds=max_age_seconds,
        max_source_gap_seconds=max_source_gap_seconds,
    )
    logger.debug(
        "Built surface inputs underlying=%s acquisition_id=%s rows=%d expiries=%d",
        batches[0].underlying,
        acquisition_id,
        len(rows),
        len(required),
    )
    return replace(result, calendar_reference_id=calendar_reference_id)

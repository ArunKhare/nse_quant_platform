"""Kite tick normalization."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime
from typing import Any

from ..core.models import Quote
from .kite_timestamps import normalize_kite_timestamp

logger = logging.getLogger(__name__)


def _require_aware_utc(value: datetime, field: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must be timezone-aware")
    return value.astimezone(UTC)


def normalize_tick(tick: dict[str, Any], received_at: datetime | None = None) -> Quote:
    if not isinstance(tick, dict):
        raise ValueError("tick must be a dict")
    token = tick.get("instrument_token")
    if isinstance(token, bool) or not isinstance(token, int) or token <= 0:
        raise ValueError("instrument_token must be a positive integer")

    effective_received_at = datetime.now(UTC) if received_at is None else _require_aware_utc(received_at, "received_at")

    depth = tick.get("depth")
    buy_levels = depth.get("buy") if isinstance(depth, dict) else None
    sell_levels = depth.get("sell") if isinstance(depth, dict) else None
    buy = buy_levels[0] if isinstance(buy_levels, list) and buy_levels and isinstance(buy_levels[0], dict) else {}
    sell = sell_levels[0] if isinstance(sell_levels, list) and sell_levels and isinstance(sell_levels[0], dict) else {}

    volume = tick.get("volume_traded")
    if volume is None:
        volume = tick.get("volume")

    return Quote(
        instrument_token=token,
        ltp=tick.get("last_price"),
        bid=buy.get("price"),
        ask=sell.get("price"),
        volume=volume,
        oi=tick.get("oi"),
        exchange_ts=normalize_kite_timestamp(
            tick.get("exchange_timestamp"),
            field="exchange_timestamp",
        ),
        trade_ts=normalize_kite_timestamp(
            tick.get("last_trade_time"),
            field="last_trade_time",
        ),
        received_at=effective_received_at,
    )


def is_fresh(q: Quote, now: datetime, stale_seconds: float) -> bool:
    if (
        isinstance(stale_seconds, bool)
        or not isinstance(stale_seconds, (int, float))
        or not math.isfinite(stale_seconds)
        or stale_seconds < 0
    ):
        raise ValueError("stale_seconds must be a finite non-negative number")

    now_utc = _require_aware_utc(now, "now")
    ref_raw = q.exchange_ts or q.trade_ts or q.received_at
    ref_utc = _require_aware_utc(ref_raw, "quote timestamp")
    age_seconds = (now_utc - ref_utc).total_seconds()
    if age_seconds < 0:
        logger.debug(
            "Rejecting future quote timestamp token=%s ref=%s now=%s",
            q.instrument_token,
            ref_utc.isoformat(),
            now_utc.isoformat(),
        )
        return False
    return age_seconds <= float(stale_seconds)

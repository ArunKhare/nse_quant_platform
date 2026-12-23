"""Derive underlying-level IV history from normalized option snapshots."""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from datetime import date, datetime
from typing import Any

logger = logging.getLogger(__name__)

AtmIVObservation = tuple[datetime, date, float, float | None]


def _positive_finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) and number > 0 else None


def derive_atm_iv_observations(
    rows: list[tuple[Any, ...]],
    *,
    underlying: str,
) -> list[AtmIVObservation]:
    """Derive one ATM-average IV observation per chain snapshot.

    Expected `rows` shape matches the replay exporter query:
    ts, spot, expiry, strike, option_type, tradingsymbol,
    instrument_token, lot_size, ltp, bid, ask, volume, oi,
    iv, delta, gamma, vega, theta
    """
    by_snapshot: dict[
        tuple[datetime, float, date],
        list[tuple[float, float]],
    ] = defaultdict(list)
    skipped_rows = 0

    for row in rows:
        (
            ts,
            spot,
            expiry,
            strike,
            _option_type,
            _tradingsymbol,
            _instrument_token,
            _lot_size,
            _ltp,
            _bid,
            _ask,
            _volume,
            _oi,
            iv,
            _delta,
            _gamma,
            _vega,
            _theta,
        ) = row

        spot_val = _positive_finite_float(spot)
        strike_val = _positive_finite_float(strike)
        iv_val = _positive_finite_float(iv)
        if spot_val is None or strike_val is None or iv_val is None:
            skipped_rows += 1
            continue

        snapshot_spot: float = spot_val
        by_snapshot[(ts, snapshot_spot, expiry)].append((strike_val, iv_val))

    observations: list[AtmIVObservation] = []

    for (ts, spot_val, expiry), quote_ivs in sorted(
        by_snapshot.items(),
        key=lambda item: item[0][0],
    ):
        if not quote_ivs:
            continue

        atm_strike = min(
            quote_ivs,
            key=lambda item: abs(item[0] - spot_val),
        )[0]
        atm_ivs = [iv_val for strike_val, iv_val in quote_ivs if strike_val == atm_strike]
        if not atm_ivs:
            continue

        observations.append(
            (
                ts,
                expiry,
                sum(atm_ivs) / len(atm_ivs),
                spot_val,
            )
        )

    if skipped_rows:
        logger.debug(
            "Derived ATM IV observations underlying=%s observations=%d skipped_rows=%d",
            underlying,
            len(observations),
            skipped_rows,
        )

    return observations

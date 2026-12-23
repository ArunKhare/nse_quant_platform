"""Compatibility wrappers around canonical Black-Scholes primitives."""

from __future__ import annotations

from datetime import datetime

from nse_quant.core.calculations import (
    black_scholes_price_and_greeks,
)
from nse_quant.core.calculations import (
    implied_volatility as canonical_implied_volatility,
)
from nse_quant.core.calculations import (
    time_to_expiry_years as canonical_time_to_expiry_years,
)


def black_scholes_price(
    *,
    spot: float,
    strike: float,
    time_to_expiry_years: float,
    risk_free_rate: float,
    volatility: float,
    option_type: str,
) -> float:
    """Return canonical Black-Scholes option price."""
    price, *_ = black_scholes_price_and_greeks(
        spot=spot,
        strike=strike,
        time_to_expiry_years=time_to_expiry_years,
        risk_free_rate=risk_free_rate,
        implied_volatility=volatility,
        option_type=option_type,
    )
    return price


def implied_volatility(
    *,
    option_price: float,
    spot: float,
    strike: float,
    time_to_expiry_years: float,
    risk_free_rate: float,
    option_type: str,
) -> float | None:
    """Solve implied volatility via the canonical calculation primitive."""
    return canonical_implied_volatility(
        option_price=option_price,
        spot=spot,
        strike=strike,
        time_to_expiry_years=time_to_expiry_years,
        risk_free_rate=risk_free_rate,
        option_type=option_type,
    )


def time_to_expiry_years(
    *,
    as_of: datetime,
    expiry: datetime,
) -> float:
    """Return annualized time to expiry using the canonical day-count basis."""
    return canonical_time_to_expiry_years(as_of=as_of, expiry=expiry)

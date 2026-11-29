"""Numerical and domain tests for the versioned Black-76 model."""

from __future__ import annotations

import math

import pytest

from nse_quant.data_platform.research_black76_model import (
    SIGMA_HIGH,
    SIGMA_LOW,
    VERSION,
    compute_implied_volatility,
    price_and_greeks,
)


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_black76_price_parity_and_iv_round_trip(option_type: str) -> None:
    forward, strike, years, discount, volatility = 22100.0, 22000.0, 0.12, 0.995, 0.24
    values = price_and_greeks(
        forward, strike, years, discount, volatility, option_type
    )
    solved = compute_implied_volatility(
        forward=forward,
        premium=values.price,
        strike=strike,
        years=years,
        discount_factor=discount,
        option_type=option_type,
    )
    assert solved.status == "computed"
    assert solved.model_version == VERSION
    assert solved.decision_eligibility_asserted is False
    assert solved.implied_volatility == pytest.approx(volatility, abs=1e-9)
    assert solved.price_residual == pytest.approx(0.0, abs=1e-8)
    assert solved.greeks is not None
    assert solved.greeks.vega_per_vol_unit > 0
    assert solved.greeks.forward_gamma > 0


def test_black76_call_put_parity() -> None:
    common = (22000.0, 22100.0, 0.25, 0.99, 0.3)
    call = price_and_greeks(*common, "CE")
    put = price_and_greeks(*common, "PE")
    assert call.price - put.price == pytest.approx(
        0.99 * (22000.0 - 22100.0), abs=1e-10
    )


@pytest.mark.parametrize(
    ("premium", "reason"),
    [
        (0.0, "PREMIUM_OUTSIDE_STRICT_BLACK76_BOUNDS"),
        (1e9, "PREMIUM_OUTSIDE_STRICT_BLACK76_BOUNDS"),
    ],
)
def test_black76_rejects_premiums_outside_no_arbitrage_bounds(
    premium: float, reason: str
) -> None:
    result = compute_implied_volatility(
        forward=22000.0,
        premium=premium,
        strike=22000.0,
        years=0.2,
        discount_factor=0.99,
        option_type="CE",
    )
    assert result.status == "review_required"
    assert result.reason_code == reason
    assert result.implied_volatility is None


def test_black76_rejects_nonfinite_and_unbounded_inputs() -> None:
    with pytest.raises(ValueError, match="FINITE_BOUNDED_BLACK76_INPUTS_REQUIRED"):
        price_and_greeks(math.inf, 22000.0, 0.2, 0.99, 0.2, "CE")
    with pytest.raises(ValueError, match="FINITE_BOUNDED_BLACK76_INPUTS_REQUIRED"):
        price_and_greeks(22000.0, 22000.0, 0.0, 0.99, 0.2, "CE")


def test_black76_rejects_invalid_option_type() -> None:
    with pytest.raises(ValueError, match="FINITE_BOUNDED_BLACK76_INPUTS_REQUIRED"):
        price_and_greeks(22000.0, 22000.0, 0.2, 0.99, 0.2, "CALL")


def test_black76_solver_profile_is_bounded() -> None:
    assert 0 < SIGMA_LOW < SIGMA_HIGH

"""Versioned European Black-76 pricing and implied-volatility research model.

Inputs are explicit forward and discount-factor observations. This module does
not infer a forward from spot, infer a discount factor from a configured rate,
or assert market-data provenance or decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
import math
import platform
from dataclasses import asdict, dataclass, replace

import scipy
from scipy.optimize import brentq
from scipy.special import ndtr

VERSION = "research-european-black76-iv@1"
SIGMA_LOW = 1e-6
SIGMA_HIGH = 5.0
PRICE_ATOL = 1e-8
PRICE_RTOL = 1e-10
SOLVER_XTOL = 1e-12
SOLVER_RTOL = 1e-12
MAX_ITERATIONS = 256
MIN_IDENTIFIABLE_VEGA = 1e-8


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(value: object) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


@dataclass(frozen=True)
class Black76Values:
    price: float
    forward_delta: float
    forward_gamma: float
    vega_per_vol_unit: float


def _inputs(
    forward: float,
    strike: float,
    years: float,
    discount_factor: float,
    volatility: float,
    option_type: str,
) -> None:
    values = (forward, strike, years, discount_factor, volatility)
    if (
        any(type(value) not in (int, float) or not math.isfinite(value) for value in values)
        or not 1e-8 <= forward <= 1e12
        or not 1e-8 <= strike <= 1e12
        or not 1e-8 <= years <= 10.0
        or not 1e-8 <= discount_factor <= 10.0
        or not SIGMA_LOW <= volatility <= SIGMA_HIGH
        or option_type not in ("CE", "PE")
    ):
        raise ValueError("FINITE_BOUNDED_BLACK76_INPUTS_REQUIRED")


def price_and_greeks(
    forward: float,
    strike: float,
    years: float,
    discount_factor: float,
    volatility: float,
    option_type: str,
) -> Black76Values:
    """Price a European option; delta and gamma are with respect to forward.

    Vega is per 1.00 absolute annual-volatility unit. No spot delta, theta,
    rho, dividend yield, or interest rate is inferred by this model.
    """
    _inputs(forward, strike, years, discount_factor, volatility, option_type)
    root_t = math.sqrt(years)
    sigma_root_t = volatility * root_t
    d1 = (math.log(forward / strike) + 0.5 * volatility**2 * years) / sigma_root_t
    d2 = d1 - sigma_root_t
    pdf = math.exp(-0.5 * d1**2) / math.sqrt(2.0 * math.pi)

    # Evaluate the out-of-the-money side first, then use discounted parity.
    discounted_forward = discount_factor * forward
    discounted_strike = discount_factor * strike
    if discounted_forward >= discounted_strike:
        put = discounted_strike * float(ndtr(-d2)) - discounted_forward * float(ndtr(-d1))
        call = put + discounted_forward - discounted_strike
    else:
        call = discounted_forward * float(ndtr(d1)) - discounted_strike * float(ndtr(d2))
        put = call + discounted_strike - discounted_forward

    if option_type == "CE":
        price = call
        delta = discount_factor * float(ndtr(d1))
    else:
        price = put
        delta = -discount_factor * float(ndtr(-d1))

    result = Black76Values(
        price=price,
        forward_delta=delta,
        forward_gamma=discount_factor * pdf / (forward * sigma_root_t),
        vega_per_vol_unit=discounted_forward * pdf * root_t,
    )
    if (
        any(not math.isfinite(value) for value in asdict(result).values())
        or result.price < 0
        or result.forward_gamma < 0
        or result.vega_per_vol_unit < 0
    ):
        raise ValueError("BLACK76_RESULT_NOT_FINITE_OR_NONNEGATIVE")
    return result


@dataclass(frozen=True)
class Black76IvResult:
    calculation_id: str
    model_version: str
    status: str
    reason_code: str
    input_fingerprint: str
    scipy_version: str
    python_version: str
    implied_volatility: float | None = None
    greeks: Black76Values | None = None
    price_residual: float | None = None
    solver_iterations: int | None = None
    decision_eligibility_asserted: bool = False


def compute_implied_volatility(
    *,
    forward: float,
    premium: float,
    strike: float,
    years: float,
    discount_factor: float,
    option_type: str,
) -> Black76IvResult:
    """Invert an observed premium with a bounded, convergence-checked Brent solver."""
    _inputs(forward, strike, years, discount_factor, SIGMA_LOW, option_type)
    if type(premium) not in (int, float) or not math.isfinite(premium) or premium <= 0:
        raise ValueError("FINITE_POSITIVE_BLACK76_PREMIUM_REQUIRED")

    fingerprint = _digest(
        [
            VERSION,
            float(forward).hex(),
            float(premium).hex(),
            float(strike).hex(),
            float(years).hex(),
            float(discount_factor).hex(),
            option_type,
            SIGMA_LOW,
            SIGMA_HIGH,
            PRICE_ATOL,
            PRICE_RTOL,
            SOLVER_XTOL,
            SOLVER_RTOL,
            MAX_ITERATIONS,
            scipy.__version__,
            platform.python_version(),
        ]
    )

    def finish(
        reason: str,
        values: Black76Values | None = None,
        residual: float | None = None,
        iterations: int | None = None,
    ) -> Black76IvResult:
        result = Black76IvResult(
            calculation_id="",
            model_version=VERSION,
            status="computed" if values is not None else "review_required",
            reason_code=reason,
            input_fingerprint=fingerprint,
            scipy_version=scipy.__version__,
            python_version=platform.python_version(),
            implied_volatility=(None if values is None else sigma_result[0]),
            greeks=values,
            price_residual=residual,
            solver_iterations=iterations,
        )
        return replace(result, calculation_id=_digest(asdict(result)))

    discounted_forward = discount_factor * forward
    discounted_strike = discount_factor * strike
    lower, upper = (
        (max(discounted_forward - discounted_strike, 0.0), discounted_forward)
        if option_type == "CE"
        else (max(discounted_strike - discounted_forward, 0.0), discounted_strike)
    )
    if not lower < premium < upper:
        return finish("PREMIUM_OUTSIDE_STRICT_BLACK76_BOUNDS")

    tolerance = PRICE_ATOL + PRICE_RTOL * max(float(premium), 1.0)

    def evaluate(sigma: float) -> Black76Values:
        return price_and_greeks(forward, strike, years, discount_factor, sigma, option_type)

    low_price = evaluate(SIGMA_LOW).price
    high_price = evaluate(SIGMA_HIGH).price
    if high_price - low_price <= tolerance:
        return finish("IV_NOT_NUMERICALLY_IDENTIFIABLE_IN_PROFILE")
    if not low_price <= premium <= high_price:
        return finish("IV_OUTSIDE_SUPPORTED_VOLATILITY_BRACKET")

    try:
        sigma, details = brentq(
            lambda value: evaluate(value).price - premium,
            SIGMA_LOW,
            SIGMA_HIGH,
            xtol=SOLVER_XTOL,
            rtol=SOLVER_RTOL,
            maxiter=MAX_ITERATIONS,
            full_output=True,
            disp=False,
        )
    except (ValueError, RuntimeError, OverflowError):
        return finish("BLACK76_IV_SOLVER_DID_NOT_ESTABLISH_ROOT")
    if not details.converged:
        return finish("BLACK76_IV_SOLVER_DID_NOT_CONVERGE")

    sigma_result = (float(sigma),)
    values = evaluate(float(sigma))
    residual = values.price - float(premium)
    if abs(residual) > tolerance or values.vega_per_vol_unit <= MIN_IDENTIFIABLE_VEGA:
        return finish("BLACK76_IV_RESIDUAL_OR_IDENTIFIABILITY_NOT_SUPPORTED")
    return finish("BLACK76_IV_SOLVED", values, residual, int(details.iterations))

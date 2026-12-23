"""Deterministic payoff geometry for a four-leg defined-risk iron condor."""

from __future__ import annotations

import math
from dataclasses import dataclass

from nse_quant.core.models import Leg, OptionType, OrderSide, TradeProposal


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


@dataclass(frozen=True)
class IronCondorPayoff:
    quantity: int
    net_credit: float
    credit_per_unit: float
    put_width_points: float
    call_width_points: float
    max_profit: float
    max_loss: float
    lower_breakeven: float
    upper_breakeven: float
    defined_risk_margin_proxy: float


def calculate_iron_condor_payoff(proposal: TradeProposal) -> IronCondorPayoff:
    """Validate four-leg geometry and calculate exact expiry payoff bounds.

    The margin proxy is the worst-case defined-risk loss, not an NSE SPAN or
    broker margin quote. Missing, inconsistent, or malformed legs are rejected.
    """
    if len(proposal.legs) != 4:
        raise ValueError("iron_condor_requires_exactly_four_legs")
    roles: dict[tuple[OptionType, OrderSide], list[Leg]] = {
        (OptionType.PE, OrderSide.BUY): [],
        (OptionType.PE, OrderSide.SELL): [],
        (OptionType.CE, OrderSide.SELL): [],
        (OptionType.CE, OrderSide.BUY): [],
    }
    for leg in proposal.legs:
        key = (leg.instrument.option_type, leg.side)
        if key not in roles:
            raise ValueError("iron_condor_requires_one_leg_per_option_side_role")
        roles[key].append(leg)
    if any(len(legs) != 1 for legs in roles.values()):
        raise ValueError("iron_condor_requires_one_leg_per_option_side_role")

    long_put = roles[(OptionType.PE, OrderSide.BUY)][0]
    short_put = roles[(OptionType.PE, OrderSide.SELL)][0]
    short_call = roles[(OptionType.CE, OrderSide.SELL)][0]
    long_call = roles[(OptionType.CE, OrderSide.BUY)][0]
    ordered = (long_put, short_put, short_call, long_call)

    if not all(leg.instrument.underlying == proposal.underlying for leg in ordered):
        raise ValueError("iron_condor_underlying_mismatch")
    if not all(leg.instrument.expiry == proposal.expiry for leg in ordered):
        raise ValueError("iron_condor_expiry_mismatch")
    if (
        len({leg.instrument.lot_size for leg in ordered}) != 1
        or type(ordered[0].instrument.lot_size) is not int
        or ordered[0].instrument.lot_size <= 0
    ):
        raise ValueError("iron_condor_lot_size_mismatch")
    if len({leg.lots for leg in ordered}) != 1 or type(ordered[0].lots) is not int or ordered[0].lots <= 0:
        raise ValueError("iron_condor_leg_quantity_mismatch")
    if len({leg.instrument.instrument_token for leg in ordered}) != 4:
        raise ValueError("iron_condor_duplicate_contract")

    strikes: list[float] = []
    for leg in ordered:
        strike = _finite_float(leg.instrument.strike)
        if strike is None:
            raise ValueError("iron_condor_invalid_strike")
        strikes.append(strike)
    if not (strikes[0] < strikes[1] < strikes[2] < strikes[3]):
        raise ValueError("iron_condor_strike_order_invalid")

    signed_credit = 0.0
    for leg in ordered:
        premium = _finite_float(leg.entry_price)
        if premium is None or premium <= 0:
            raise ValueError("iron_condor_leg_premium_missing_or_invalid")
        signed_credit += premium * leg.quantity * (1 if leg.side == OrderSide.SELL else -1)

    entry_limit_price = _finite_float(proposal.entry_limit_price)
    if entry_limit_price is None or entry_limit_price <= 0:
        raise ValueError("iron_condor_net_credit_invalid")
    if not math.isclose(signed_credit, entry_limit_price, rel_tol=1e-8, abs_tol=1e-6):
        raise ValueError("iron_condor_net_credit_does_not_match_leg_premiums")

    quantity = ordered[0].quantity
    credit_per_unit = signed_credit / quantity
    put_width = strikes[1] - strikes[0]
    call_width = strikes[3] - strikes[2]
    max_loss = max(put_width, call_width) * quantity - signed_credit
    if max_loss <= 0:
        raise ValueError("iron_condor_payoff_bounds_invalid")

    return IronCondorPayoff(
        quantity=quantity,
        net_credit=signed_credit,
        credit_per_unit=credit_per_unit,
        put_width_points=put_width,
        call_width_points=call_width,
        max_profit=signed_credit,
        max_loss=max_loss,
        lower_breakeven=strikes[1] - credit_per_unit,
        upper_breakeven=strikes[2] + credit_per_unit,
        defined_risk_margin_proxy=max_loss,
    )

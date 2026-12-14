from datetime import date

import pytest

from nse_quant.core.models import Instrument, Leg, OptionType, OrderSide, TradeProposal
from nse_quant.strategy.iron_condor_payoff import calculate_iron_condor_payoff


def _proposal() -> TradeProposal:
    expiry = date(2027, 1, 28)
    definitions = [
        (1, 24000.0, OptionType.PE, OrderSide.BUY, 20.0),
        (2, 24100.0, OptionType.PE, OrderSide.SELL, 50.0),
        (3, 24300.0, OptionType.CE, OrderSide.SELL, 45.0),
        (4, 24400.0, OptionType.CE, OrderSide.BUY, 15.0),
    ]
    legs = []
    for token, strike, option_type, side, premium in definitions:
        instrument = Instrument(
            tradingsymbol=f"NIFTY{strike}{option_type.value}",
            instrument_token=token,
            underlying="NIFTY",
            expiry=expiry,
            strike=strike,
            option_type=option_type,
            lot_size=65,
        )
        legs.append(Leg(instrument=instrument, side=side, lots=1, entry_price=premium))
    credit = (50.0 + 45.0 - 20.0 - 15.0) * 65
    return TradeProposal(
        strategy="iron_condor_monitor",
        underlying="NIFTY",
        expiry=expiry,
        thesis="payoff test",
        legs=legs,
        entry_limit_price=credit,
    )


def test_iron_condor_payoff_calculates_max_profit_loss_and_breakevens():
    payoff = calculate_iron_condor_payoff(_proposal())

    assert payoff.quantity == 65
    assert payoff.net_credit == 3900.0
    assert payoff.credit_per_unit == 60.0
    assert payoff.put_width_points == 100.0
    assert payoff.call_width_points == 100.0
    assert payoff.max_profit == 3900.0
    assert payoff.max_loss == 2600.0
    assert payoff.lower_breakeven == 24040.0
    assert payoff.upper_breakeven == 24360.0
    assert payoff.defined_risk_margin_proxy == payoff.max_loss


def test_iron_condor_payoff_rejects_missing_legs():
    proposal = _proposal()
    proposal.legs = proposal.legs[:3]

    with pytest.raises(ValueError, match="exactly_four_legs"):
        calculate_iron_condor_payoff(proposal)


def test_iron_condor_payoff_rejects_premium_credit_mismatch():
    proposal = _proposal()
    proposal.entry_limit_price += 1

    with pytest.raises(ValueError, match="does_not_match_leg_premiums"):
        calculate_iron_condor_payoff(proposal)


def test_iron_condor_payoff_rejects_cross_expiry_legs():
    proposal = _proposal()
    proposal.legs[0].instrument = proposal.legs[0].instrument.model_copy(
        update={"expiry": date(2027, 2, 4)}
    )

    with pytest.raises(ValueError, match="expiry_mismatch"):
        calculate_iron_condor_payoff(proposal)

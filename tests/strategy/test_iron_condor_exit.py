from datetime import UTC, date, datetime, timedelta

import pytest

from nse_quant.core.models import (
    ExitReason,
    Instrument,
    Leg,
    LegPosition,
    MarketFeatures,
    OptionType,
    OrderSide,
    StrategyPosition,
    StrategyPositionStatus,
    TradeProposal,
)
from nse_quant.core.settings import ExitSettings
from nse_quant.strategy.exit_engine import ExitEngine


def _expiry(days: int = 30):
    return datetime.now(UTC).date() + timedelta(days=days)


def _instrument(
    token: int,
    strike: float,
    option_type: OptionType,
    expiry: date,
) -> Instrument:
    return Instrument(
        tradingsymbol=f"NIFTY{strike}{option_type.value}",
        instrument_token=token,
        underlying="NIFTY",
        expiry=expiry,
        strike=strike,
        option_type=option_type,
        lot_size=75,
    )


def _proposal(expiry_days: int = 30) -> TradeProposal:
    expiry = _expiry(expiry_days)
    long_put = _instrument(1, 24000, OptionType.PE, expiry)
    short_put = _instrument(2, 24100, OptionType.PE, expiry)
    short_call = _instrument(3, 24200, OptionType.CE, expiry)
    long_call = _instrument(4, 24300, OptionType.CE, expiry)

    legs = [
        Leg(
            instrument=long_put,
            side=OrderSide.BUY,
            lots=1,
            entry_price=80.0,
        ),
        Leg(
            instrument=short_put,
            side=OrderSide.SELL,
            lots=1,
            entry_price=120.0,
        ),
        Leg(
            instrument=short_call,
            side=OrderSide.SELL,
            lots=1,
            entry_price=110.0,
        ),
        Leg(
            instrument=long_call,
            side=OrderSide.BUY,
            lots=1,
            entry_price=70.0,
        ),
    ]

    net_credit = (120.0 + 110.0 - 80.0 - 70.0) * 75

    return TradeProposal(
        strategy="iron_condor_monitor",
        underlying="NIFTY",
        expiry=expiry,
        thesis="Test iron condor",
        legs=legs,
        entry_limit_price=net_credit,
        target_price=net_credit * 0.5,
        stop_loss_price=net_credit * 2.0,
    )


def _strategy_position(proposal: TradeProposal) -> StrategyPosition:
    return StrategyPosition(
        proposal_id=proposal.proposal_id,
        strategy=proposal.strategy,
        underlying=proposal.underlying,
        expiry=proposal.expiry,
        opened_at=datetime.now(UTC),
        entry_price=proposal.entry_limit_price,
        current_price=proposal.entry_limit_price,
        status=StrategyPositionStatus.OPEN,
    )


def _features(expiry: date) -> MarketFeatures:
    return MarketFeatures(
        ts=datetime.now(UTC),
        underlying="NIFTY",
        spot=22550.0,
        expiry=expiry,
    )


def test_target_profit_does_not_trigger_at_entry():
    proposal = _proposal()
    position = _strategy_position(proposal)

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=[],
        features=_features(proposal.expiry),
    )

    assert position.current_price == proposal.entry_limit_price
    assert position.current_price > proposal.target_price
    assert evaluation.selected_reason is None
    assert "TARGET_PROFIT" not in evaluation.triggered_reasons



def test_time_stop_uses_days_to_expiry_not_elapsed_holding_days():
    proposal = _proposal(expiry_days=21)
    position = _strategy_position(proposal)
    features = _features(proposal.expiry)
    position.opened_at = features.ts - timedelta(days=2)

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=[],
        features=features,
    )

    assert evaluation.details["days_to_expiry"] == 21
    assert evaluation.details["holding_days"] == 2
    assert evaluation.details["time_stop_basis"] == "days_to_expiry"
    assert ExitReason.TIME_STOP in evaluation.triggered_reasons


def test_holding_period_alone_does_not_trigger_time_stop_before_21_dte():
    proposal = _proposal(expiry_days=22)
    position = _strategy_position(proposal)
    features = _features(proposal.expiry)
    position.opened_at = features.ts - timedelta(days=30)

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=[],
        features=features,
    )

    assert evaluation.details["days_to_expiry"] == 22
    assert evaluation.details["holding_days"] == 30
    assert ExitReason.TIME_STOP not in evaluation.triggered_reasons


def test_target_profit_triggers_at_remaining_credit_target():
    proposal = _proposal()
    position = _strategy_position(proposal)

    position.current_price = proposal.target_price

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=[],
        features=_features(proposal.expiry),
    )

    assert ExitReason.TARGET_PROFIT in evaluation.triggered_reasons
    assert evaluation.selected_reason == ExitReason.TARGET_PROFIT


def test_target_profit_does_not_trigger_above_target():
    proposal = _proposal()
    position = _strategy_position(proposal)

    assert proposal.target_price is not None
    position.current_price = proposal.target_price + 1.0

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=[],
        features=_features(proposal.expiry),
    )

    assert ExitReason.TARGET_PROFIT not in evaluation.triggered_reasons


def test_short_leg_delta_over_30_emits_paper_management_directive_without_auto_adjustment():
    proposal = _proposal()
    position = _strategy_position(proposal)
    features = _features(proposal.expiry)
    short_legs = [leg for leg in proposal.legs if leg.side == OrderSide.SELL]
    leg_positions = [
        LegPosition(
            strategy_position_id=position.strategy_position_id,
            proposal_id=proposal.proposal_id,
            strategy=proposal.strategy,
            instrument=leg.instrument,
            side=leg.side,
            lots=leg.lots,
            opened_at=position.opened_at,
            entry_price=leg.entry_price,
        )
        for leg in short_legs
    ]
    features.diagnostics = {
        "option_leg_deltas": {
            str(short_legs[0].instrument.instrument_token): -0.31,
            str(short_legs[1].instrument.instrument_token): 0.12,
        }
    }

    evaluation = ExitEngine().evaluate(
        proposal=proposal,
        strategy_position=position,
        leg_positions=leg_positions,
        features=features,
    )

    assert evaluation.details["delta_defence"]["status"] == "TRIGGERED"
    assert evaluation.details["delta_defence"]["action"] == "close_tested_wing_or_adjust_untested_spread"
    assert evaluation.details["delta_defence"]["automated_adjustment"] is False


def test_removed_exit_compatibility_settings_are_rejected():
    with pytest.raises(ValueError, match="extra_forbidden"):
        ExitSettings.model_validate({"theta_decay_target_pct": 50.0})

    with pytest.raises(ValueError, match="extra_forbidden"):
        ExitSettings.model_validate({"iv_collapse_pct": 20.0})

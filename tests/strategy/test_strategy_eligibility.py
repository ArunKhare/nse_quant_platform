from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from nse_quant.core.models import (
    ChainSnapshot,
    GateResult,
    MarketFeatures,
    OptionQuote,
    OptionType,
    OrderSide,
    OrderStatus,
)
from nse_quant.core.regime_registry import is_canonical_regime_label
from nse_quant.core.settings import Settings
from nse_quant.execution.broker import PaperBroker
from nse_quant.strategy.iron_condor import IronCondorMonitor


def make_features(iv_rank=None, expiry=None):
    ts = datetime.now(UTC)
    return MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=25000,
        expiry=expiry or __import__("datetime").date.today(),
        iv_rank=iv_rank,
        diagnostics={
            "expected_shortfall": {
                "available": True,
                "complete": True,
                "method": "monte_carlo",
                "model_version": "test-mc-v1",
                "as_of": ts.isoformat(),
                "source_snapshot_id": "snapshot-risk-test-01",
                "input_sha256": "a" * 64,
                "confidence_level": 0.975,
                "simulation_count": 10000,
                "value": 0.018,
                "limit": 0.03,
                "probability_of_loss": {"value": 0.10, "limit": 0.20},
                "drawdown": {"max_drawdown": 0.15, "limit": 0.25, "gate_passed": True},
                "margin": {
                    "source": "broker_span",
                    "required_margin": 100000.0,
                    "stress_margin": 20000.0,
                    "available_capital": 150000.0,
                    "gate_passed": True,
                },
                "execution_costs": {"estimated_total_cost": 500.0, "expected_net_pnl": 5000.0, "gate_passed": True},
        "portfolio_greeks": {
            "delta": {"projected": 0.0, "limit": 200.0, "gate_passed": True},
            "gamma": {"projected": 0.0, "limit": 0.02, "gate_passed": True},
            "theta": {"projected": 0.0, "limit": 10000.0, "gate_passed": True},
            "vega": {"projected": 0.0, "limit": 10000.0, "gate_passed": True},
            "vanna": {"projected": 0.0, "limit": 1000.0, "gate_passed": True},
            "volga": {"projected": 0.0, "limit": 1000.0, "gate_passed": True},
        },
                "scenario_coverage": [
                    "base_case",
                    "bull_shock",
                    "bear_shock",
                    "volatility_crush",
                    "volatility_expansion",
                    "gap_up",
                    "gap_down",
                    "whipsaw",
                    "curve_inversion_normalization",
                    "skew_migration",
                    "liquidity_collapse",
                    "expiry_pin",
                    "assignment_settlement",
                    "correlation_shock",
                ],
                "gate_passed": True,
                "asymmetric_wing_justified": False,
                "tail_side": "BALANCED",
            }
        },
    )


def build_valid_iron_condor_proposal(
    expiry,
    instrument_factory,
    test_settings,
    monkeypatch=None,
    *,
    min_credit: float | None = None,
):
    monitor = IronCondorMonitor(settings=test_settings)
    if min_credit is not None:
        monitor.config = monitor.config.model_copy(update={"min_credit": min_credit})
    strategy_expiry = datetime.now(UTC).date() + timedelta(days=30)
    atm_strike = 25000
    wing = monitor.config.wing_distance_points
    quote_details = [
        (atm_strike, OptionType.CE, 0, 100.0, 0.50),
        (atm_strike - 2 * wing, OptionType.PE, 1, 5.0, -0.075),
        (atm_strike - wing, OptionType.PE, 2, 15.0, -0.125),
        (atm_strike + wing, OptionType.CE, 3, 15.0, 0.125),
        (atm_strike + 2 * wing, OptionType.CE, 4, 5.0, 0.075),
    ]

    snapshot = ChainSnapshot(
        underlying="NIFTY",
        spot=atm_strike,
        expiry=strategy_expiry,
        quotes=[
            OptionQuote(
                instrument_token=token,
                instrument=instrument_factory(strike, option_type, token, expiry_override=strategy_expiry),
                ltp=price,
                delta=delta,
            )
            for strike, option_type, token, price, delta in quote_details
        ],
    )
    evaluate_gates = lambda *_args, **_kwargs: [
        GateResult(gate="test", passed=True, reason="Test gate passed")
    ]
    if monkeypatch is None:
        monitor.gates.evaluate = evaluate_gates
    else:
        monkeypatch.setattr(monitor.gates, "evaluate", evaluate_gates)
    proposal, _ = monitor.evaluate(snapshot, make_features(expiry=strategy_expiry))

    assert proposal is not None
    return proposal


def test_eligibility_rejects_unknown_regime(decision_loop_environment):
    loop = decision_loop_environment.build_loop(
        SimpleNamespace(),
        enforce_strategy_eligibility=True,
    )

    profile = loop.settings.get_strategy_profile("iron_condor_monitor")

    gate = loop._evaluate_strategy_eligibility(
        profile=profile,
        features=make_features(iv_rank=50),
        iv_history_count=50,
        regime_label="UNKNOWN",
        regime_allowed=False,
        regime_policy=None,
        regime_source="test",
    )

    assert gate.passed is False
    assert gate.reason == "IV regime not allowed: UNKNOWN"
    assert gate.details["regime_label"] == "UNKNOWN"
    assert gate.details["intraday_shape"] == "UNKNOWN"
    assert gate.details["market_context"]["daily_trend_vol"] is None
    assert "current_regime" not in gate.details


def test_eligibility_rejects_missing_iv_rank(
    decision_loop_environment,
):
    loop = decision_loop_environment.build_loop(
        SimpleNamespace(),
        enforce_strategy_eligibility=True,
    )

    profile = loop.settings.get_strategy_profile("iron_condor_monitor")

    allowed_regime = profile.regime_policy.allowed_regimes[0]

    gate = loop._evaluate_strategy_eligibility(
        profile=profile,
        features=make_features(iv_rank=None),
        iv_history_count=50,
        regime_label=allowed_regime,
        regime_allowed=True,
        regime_policy=None,
        regime_source="test",
    )

    assert gate.passed is False
    assert gate.reason == "IV rank unavailable"


def test_iron_condor_entry_credit_matches_distinct_leg_prices(
    expiry,
    instrument_factory,
    test_settings,
    monkeypatch,
):
    proposal = build_valid_iron_condor_proposal(
        expiry,
        instrument_factory,
        test_settings,
        monkeypatch,
    )

    premiums = [leg.entry_price for leg in proposal.legs]

    def signed_entry_value(leg):
        assert leg.entry_price is not None
        return leg.entry_price * leg.quantity * (1 if leg.side == OrderSide.SELL else -1)

    net_credit = sum(signed_entry_value(leg) for leg in proposal.legs)

    assert len(set(premiums)) > 1
    assert proposal.entry_limit_price > 0
    assert proposal.entry_limit_price == net_credit


def test_liquidity_gate_uses_effective_strategy_risk():
    settings = Settings.model_validate(
        {
            "risk": {"max_spread_pct": 0.03},
            "strategies": {
                "iron_condor_monitor": {
                    "enabled": True,
                    "strategy_type": "iron_condor",
                    "underlyings": ["NIFTY"],
                    "wing_distance_points": 200,
                    "min_credit": 20,
                    "risk": {"max_spread_pct": 0.05},
                }
            },
        }
    )

    strategy = IronCondorMonitor(settings)

    assert strategy.gates.liquidity_gate.risk_limits.max_spread_pct == 0.05


def test_paper_broker_marks_remaining_credit(
    expiry,
    instrument_factory,
    test_settings,
    monkeypatch,
):
    broker = PaperBroker()
    proposal = build_valid_iron_condor_proposal(
        expiry,
        instrument_factory,
        test_settings,
        monkeypatch,
    )

    order = broker.submit(proposal)
    position = broker.positions()[0]

    assert order.status == OrderStatus.FILLED
    assert position.entry_price == proposal.entry_limit_price
    assert position.current_price == proposal.entry_limit_price
    assert position.unrealized_pnl == 0.0
    assert position.leg_entry_prices == {leg.instrument.instrument_token: leg.entry_price for leg in proposal.legs}

    entry_prices: dict[int, float] = {}
    for leg in proposal.legs:
        assert leg.entry_price is not None
        entry_prices[leg.instrument.instrument_token] = leg.entry_price
    marked = broker.mark_position(position.position_id, entry_prices)

    assert marked is position
    assert position.current_price == proposal.entry_limit_price
    assert position.unrealized_pnl == 0.0

    current_prices = {1: 6.0, 2: 14.0, 3: 13.0, 4: 7.0}
    marked = broker.mark_position(position.position_id, current_prices)
    remaining_credit = sum(
        current_prices[leg.instrument.instrument_token] * leg.quantity * (1 if leg.side == OrderSide.SELL else -1)
        for leg in proposal.legs
    )

    assert marked is position
    assert position.current_price == remaining_credit
    assert position.unrealized_pnl == proposal.entry_limit_price - remaining_credit


def test_regime_risk_rejects_until_canonical_policy_ready(
    decision_loop_environment,
):
    loop = decision_loop_environment.build_loop(
        SimpleNamespace(),
        enforce_strategy_eligibility=True,
    )
    configured_regimes = loop.settings.get_strategy_profile("iron_condor_monitor").regime_policy.allowed_regimes
    regime = next(label for label in configured_regimes if is_canonical_regime_label(label))
    limits = loop._apply_regime_limits(current_regime=regime, regime_policy=None)

    assert limits.allowed is False
    assert limits.reason == "policy_not_ready"
    assert limits.max_lots_per_order == 0
    assert limits.max_open_positions == 0
    assert limits.max_notional_exposure == 0


def test_regime_risk_static_fallback_still_fails_closed_for_noncanonical_label(
    decision_loop_environment,
):
    loop = decision_loop_environment.build_loop(
        SimpleNamespace(),
        enforce_strategy_eligibility=True,
    )

    limits = loop._apply_regime_limits(current_regime="RANGE|HIGH", regime_policy=None)

    assert limits.allowed is False
    assert limits.reason == "non_canonical_regime"
    assert limits.max_lots_per_order == 0



def test_iron_condor_rejects_expiry_outside_playbook_dte_window(
    instrument_factory,
    test_settings,
):
    monitor = IronCondorMonitor(settings=test_settings)
    ts = datetime.now(UTC)
    expiry = ts.date() + timedelta(days=20)
    instrument = instrument_factory(
        24900,
        OptionType.PE,
        9901,
        expiry_override=expiry,
    )
    snapshot = ChainSnapshot(
        underlying="NIFTY",
        ts=ts,
        spot=25000.0,
        expiry=expiry,
        quotes=[
            OptionQuote(
                instrument_token=9901,
                instrument=instrument,
                ltp=10.0,
                delta=-0.12,
            )
        ],
    )
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=25000.0,
        expiry=expiry,
    )

    proposal, gates = monitor.evaluate(snapshot, features)

    assert proposal is None
    assert gates[0].gate == "iron_condor_dte"
    assert gates[0].passed is False
    assert gates[0].details["days_to_expiry"] == 20


def test_iron_condor_minimum_credit_is_per_underlying_unit(
    expiry,
    instrument_factory,
    test_settings,
):
    proposal, gates = build_valid_iron_condor_proposal(
        expiry,
        instrument_factory,
        test_settings,
        min_credit=20.1,
    )

    assert proposal is None
    credit_gate = next(gate for gate in gates if gate.gate == "minimum_credit")
    assert credit_gate.details["credit_per_unit"] == 20.0
    assert credit_gate.details["min_credit_per_unit"] == 20.1

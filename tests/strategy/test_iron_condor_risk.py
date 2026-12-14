from datetime import UTC, date, datetime
from types import SimpleNamespace

from nse_quant.core.models import Instrument, Leg, MarketFeatures, OptionType, OrderSide, TradeProposal
from nse_quant.research.regime_risk_policy import RegimeRiskLimits
from nse_quant.risk.risk_engine import RiskEngine


def _risk_evidence(as_of: datetime, delta: float = 0.0):
    return {
        "available": True,
        "complete": True,
        "method": "monte_carlo",
        "model_version": "risk-test-v1",
        "as_of": as_of.isoformat(),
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
        "execution_costs": {
            "estimated_total_cost": 500.0,
            "expected_net_pnl": 5000.0,
            "gate_passed": True,
        },
        "portfolio_greeks": {
            "delta": {"projected": delta, "limit": 200.0, "gate_passed": True},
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


def _proposal(width: int = 100) -> TradeProposal:
    expiry = date(2027, 1, 28)
    specs = [
        (1, 23000 - width, OptionType.PE, OrderSide.BUY, 20.0),
        (2, 23000, OptionType.PE, OrderSide.SELL, 30.0),
        (3, 23100, OptionType.CE, OrderSide.SELL, 30.0),
        (4, 23100 + width, OptionType.CE, OrderSide.BUY, 20.0),
    ]
    legs = []
    for token, strike, option_type, side, premium in specs:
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
    return TradeProposal(
        strategy="iron_condor_monitor",
        underlying="NIFTY",
        expiry=expiry,
        thesis="risk-engine test",
        legs=legs,
        entry_limit_price=1300.0,
    )


class _PositionRepository:
    def __init__(self, open_positions: int = 0, daily_realized_pnl: float = 0.0):
        self.open_positions = open_positions
        self.daily_realized_pnl = daily_realized_pnl

    def get_open_strategy_positions(self):
        return [SimpleNamespace(unrealized_pnl=0.0, mark_stale=False) for _ in range(self.open_positions)]

    def get_daily_realized_pnl(self):
        return self.daily_realized_pnl


def _limits():
    return RegimeRiskLimits(
        regime="HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
        allowed=True,
        max_lots_per_order=2,
        max_open_positions=1,
        max_notional_exposure=1_000_000_000.0,
        max_portfolio_vega=1_000_000.0,
        max_daily_loss=25_000.0,
        reason="TEST",
    )


def test_active_regime_risk_path_validates_payoff_and_max_loss(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=_PositionRepository())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is True
    assert next(check for check in decision.checks if check.gate == "iron_condor_payoff_geometry").passed
    max_loss_check = next(check for check in decision.checks if check.gate == "iron_condor_max_loss")
    assert max_loss_check.details["max_loss"] == 5200.0


def test_active_regime_risk_path_rejects_max_loss_above_per_trade_cap(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=object())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(width=500), features, _limits())

    assert decision.approved is False
    assert "iron_condor_max_loss_exceeded" in decision.reasons


def test_active_regime_risk_path_rejects_unavailable_expected_shortfall(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=object())
    features = MarketFeatures(
        ts=datetime.now(UTC),
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "iron_condor_expected_shortfall_or_risk_evidence_unavailable" in decision.reasons


def test_active_regime_risk_path_rejects_when_open_position_cap_is_reached(test_settings):
    risk = RiskEngine(
        conn=None,
        settings=test_settings,
        position_repository=_PositionRepository(open_positions=1),
    )
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "regime_max_open_positions_reached" in decision.reasons


def test_active_regime_risk_path_rejects_when_daily_loss_cap_is_reached(test_settings):
    risk = RiskEngine(
        conn=None,
        settings=test_settings,
        position_repository=_PositionRepository(daily_realized_pnl=-25_000.0),
    )
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "regime_max_daily_loss_reached" in decision.reasons


def test_active_regime_risk_path_rejects_projected_portfolio_delta_above_configured_limit(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=_PositionRepository())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts, delta=101.0)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "iron_condor_portfolio_delta_limit_exceeded" in decision.reasons


def test_active_regime_risk_path_rejects_stale_existing_position_marks(test_settings):
    class StalePositionRepository(_PositionRepository):
        def get_open_strategy_positions(self):
            return [SimpleNamespace(unrealized_pnl=0.0, mark_stale=True)]

    risk = RiskEngine(
        conn=None,
        settings=test_settings,
        position_repository=StalePositionRepository(open_positions=0),
    )
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "regime_open_position_mark_stale" in decision.reasons


def test_active_regime_risk_path_rejects_unregistered_strategy_candidate(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=_PositionRepository())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )
    candidate_only = _proposal().model_copy(update={"strategy": "bull_call_debit_spread"})

    decision = risk.apply_regime_limits(candidate_only, features, _limits())

    assert decision.approved is False
    assert "strategy_not_allowed" in decision.reasons


def test_active_regime_risk_path_rejects_proposal_market_context_mismatch(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=_PositionRepository())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="BANKNIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )

    decision = risk.apply_regime_limits(_proposal(), features, _limits())

    assert decision.approved is False
    assert "proposal_market_context_mismatch" in decision.reasons


def test_active_regime_risk_path_rejects_invalid_four_leg_payoff(test_settings):
    risk = RiskEngine(conn=None, settings=test_settings, position_repository=_PositionRepository())
    ts = datetime.now(UTC)
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        spot=23000.0,
        expiry=date(2027, 1, 28),
        diagnostics={"expected_shortfall": _risk_evidence(ts)},
    )
    malformed = _proposal()
    malformed.legs = malformed.legs[:2]

    decision = risk.apply_regime_limits(malformed, features, _limits())

    assert decision.approved is False
    assert "iron_condor_payoff_geometry_invalid" in decision.reasons

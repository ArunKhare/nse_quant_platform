from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nse_quant.core.models import (
    ExitEvaluation,
    ExitReason,
    Instrument,
    LegPosition,
    MarketFeatures,
    OptionType,
    OrderSide,
    StrategyPosition,
    StrategyPositionStatus,
)
from nse_quant.core.settings import get_settings
from nse_quant.market_data.replay_provider import (
    ReplayMarketDataProvider,
)
from nse_quant.persistence.repositories import PositionRepository
from nse_quant.strategy.canonical_risk_context import canonical_risk_rejection
from nse_quant.strategy.exit_engine import ExitEngine


def _allow_vrp_for_downstream_test(loop):
    loop._evaluate_vrp = lambda **_kwargs: {
        "applicable": True,
        "available": True,
        "passed": True,
        "estimator_gate_eligible": True,
        "implied_volatility_gate_eligible": True,
        "gate_passed": True,
        "variance_risk_premium": 0.01,
    }


def test_new_position_rejects_missing_leg_entry_premium(
    decision_loop_environment,
    replay_snapshots,
):
    proposal = replay_snapshots["proposal"]
    proposal.legs[0].entry_price = None
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=proposal,
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)

    with pytest.raises(ValueError, match="Missing or invalid entry premium"):
        loop.run_once()


def test_open_position_is_marked_and_exit_evaluated(
    decision_loop_environment,
    replay_snapshots,
):
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=replay_snapshots["proposal"],
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)
    loop.settings.research.enforce_strategy_eligibility = False
    first = loop.run_once()
    assert first["status"] == "paper_filled"
    assert first["exit_reason"] is None

    strategy_position_id = first["strategy_position_id"]
    assert strategy_position_id in {
        position.strategy_position_id for position in loop.positions.get_open_strategy_positions()
    }

    second = loop.run_once()

    assert second["status"] in {
        "paper_filled",
        "max_open_positions",
    }

    outcomes = second["position_outcomes"]
    assert outcomes
    assert strategy_position_id in [outcome["strategy_position_id"] for outcome in outcomes]


def test_position_closes_when_exit_triggers(
    decision_loop_environment,
    exit_trigger_snapshots,
):
    provider = ReplayMarketDataProvider(exit_trigger_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=exit_trigger_snapshots["proposal"],
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)

    loop.settings.research.enforce_strategy_eligibility = False
    loop.run_once()
    result = loop.run_once()

    outcomes = result["position_outcomes"]
    closed = [outcome for outcome in outcomes if outcome["status"] == "closed"]

    assert closed
    assert closed[0]["selected_exit_reason"] is not None


def test_new_entry_blocked_at_max_open_positions(
    decision_loop_environment,
    entry_snapshots,
    _seed_candles,
    test_store,
    monkeypatch,
):
    _seed_candles(test_store, 256265, "NIFTY", 60, "1m")
    _seed_candles(test_store, 256265, "NIFTY", 60, "15m")
    _seed_candles(test_store, 256265, "NIFTY", 60, "60m")

    provider = ReplayMarketDataProvider(entry_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=entry_snapshots["proposal"],
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)

    loop.settings.research.enforce_feature_availability = False
    loop.settings.research.enforce_regime_policy = False
    loop.settings.research.enforce_strategy_eligibility = False
    # This test verifies position-capacity enforcement, not exits.
    # Prevent any exit from freeing capacity in this position-capacity test.
    monkeypatch.setattr(
        loop.exit_engine,
        "evaluate",
        lambda *args, **kwargs: SimpleNamespace(
            selected_reason=None,
        ),
    )
    monkeypatch.setattr(
        loop.positions,
        "save_exit_evaluation",
        lambda *_args, **_kwargs: None,
    )

    first = loop.run_once()
    print(
        "EXIT SETTINGS:",
        loop.exit_engine.exit_settings,
    )
    print("FIRST:", first["status"])
    print("FIRST EXIT:", first.get("exit_reason"))

    open_after_first = loop.positions.get_open_strategy_positions()
    print("OPEN AFTER FIRST:", len(open_after_first))

    assert first["status"] == "paper_filled"
    assert first.get("exit_reason") is None
    assert len(open_after_first) == 1
    print(
        "SECOND SNAPSHOT:",
        entry_snapshots["snapshots"][1].quotes[0].iv,
    )
    second = loop.run_once()
    print(
        "EXIT SETTINGS:",
        loop.exit_engine.exit_settings,
    )
    print("SECOND:", second["status"])
    print("SECOND OUTCOMES:", second["position_outcomes"])

    assert second["status"] == "max_open_positions"
    second_snapshot = entry_snapshots["snapshots"][1]
    assert any(quote.iv is not None for quote in second_snapshot.quotes)


def test_run_once_persists_chain_snapshot(
    decision_loop_environment,
    replay_snapshots,
):
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])

    loop = decision_loop_environment.build_loop(
        provider,
        proposal=replay_snapshots["proposal"],
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)

    result = loop.run_once()

    rows = loop.store.conn.execute("SELECT COUNT(*) FROM option_stream").fetchone()[0]

    assert rows > 0
    assert result["persisted_option_rows"] > 0


def test_missing_regime_policy_blocks_new_entry(
    decision_loop_environment,
    replay_snapshots,
):
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])

    loop = decision_loop_environment.build_loop(
        provider,
        proposal=replay_snapshots["proposal"],
    )
    _allow_vrp_for_downstream_test(loop)

    loop.settings.research.enforce_regime_policy = True
    loop.settings.research.enforce_strategy_eligibility = False
    result = loop.run_once()

    assert result["status"] == "regime_risk_rejected"


def test_ready_policy_allows_matching_canonical_regime() -> None:
    current_regime = "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"
    policy = {
        "allowed_regimes": [current_regime],
        "selection_status": "READY",
        "risk_limits": {},
        "regime_metrics": {},
    }

    assert canonical_risk_rejection(current_regime, policy) is None


def test_iv_contraction_does_not_force_close_short_vega_iron_condor(entry_snapshots):
    proposal = entry_snapshots["proposal"].model_copy(deep=True)
    # Isolate the IV signal from the independent portfolio P&L exits.
    proposal.target_price = None
    proposal.stop_loss_price = None
    as_of = datetime.combine(proposal.expiry - timedelta(days=22), datetime.min.time(), tzinfo=UTC)
    position = StrategyPosition(
        proposal_id=proposal.proposal_id,
        strategy=proposal.strategy,
        underlying=proposal.underlying,
        expiry=proposal.expiry,
        opened_at=as_of,
        entry_price=proposal.entry_limit_price,
        current_price=proposal.entry_limit_price * 0.75,
    )
    features = MarketFeatures(
        ts=as_of,
        underlying=proposal.underlying,
        spot=23000.0,
        expiry=proposal.expiry,
        atm_iv=0.10,
        iv_rank=0.0,
    )
    engine = ExitEngine(get_settings().get_effective_exit_settings("iron_condor_monitor"))

    evaluation = engine.evaluate(proposal, position, [], features)

    assert ExitReason.IV_COLLAPSE not in evaluation.triggered_reasons
    assert evaluation.selected_reason is None


def test_iron_condor_time_stop_triggers_after_21_holding_days(entry_snapshots):
    proposal = entry_snapshots["proposal"].model_copy(deep=True)
    # Isolate the elapsed holding-day boundary from independent portfolio P&L exits.
    proposal.target_price = None
    proposal.stop_loss_price = None
    as_of = datetime.combine(proposal.expiry - timedelta(days=21), datetime.min.time(), tzinfo=UTC)
    position = StrategyPosition(
        proposal_id=proposal.proposal_id,
        strategy=proposal.strategy,
        underlying=proposal.underlying,
        expiry=proposal.expiry,
        opened_at=as_of - timedelta(days=21),
        entry_price=proposal.entry_limit_price,
        current_price=proposal.entry_limit_price * 0.75,
    )
    features = MarketFeatures(
        ts=as_of,
        underlying=proposal.underlying,
        spot=23000.0,
        expiry=proposal.expiry,
        atm_iv=0.10,
        iv_rank=None,
    )
    engine = ExitEngine(get_settings().get_effective_exit_settings("iron_condor_monitor"))

    evaluation = engine.evaluate(proposal, position, [], features)

    assert evaluation.selected_reason == ExitReason.TIME_STOP
    assert evaluation.details["days_to_expiry"] == 21
    assert evaluation.details["holding_days"] == 21


def test_exit_engine_runs_on_next_cycle_after_fill(
    decision_loop_environment,
    replay_snapshots,
    monkeypatch,
):
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=replay_snapshots["proposal"],
        approve_regime_risk=True,
    )
    _allow_vrp_for_downstream_test(loop)
    loop.settings.research.enforce_strategy_eligibility = False

    initial_evaluate = Mock(wraps=loop.exit_engine.evaluate)
    monkeypatch.setattr(loop.exit_engine, "evaluate", initial_evaluate)

    first = loop.run_once()
    assert first["status"] == "paper_filled"
    assert first["exit_reason"] is None

    strategy_position_id = first["strategy_position_id"]
    initial_evaluate.assert_not_called()

    next_cycle_evaluate = Mock(
        return_value=ExitEvaluation(
            strategy_position_id=strategy_position_id,
            evaluated_at=datetime.now(UTC),
            triggered_reasons=[ExitReason.TIME_STOP],
            selected_reason=ExitReason.TIME_STOP,
        )
    )
    monkeypatch.setattr(loop.exit_engine, "evaluate", next_cycle_evaluate)

    second = loop.run_once()

    next_cycle_evaluate.assert_called_once()
    closed = [
        outcome for outcome in second["position_outcomes"] if outcome["strategy_position_id"] == strategy_position_id
    ]
    assert closed == [
        {
            "strategy_position_id": strategy_position_id,
            "status": "closed",
            "selected_exit_reason": ExitReason.TIME_STOP.value,
        }
    ]
    assert strategy_position_id not in {
        position.strategy_position_id for position in loop.positions.get_open_strategy_positions()
    }


def _instrument(token: int, strike: float, option_type: OptionType) -> Instrument:
    return Instrument(
        tradingsymbol=f"NIFTY{strike}{option_type.value}",
        instrument_token=token,
        underlying="NIFTY",
        expiry=datetime.now(UTC).date(),
        strike=strike,
        option_type=option_type,
        lot_size=75,
    )


def _leg_position(
    strategy_position_id: str,
    token: int,
    strike: float,
    option_type: OptionType,
    side: OrderSide,
) -> LegPosition:
    return LegPosition(
        leg_position_id=f"{strategy_position_id}:NIFTY{strike}{option_type.value}",
        strategy_position_id=strategy_position_id,
        proposal_id="proposal-1",
        strategy="iron_condor_monitor",
        instrument=_instrument(token, strike, option_type),
        side=side,
        lots=1,
        opened_at=datetime.now(UTC),
        entry_price=100.0,
        current_price=100.0,
        status=StrategyPositionStatus.OPEN,
        mark_stale=False,
    )


def test_stale_mark_is_persisted_and_restored(test_store):
    repository = PositionRepository(test_store.conn)

    strategy_position = StrategyPosition(
        proposal_id="proposal-1",
        strategy="iron_condor_monitor",
        underlying="NIFTY",
        expiry=datetime.now(UTC).date(),
        opened_at=datetime.now(UTC),
        entry_price=6000.0,
        current_price=6000.0,
        status=StrategyPositionStatus.OPEN,
    )

    repository.create_strategy_position(strategy_position)

    leg = _leg_position(
        strategy_position.strategy_position_id,
        token=1,
        strike=24100,
        option_type=OptionType.PE,
        side=OrderSide.SELL,
    )

    repository.create_leg_position(leg)

    leg.mark_stale = True
    repository.update_leg_position(leg)

    restored = repository.get_leg_positions(strategy_position.strategy_position_id)[0]

    assert restored.mark_stale is True

    leg.mark_stale = False
    repository.update_leg_position(leg)

    restored = repository.get_leg_positions(strategy_position.strategy_position_id)[0]

    assert restored.mark_stale is False

from datetime import UTC, datetime

import pytest

from nse_quant.core.models import (
    ChainSnapshot,
    ExitReason,
    Instrument,
    Leg,
    LegPosition,
    OptionQuote,
    OptionType,
    OrderSide,
    StrategyPosition,
    StrategyPositionStatus,
    TradeProposal,
)
from nse_quant.market_data.replay_provider import ReplayMarketDataProvider
from nse_quant.persistence.repositories import PositionRepository
from nse_quant.persistence.store_factory import open_paper_orders_store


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


def _quote(instrument: Instrument, price: float) -> OptionQuote:
    return OptionQuote(
        instrument_token=instrument.instrument_token,
        ltp=price,
        bid=price - 0.05,
        ask=price + 0.05,
        instrument=instrument,
    )


def _proposal() -> TradeProposal:
    long_put = _instrument(1, 24000, OptionType.PE)
    short_put = _instrument(2, 24100, OptionType.PE)
    short_call = _instrument(3, 24200, OptionType.CE)
    long_call = _instrument(4, 24300, OptionType.CE)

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
        expiry=datetime.now(UTC).date(),
        thesis="End-to-end lifecycle test",
        legs=legs,
        entry_limit_price=net_credit,
        target_price=net_credit * 0.5,
        stop_loss_price=net_credit * 2.0,
    )


def _replay_provider(proposal: TradeProposal) -> ReplayMarketDataProvider:
    snapshot = ChainSnapshot(
        underlying=proposal.underlying,
        spot=24100.0,
        expiry=proposal.expiry,
        quotes=[_quote(leg.instrument, float(leg.entry_price)) for leg in proposal.legs],
    )
    return ReplayMarketDataProvider([snapshot])


def test_paper_lifecycle_fill_mark_exit_close(
    test_store,
    decision_loop_environment,
):
    proposal = _proposal()
    mark_snapshot = ChainSnapshot(
        underlying=proposal.underlying,
        spot=24100.0,
        expiry=proposal.expiry,
        quotes=[
            _quote(leg.instrument, price)
            for leg, price in zip(
                proposal.legs,
                [80.0, 100.0, 90.0, 70.0],
                strict=True,
            )
        ],
    )
    loop = decision_loop_environment.build_loop(
        ReplayMarketDataProvider([mark_snapshot]),
    )

    order = loop.broker.submit(proposal)

    assert order.status.value == "FILLED"

    strategy_position, leg_positions = loop._open_positions(proposal, order)

    assert strategy_position.status == StrategyPositionStatus.OPEN
    assert len(leg_positions) == 4
    assert len({leg.entry_price for leg in proposal.legs}) == 4

    loop._mark_positions(
        strategy_position=strategy_position,
        leg_positions=leg_positions,
        snapshot=mark_snapshot,
    )
    assert strategy_position.current_price == proposal.target_price
    assert strategy_position.unrealized_pnl == 3000.0

    loop._close_positions(
        proposal,
        strategy_position,
        leg_positions,
        ExitReason.TARGET_PROFIT,
    )

    persisted = loop.positions.get_open_strategy_positions()

    assert persisted == []

    row = test_store.conn.execute(
        """
        SELECT
            status,
            exit_reason,
            entry_price,
            current_price,
            realized_pnl
        FROM strategy_positions
        WHERE strategy_position_id = ?
        """,
        [strategy_position.strategy_position_id],
    ).fetchone()

    assert row is not None
    assert row[0] == "CLOSED"
    assert row[1] == ExitReason.TARGET_PROFIT
    assert row[2] == pytest.approx(6000.0)
    assert row[3] == pytest.approx(3000.0)
    assert row[4] == pytest.approx(3000.0)


def test_failed_leg_insert_rolls_back_parent_and_previous_legs(
    test_store,
    decision_loop_environment,
    monkeypatch,
) -> None:
    proposal = _proposal()
    loop = decision_loop_environment.build_loop(_replay_provider(proposal))
    order = loop.broker.submit(proposal)
    original_create_leg = loop.positions.create_leg_position
    calls = 0

    def fail_on_second_leg(position: LegPosition) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated_leg_write_failure")
        original_create_leg(position)

    monkeypatch.setattr(loop.positions, "create_leg_position", fail_on_second_leg)

    with pytest.raises(RuntimeError, match="simulated_leg_write_failure"):
        loop._persist_filled_order_and_open_positions(proposal, order)

    assert (
        test_store.conn.execute(
            "SELECT COUNT(*) FROM orders WHERE proposal_id = ?",
            [proposal.proposal_id],
        ).fetchone()[0]
        == 0
    )
    assert (
        test_store.conn.execute(
            "SELECT COUNT(*) FROM strategy_positions WHERE proposal_id = ?",
            [proposal.proposal_id],
        ).fetchone()[0]
        == 0
    )
    assert (
        test_store.conn.execute(
            "SELECT COUNT(*) FROM positions WHERE proposal_id = ?",
            [proposal.proposal_id],
        ).fetchone()[0]
        == 0
    )


def test_paper_order_store_restores_open_positions_after_restart(tmp_path) -> None:
    base_path = tmp_path / "paper-runtime.duckdb"
    store = open_paper_orders_store(base_path=base_path)
    repository = PositionRepository(store.conn)
    proposal = _proposal()
    opened_at = datetime.now(UTC)
    strategy_position = StrategyPosition(
        proposal_id=proposal.proposal_id,
        strategy=proposal.strategy,
        underlying=proposal.underlying,
        expiry=proposal.expiry,
        opened_at=opened_at,
        entry_price=proposal.entry_limit_price,
        current_price=proposal.entry_limit_price,
        thesis=proposal.thesis,
        metadata={"original_proposal": proposal.model_dump(mode="json")},
    )
    leg_positions = [
        LegPosition(
            leg_position_id=f"{strategy_position.strategy_position_id}:{leg.instrument.tradingsymbol}",
            strategy_position_id=strategy_position.strategy_position_id,
            proposal_id=proposal.proposal_id,
            strategy=proposal.strategy,
            instrument=leg.instrument,
            side=leg.side,
            lots=leg.lots,
            opened_at=opened_at,
            entry_price=float(leg.entry_price),
            current_price=float(leg.entry_price),
        )
        for leg in proposal.legs
    ]

    with repository.transaction():
        repository.create_strategy_position(strategy_position)
        for leg_position in leg_positions:
            repository.create_leg_position(leg_position)
    store.close()

    restarted_store = open_paper_orders_store(base_path=base_path)
    try:
        restarted_repository = PositionRepository(restarted_store.conn)
        restored = restarted_repository.get_open_strategy_positions()
        assert len(restored) == 1
        assert restored[0].strategy_position_id == strategy_position.strategy_position_id
        assert restored[0].metadata["original_proposal"]["proposal_id"] == proposal.proposal_id

        restored_legs = restarted_repository.get_leg_positions(strategy_position.strategy_position_id)
        assert len(restored_legs) == len(proposal.legs)
        assert {leg.instrument.instrument_token for leg in restored_legs} == {
            leg.instrument.instrument_token for leg in proposal.legs
        }
        assert all(leg.status == StrategyPositionStatus.OPEN for leg in restored_legs)
    finally:
        restarted_store.close()


def test_failed_post_trade_review_rolls_back_position_closure(
    test_store,
    decision_loop_environment,
    monkeypatch,
) -> None:
    proposal = _proposal()
    loop = decision_loop_environment.build_loop(_replay_provider(proposal))
    order = loop.broker.submit(proposal)
    strategy_position, leg_positions = loop._open_positions(proposal, order)
    original_save_review = loop.positions.save_post_trade_review

    def fail_review(_review) -> None:
        raise RuntimeError("simulated_review_write_failure")

    monkeypatch.setattr(loop.positions, "save_post_trade_review", fail_review)

    with pytest.raises(RuntimeError, match="simulated_review_write_failure"):
        loop._close_positions(
            proposal,
            strategy_position,
            leg_positions,
            ExitReason.TARGET_PROFIT,
        )

    parent_status = test_store.conn.execute(
        "SELECT status FROM strategy_positions WHERE strategy_position_id = ?",
        [strategy_position.strategy_position_id],
    ).fetchone()[0]
    leg_statuses = test_store.conn.execute(
        "SELECT DISTINCT status FROM positions WHERE strategy_position_id = ?",
        [strategy_position.strategy_position_id],
    ).fetchall()
    assert parent_status == StrategyPositionStatus.OPEN
    assert leg_statuses == [(StrategyPositionStatus.OPEN.value,)]
    monkeypatch.setattr(loop.positions, "save_post_trade_review", original_save_review)


def test_nested_position_transaction_cannot_commit_after_inner_failure(tmp_path) -> None:
    store = open_paper_orders_store(base_path=tmp_path / "nested-transaction.duckdb")
    repository = PositionRepository(store.conn)
    try:
        with pytest.raises(RuntimeError, match="position_transaction_marked_for_rollback"), repository.transaction():
            try:
                with repository.transaction():
                    raise ValueError("inner_failure")
            except ValueError:
                pass
        assert repository.get_open_strategy_positions() == []
    finally:
        store.close()


def test_failed_leg_mark_rolls_back_all_leg_and_parent_marks(
    test_store,
    decision_loop_environment,
    monkeypatch,
) -> None:
    proposal = _proposal()
    loop = decision_loop_environment.build_loop(_replay_provider(proposal))
    order = loop.broker.submit(proposal)
    strategy_position, leg_positions = loop._open_positions(proposal, order)
    snapshot = ChainSnapshot(
        underlying=proposal.underlying,
        spot=24100.0,
        expiry=proposal.expiry,
        quotes=[
            _quote(leg.instrument, price) for leg, price in zip(proposal.legs, [70.0, 90.0, 80.0, 60.0], strict=True)
        ],
    )
    original_update_leg = loop.positions.update_leg_position
    calls = 0

    def fail_on_second_mark(position: LegPosition) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated_mark_write_failure")
        original_update_leg(position)

    monkeypatch.setattr(loop.positions, "update_leg_position", fail_on_second_mark)

    with pytest.raises(RuntimeError, match="simulated_mark_write_failure"):
        loop._mark_positions(strategy_position, leg_positions, snapshot)

    persisted_parent = test_store.conn.execute(
        "SELECT current_price, unrealized_pnl FROM strategy_positions WHERE strategy_position_id = ?",
        [strategy_position.strategy_position_id],
    ).fetchone()
    persisted_legs = test_store.conn.execute(
        "SELECT current_price FROM positions WHERE strategy_position_id = ? ORDER BY position_id",
        [strategy_position.strategy_position_id],
    ).fetchall()
    assert persisted_parent == (proposal.entry_limit_price, 0.0)
    assert sorted(row[0] for row in persisted_legs) == sorted(float(leg.entry_price) for leg in proposal.legs)


def test_paper_lifecycle_reconciliation_accepts_complete_fill(
    decision_loop_environment,
) -> None:
    loop = decision_loop_environment.build_loop(ReplayMarketDataProvider([]))
    proposal = _proposal()
    order = loop.broker.submit(proposal)
    loop._persist_filled_order_and_open_positions(proposal, order)

    assert loop.positions.validate_lifecycle_consistency() == []


def test_paper_lifecycle_reconciliation_rejects_leg_parent_status_mismatch(
    decision_loop_environment,
) -> None:
    loop = decision_loop_environment.build_loop(ReplayMarketDataProvider([]))
    proposal = _proposal()
    order = loop.broker.submit(proposal)
    strategy_position, _ = loop._persist_filled_order_and_open_positions(proposal, order)
    loop.positions.conn.execute(
        """
        UPDATE positions
        SET status = 'CLOSED'
        WHERE position_id = (
            SELECT position_id
            FROM positions
            WHERE strategy_position_id = ?
            ORDER BY position_id
            LIMIT 1
        )
        """,
        [strategy_position.strategy_position_id],
    )

    errors = loop.positions.validate_lifecycle_consistency()

    assert any(error.startswith("leg_parent_status_mismatch:") for error in errors)


def test_paper_lifecycle_reconciliation_rejects_filled_order_without_parent(
    decision_loop_environment,
) -> None:
    loop = decision_loop_environment.build_loop(ReplayMarketDataProvider([]))
    proposal = _proposal()
    order = loop.broker.submit(proposal)
    strategy_position, _ = loop._persist_filled_order_and_open_positions(proposal, order)
    loop.positions.conn.execute(
        "DELETE FROM strategy_positions WHERE strategy_position_id = ?",
        [strategy_position.strategy_position_id],
    )

    errors = loop.positions.validate_lifecycle_consistency()

    assert f"filled_order_without_exactly_one_strategy_position:{proposal.proposal_id}" in errors
    assert any(error.startswith("orphan_leg_position:") for error in errors)

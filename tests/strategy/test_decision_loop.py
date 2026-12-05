import hashlib
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nse_quant.core.models import (
    ChainSnapshot,
    Instrument,
    OptionQuote,
    OptionType,
)
from nse_quant.core.settings import get_settings
from nse_quant.execution.broker import PaperBroker
from nse_quant.market_data.replay_provider import (
    ReplayMarketDataProvider,
)
from nse_quant.ops.kill_switch import KillSwitch
from nse_quant.persistence.duckdb_store import DuckDBStore
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_market_data_store,
    open_paper_orders_store,
)
from nse_quant.research.har_realized_volatility import DailyRVObservation
from nse_quant.strategy import decision_loop as decision_loop_module
from nse_quant.strategy.decision_loop import DecisionLoop


class SyntheticProvider:
    def get_chain_snapshots(self):
        return [self.get_chain_snapshot()]

    def get_chain_snapshot(self):
        expiry = datetime.now(UTC).date() + timedelta(days=5)
        spot = 25000.0

        quotes = []

        # Two expiries satisfy settings.analytics.expiries_per_snapshot (2).
        next_expiry = expiry + timedelta(days=7)
        for leg_expiry, token_offset, strike, option_type in [
            (expiry, 0, 24600, OptionType.PE),
            (expiry, 0, 24800, OptionType.PE),
            (expiry, 0, 25200, OptionType.CE),
            (expiry, 0, 25400, OptionType.CE),
            (next_expiry, 100000, 24800, OptionType.PE),
            (next_expiry, 100000, 25200, OptionType.CE),
        ]:
            token = strike + token_offset
            instrument = Instrument(
                tradingsymbol=f"NIFTY{leg_expiry:%y%m%d}{strike}{option_type.value}",
                instrument_token=token,
                underlying="NIFTY",
                expiry=leg_expiry,
                strike=strike,
                option_type=option_type,
                lot_size=75,
            )

            quotes.append(
                OptionQuote(
                    instrument_token=token,
                    ltp=100.0,
                    bid=99.0,
                    ask=101.0,
                    volume=100000,
                    oi=100000,
                    instrument=instrument,
                    iv=0.15,
                )
            )

        return ChainSnapshot(
            ts=datetime.now(UTC) - timedelta(seconds=1),
            underlying="NIFTY",
            spot=spot,
            expiry=expiry,
            quotes=quotes,
        )


def test_decision_loop_persists_feature_and_decision(
    tmp_path,
    seed_spot_features,
):
    store = DuckDBStore(tmp_path / "loop.duckdb")
    seed_spot_features(store)
    settings = get_settings()
    settings.research.enforce_feature_availability = False
    live_snapshot_path = tmp_path / "live_snapshot.json"
    loop = DecisionLoop(
        store=store,
        provider=SyntheticProvider(),
        broker=PaperBroker(),
        run_id="test-run",
        settings=settings,
        spot_instrument_token_resolver=lambda symbol: 256265,
        live_snapshot_path=live_snapshot_path,
    )
    loop.settings.research.enforce_strategy_eligibility = False
    try:
        result = loop.run_once()
        assert result["status"] in {
            "no_proposal",
            "risk_rejected",
            "dry_run",
            "strategy_eligibility_rejected",
            "vrp_gate_rejected",
        }
        if result["status"] == "vrp_gate_rejected":
            assert result["rejection_reason"] in {
                "variance_risk_premium_unavailable",
                "variance_risk_premium_estimator_not_gate_eligible",
                "variance_risk_premium_iv_not_gate_eligible",
            }
            assert result["variance_risk_premium"]["estimator_gate_eligible"] is False
            assert result["variance_risk_premium"]["implied_volatility_gate_eligible"] is False

        feature_count = store.conn.execute("SELECT COUNT(*) FROM feature_snapshots").fetchone()[0]

        decision_count = store.conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]

        assert feature_count == 1
        assert decision_count >= 1
    finally:
        store.close()


def test_decision_loop_routes_persistence_to_separate_operational_stores(
    tmp_path,
    seed_spot_features,
):
    base_path = tmp_path / "legacy.duckdb"
    market_store = open_market_data_store(base_path=base_path)
    decisions_store = open_decisions_store(base_path=base_path)
    paper_orders_store = open_paper_orders_store(base_path=base_path)
    seed_spot_features(market_store)
    settings = get_settings()
    settings.research.enforce_feature_availability = False
    provider = SyntheticProvider()
    loop = DecisionLoop(
        store=market_store,
        decisions_store=decisions_store,
        paper_orders_store=paper_orders_store,
        provider=provider,
        chain_snapshot_provider=provider,
        broker=PaperBroker(),
        run_id="split-store-test",
        settings=settings,
        spot_instrument_token_resolver=lambda symbol: 256265,
        live_snapshot_path=tmp_path / "live_snapshot.json",
    )
    loop.settings.research.enforce_strategy_eligibility = False

    try:
        result = loop.run_once()
        assert result["status"] in {
            "no_proposal",
            "risk_rejected",
            "dry_run",
            "strategy_eligibility_rejected",
            "vrp_gate_rejected",
        }
        market_tables = {
            row[0]
            for row in market_store.conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_type='BASE TABLE'"
            ).fetchall()
        }
        decision_tables = {
            row[0]
            for row in decisions_store.conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_type='BASE TABLE'"
            ).fetchall()
        }
        paper_tables = {
            row[0]
            for row in paper_orders_store.conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_type='BASE TABLE'"
            ).fetchall()
        }
        assert "feature_snapshots" in market_tables
        assert market_store.conn.execute("SELECT COUNT(*) FROM option_stream").fetchone()[0] == 0
        assert market_store.conn.execute("SELECT COUNT(*) FROM feature_snapshots").fetchone()[0] == 0
        assert "decisions" not in market_tables
        assert decisions_store.conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0] >= 1
        assert decisions_store.conn.execute("SELECT COUNT(*) FROM gate_results").fetchone()[0] >= 1
        event_risk_evidence = decisions_store.conn.execute(
            """
            SELECT available, payload_json
            FROM decision_evidence
            WHERE run_id = ? AND plugin = 'event_risk'
            """,
            ["split-store-test"],
        ).fetchone()
        assert event_risk_evidence is not None
        assert event_risk_evidence[0] is False
        assert "market_events_source_not_provisioned" in event_risk_evidence[1]
        assert "positions" in paper_tables
        assert "positions" not in decision_tables
        assert "orders" in paper_tables
    finally:
        market_store.close()
        decisions_store.close()
        paper_orders_store.close()


def test_feature_gate_rejection_does_not_call_chain_provider(
    decision_loop,
    monkeypatch,
) -> None:
    provider_calls = 0
    get_chain_snapshot = decision_loop.provider.get_chain_snapshot

    def track_chain_snapshot():
        nonlocal provider_calls
        provider_calls += 1
        return get_chain_snapshot()

    monkeypatch.setattr(
        decision_loop.provider,
        "get_chain_snapshot",
        track_chain_snapshot,
    )
    monkeypatch.setattr(
        decision_loop.feature_service,
        "latest",
        lambda _symbol: None,
    )

    result = decision_loop.run_once()

    assert result["status"] == "feature_gate_rejected"
    assert result["reasons"] == ["spot_features_unavailable"]
    assert provider_calls == 0


def test_active_kill_switch_blocks_order_submission(
    decision_loop_environment,
    replay_snapshots,
    tmp_path,
    monkeypatch,
):
    provider = ReplayMarketDataProvider(replay_snapshots["snapshots"])
    loop = decision_loop_environment.build_loop(
        provider,
        proposal=replay_snapshots["proposal"],
        approve_regime_risk=True,
    )

    monkeypatch.setattr(
        loop,
        "kill_switch",
        SimpleNamespace(
            is_active=lambda: True,
            status=lambda: {
                "active": True,
                "reason": "test_kill_switch",
                "updated_at": datetime.now(UTC).isoformat(),
            },
        ),
    )

    submit = Mock()
    monkeypatch.setattr(loop.broker, "submit", submit)

    result = loop.run_once()

    assert result["status"] == "kill_switch_active"
    assert result["kill_switch_active"] is True
    submit.assert_not_called()


def test_decision_loop_uses_calibrated_har_forecast_and_keeps_atm_iv_fail_closed(
    monkeypatch,
) -> None:
    settings = get_settings()
    snapshot_ts = datetime(2026, 11, 25, 10, 0, tzinfo=UTC)
    session_day = snapshot_ts.date() - timedelta(days=1)
    observations = tuple(
        DailyRVObservation(
            session_date=session_day - timedelta(days=offset),
            overnight_return=0.001,
            intraday_variance=0.0002,
            realized_variance=0.000201,
            source_minute_rows=375,
            first_minute_ts=datetime.combine(
                session_day - timedelta(days=offset),
                datetime.min.time(),
                tzinfo=UTC,
            ),
            last_minute_ts=datetime.combine(
                session_day - timedelta(days=offset),
                datetime.min.time(),
                tzinfo=UTC,
            ),
        )
        for offset in range(349, -1, -1)
    )

    monkeypatch.setattr(
        decision_loop_module,
        "build_daily_rv_observations",
        lambda *_args, **_kwargs: observations,
    )
    monkeypatch.setattr(
        decision_loop_module,
        "forecast_har_rv_30d",
        lambda *_args, **_kwargs: (
            0.15,
            {"method": "har_rv_5m_intraday_plus_overnight", "reason": None},
        ),
    )
    monkeypatch.setattr(
        decision_loop_module,
        "calibrate_har_rv_forecast_errors",
        lambda *_args, **_kwargs: {
            "absolute_error_p90": 0.003,
            "samples": 60,
            "version": "har_rv_30d_calibration_v1",
            "reason": None,
            "gate_margin_eligible": True,
            "diagnostic_only": False,
        },
    )

    class StoreStub:
        def completed_one_minute_candles(self, **_kwargs):
            return []

        def completed_daily_closes(self, **_kwargs):
            return []

    loop = object.__new__(DecisionLoop)
    loop.settings = settings
    loop.store = StoreStub()
    loop._har_rv_cache = {}
    features = SimpleNamespace(atm_iv=0.20, ts=snapshot_ts)
    snapshot = SimpleNamespace(ts=snapshot_ts, underlying="NIFTY")

    result = loop._evaluate_vrp(
        strategy_id="iron_condor_monitor",
        features=features,
        snapshot=snapshot,
        instrument_token=256265,
    )

    assert result["expected_realized_volatility"] == 0.15
    assert result["forecast_error_margin"] == 0.003
    assert result["minimum_vrp"] == settings.get_strategy_profile("iron_condor_monitor").vrp_gate.minimum_vrp + 0.003
    assert result["estimator_gate_eligible"] is True
    assert result["implied_volatility_gate_eligible"] is False
    assert result["gate_passed"] is False
    rv_input = result["expected_realized_volatility_input"]
    assert rv_input["gate_eligible"] is True
    assert rv_input["trailing_close_to_close_fallback"]["used_for_gate"] is False

    lower_expiry = snapshot_ts + timedelta(days=25)
    upper_expiry = snapshot_ts + timedelta(days=40)
    loop.surface_iv30_provider = lambda underlying, _as_of: {
        "replayed": True,
        "observation_id": "a" * 64,
        "surface_sha256": "b" * 64,
        "recording_job_id": "native-surface-job",
        "result": {
            "underlying": underlying,
            "version": "constant_maturity_black76_inputs_v1",
            "iv_source": "internal_cm",
            "mode": "observation",
            "decision_eligibility_asserted": False,
            "calendar_reference_id": "c" * 64,
            "forward_reference_ids": ["d" * 64],
            "used_tokens": [101, 102],
            "as_of": snapshot_ts.isoformat(),
            "source_time": snapshot_ts.isoformat(),
            "received_at": snapshot_ts.isoformat(),
            "iv30": {
                "days": 30,
                "iv": 0.22,
                "lower_expiry": lower_expiry.isoformat(),
                "upper_expiry": upper_expiry.isoformat(),
                "upper_weight": 0.2,
            },
        },
    }
    accepted = loop._evaluate_vrp(
        strategy_id="iron_condor_monitor",
        features=features,
        snapshot=snapshot,
        instrument_token=256265,
    )
    assert accepted["implied_volatility"] == pytest.approx(0.22)
    assert accepted["implied_volatility_gate_eligible"] is True
    assert accepted["gate_passed"] is True
    assert accepted["implied_volatility_input"]["source"] == "internal_cm"
    assert accepted["diagnostic_near_expiry_atm_iv"]["used_for_gate"] is False


def test_split_store_mode_rejects_partial_operational_store_configuration() -> None:
    with pytest.raises(ValueError, match="requires both decisions_store and paper_orders_store"):
        DecisionLoop(
            store=SimpleNamespace(conn=object()),
            decisions_store=SimpleNamespace(conn=object()),
            provider=object(),
            chain_snapshot_provider=object(),
            broker=PaperBroker(),
            run_id="partial-split-store",
            settings=get_settings(),
        )


def test_split_store_mode_rejects_shared_database_connections() -> None:
    shared_connection = object()
    with pytest.raises(ValueError, match="three independent database connections"):
        DecisionLoop(
            store=SimpleNamespace(conn=shared_connection),
            decisions_store=SimpleNamespace(
                conn=shared_connection,
                schema_role=SimpleNamespace(value="decisions"),
            ),
            paper_orders_store=SimpleNamespace(
                conn=object(),
                schema_role=SimpleNamespace(value="paper_orders"),
            ),
            provider=object(),
            chain_snapshot_provider=object(),
            broker=PaperBroker(),
            run_id="aliased-split-store",
            settings=get_settings(),
        )


def test_split_store_mode_rejects_misrouted_write_store_roles() -> None:
    with pytest.raises(ValueError, match="requires decisions and paper_orders schema roles"):
        DecisionLoop(
            store=SimpleNamespace(conn=object(), read_only=True),
            decisions_store=SimpleNamespace(
                conn=object(),
                schema_role=SimpleNamespace(value="paper_orders"),
            ),
            paper_orders_store=SimpleNamespace(
                conn=object(),
                schema_role=SimpleNamespace(value="decisions"),
            ),
            provider=object(),
            chain_snapshot_provider=object(),
            broker=PaperBroker(),
            run_id="misrouted-split-store",
            settings=get_settings(),
        )


def test_split_store_mode_rejects_same_decisions_and_paper_orders_path() -> None:
    with pytest.raises(ValueError, match="distinct decisions and paper-orders databases"):
        DecisionLoop(
            store=SimpleNamespace(conn=object(), read_only=True),
            decisions_store=SimpleNamespace(
                conn=object(),
                schema_role=SimpleNamespace(value="decisions"),
                path="shared-operational.duckdb",
            ),
            paper_orders_store=SimpleNamespace(
                conn=object(),
                schema_role=SimpleNamespace(value="paper_orders"),
                path="shared-operational.duckdb",
            ),
            provider=object(),
            chain_snapshot_provider=object(),
            broker=PaperBroker(),
            run_id="aliased-operational-paths",
            settings=get_settings(),
        )

def test_context_only_paper_consumer_uses_receipt_context_and_never_reads_legacy_features(
    tmp_path,
    monkeypatch,
) -> None:
    from nse_quant.data_platform import (
        medallion_decision_context,
        medallion_decision_context_relay,
    )
    from nse_quant.data_platform.medallion_decision_context_cache import (
        MedallionDecisionContextCache,
    )

    now = datetime.now(UTC)
    members = {
        family: {
            "build_id": (str(index + 1) * 64),
            "market_as_of": now.isoformat(),
            "knowledge_cutoff": now.isoformat(),
            "version": f"{family}-v1",
            "payload_sha256": (str(index + 1) * 64),
            "source_manifest_sha256": (str(index + 1) * 64),
            "job_id": f"{family}-job",
            "source_pins": [{"source_id": f"{family}-source"}],
        }
        for index, family in enumerate(medallion_decision_context.MEMBER_KEYS)
    }
    evaluations = {
        family: {
            "evaluation_id": f"{family}-evaluation",
            "evaluation_sha256": (str(index + 1) * 64),
            "source_build_id": members[family]["build_id"],
            "source_payload_sha256": members[family]["payload_sha256"],
            "role": "observation",
        }
        for index, family in enumerate(medallion_decision_context.MEMBER_KEYS)
    }
    payload = {
        "version": medallion_decision_context.VERSION,
        "symbol": "NIFTY",
        "instrument": "NSE:NIFTY",
        "instrument_token": 256265,
        "market_as_of": now.isoformat(),
        "knowledge_cutoff": now.isoformat(),
        "feature_set_version": "decision-context-v1",
        "member_manifest_sha256": "c" * 64,
        "members": members,
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
        "evidence": {
            "registry_version": "evidence-registry-v1",
            "policy_snapshot_id": "policy-snapshot-1",
            "policy_snapshot_sha256": "d" * 64,
            "policy_snapshot": {
                "strategy_id": "iron_condor_monitor",
                "strategy_version_id": "strategy-version-1",
                "policy_id": "iron-condor-policy",
                "policy_version": "1.0.0",
            },
            "evaluations": evaluations,
        },
    }
    payload_bytes = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")
    payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
    bundle_id = "e" * 64
    event = {
        "event_id": bundle_id,
        "bundle_id": bundle_id,
        "symbol": "NIFTY",
        "publication_seq": 7,
        "payload_sha256": payload_sha256,
        "created_at": now,
    }
    monkeypatch.setattr(
        medallion_decision_context,
        "pending_outbox",
        lambda _conn, limit=100: [event][:limit],
    )
    monkeypatch.setattr(
        medallion_decision_context,
        "read",
        lambda _conn, bundle_id: {
            "bundle_id": bundle_id,
            "payload": payload,
            "payload_sha256": payload_sha256,
        },
    )

    decisions_store = open_decisions_store(base_path=tmp_path / "decisions.duckdb")
    paper_orders_store = open_paper_orders_store(base_path=tmp_path / "paper_orders.duckdb")
    relay_root = tmp_path / "relay"
    exported = medallion_decision_context_relay.publish_pending(
        object(),
        relay_root=relay_root,
    )
    assert exported[0]["status"] == "EXPORTED"
    received = medallion_decision_context_relay.consume_pending(
        decisions_store.conn,
        relay_root=relay_root,
    )
    assert received[0]["receipt_status"] == "WRITTEN"

    decision_time = datetime.now(UTC) + timedelta(seconds=1)
    cache = MedallionDecisionContextCache(
        relay_root=relay_root,
        max_age_seconds=120,
    )
    assert cache.refresh(as_of=decision_time) == 1

    def legacy_reader_must_not_be_constructed(*_args, **_kwargs):
        pytest.fail("context-only paper consumer constructed a legacy feature reader")

    monkeypatch.setattr(decision_loop_module, "FeatureStore", legacy_reader_must_not_be_constructed)
    monkeypatch.setattr(decision_loop_module, "SpotFeatureService", legacy_reader_must_not_be_constructed)
    monkeypatch.setattr(
        decision_loop_module,
        "FeatureAvailabilityChecker",
        legacy_reader_must_not_be_constructed,
    )

    broker = PaperBroker()
    submit = Mock()
    monkeypatch.setattr(broker, "submit", submit)
    settings = get_settings()
    settings.safety.trading_enabled = False
    loop = DecisionLoop(
        store=None,
        provider=None,
        broker=broker,
        run_id="context-only-acceptance",
        settings=settings,
        decisions_store=decisions_store,
        paper_orders_store=paper_orders_store,
        decision_context_provider=lambda symbol, as_of: cache.get(symbol, as_of),
        context_only_mode=True,
        kill_switch=KillSwitch(tmp_path / "kill_switch.json"),
    )

    try:
        assert loop.feature_store is None
        assert loop.feature_service is None
        assert loop.availability_checker is None
        assert isinstance(loop.broker, PaperBroker)
        assert settings.safety.trading_enabled is False
        result = loop.run_once(as_of=decision_time)

        assert result["status"] == "decision_context_not_eligible"
        assert result["legacy_analytics_read"] is False
        submit.assert_not_called()
        assert paper_orders_store.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0

        audit_row = decisions_store.conn.execute(
            """
            SELECT payload
            FROM decisions
            WHERE run_id = ? AND decision_type = 'decision_context_entry_gate'
            """,
            ["context-only-acceptance"],
        ).fetchone()
        assert audit_row is not None
        audit = json.loads(audit_row[0])
        assert audit["bundle_id"] == bundle_id
        assert audit["payload_sha256"] == payload_sha256
        assert audit["publication_seq"] == 7
        assert audit["decision_eligibility_asserted"] is False
        assert audit["execution_authorized"] is False
        assert audit["legacy_analytics_read"] is False
        assert audit["policy_snapshot_id"] == "policy-snapshot-1"
        assert set(audit["member_pins"]) == set(members)
        assert set(audit["evaluation_pins"]) == set(members)
        assert audit["evaluation_pins"]["option_chain"]["evaluation_id"] == (
            "option_chain-evaluation"
        )
    finally:
        decisions_store.close()
        paper_orders_store.close()

def test_context_only_paper_consumer_blocks_open_positions_without_gold_context(
    tmp_path,
    monkeypatch,
) -> None:
    decisions_store = open_decisions_store(base_path=tmp_path / "decisions.duckdb")
    paper_orders_store = open_paper_orders_store(base_path=tmp_path / "paper_orders.duckdb")
    broker = PaperBroker()
    submit = Mock()
    monkeypatch.setattr(broker, "submit", submit)
    settings = get_settings()
    loop = DecisionLoop(
        store=None,
        provider=None,
        broker=broker,
        run_id="context-only-position-block",
        settings=settings,
        decisions_store=decisions_store,
        paper_orders_store=paper_orders_store,
        decision_context_provider=lambda _symbol, _as_of: None,
        context_only_mode=True,
        kill_switch=KillSwitch(tmp_path / "kill_switch.json"),
    )
    monkeypatch.setattr(
        loop.positions,
        "get_open_strategy_positions",
        lambda: [SimpleNamespace(strategy_position_id="open-position", underlying="NIFTY")],
    )

    try:
        result = loop.run_once(as_of=datetime.now(UTC))
        assert result["status"] == "decision_context_unavailable"
        assert result["reason"] == "receipt_confirmed_fresh_context_unavailable"
        assert result["legacy_analytics_read"] is False
        submit.assert_not_called()
        event = decisions_store.conn.execute(
            """
            SELECT payload
            FROM decisions
            WHERE run_id = ? AND decision_type = 'decision_context_position_monitoring_blocked'
            """,
            ["context-only-position-block"],
        ).fetchone()
        assert event is not None
        audit = json.loads(event[0])
        assert audit["legacy_analytics_read"] is False
        assert audit["decision_eligibility_asserted"] is False
        assert audit["execution_authorized"] is False
    finally:
        decisions_store.close()
        paper_orders_store.close()




def test_context_only_decision_loop_audits_live_event_batch_without_granting_eligibility(
    tmp_path,
) -> None:
    from nse_quant.market_data.decision_event_transport import MarketEventEnvelope

    decisions_store = open_decisions_store(base_path=tmp_path / "decisions.duckdb")
    paper_orders_store = open_paper_orders_store(base_path=tmp_path / "paper_orders.duckdb")
    settings = get_settings()
    loop = DecisionLoop(
        store=None,
        provider=None,
        broker=PaperBroker(),
        run_id="event-driven-context-only",
        settings=settings,
        decisions_store=decisions_store,
        paper_orders_store=paper_orders_store,
        decision_context_provider=lambda _symbol, _as_of: None,
        context_only_mode=True,
        kill_switch=KillSwitch(tmp_path / "kill_switch.json"),
    )
    decision_time = datetime.now(UTC)
    first = MarketEventEnvelope.build(
        session_id="paper-event-session",
        sequence=1,
        instrument_token=256265,
        received_at=decision_time - timedelta(milliseconds=20),
        normalized_tick={"ltp": 25000.0, "event_kind": "spot", "underlying": "NIFTY"},
    )
    second = MarketEventEnvelope.build(
        session_id="paper-event-session",
        sequence=2,
        instrument_token=256265,
        received_at=decision_time - timedelta(milliseconds=10),
        normalized_tick={"ltp": 25001.0, "event_kind": "spot", "underlying": "NIFTY"},
    )

    try:
        result = loop.run_once(
            as_of=decision_time,
            market_events=[first, second],
            market_event_state={256265: second},
        )
        assert result["status"] == "decision_context_unavailable"
        assert result["market_event_batch"]["status"] == "APPLIED_TO_HOT_STATE"
        assert result["market_event_batch"]["event_count"] == 2
        assert result["market_event_batch"]["first_sequence"] == 1
        assert result["market_event_batch"]["last_sequence"] == 2
        assert result["market_event_batch"]["hot_state_instrument_count"] == 1
        assert result["legacy_analytics_read"] is False
        audit_row = decisions_store.conn.execute(
            """
            SELECT payload
            FROM decisions
            WHERE run_id = ? AND decision_type = 'decision_market_event_batch'
            """,
            ["event-driven-context-only"],
        ).fetchone()
        assert audit_row is not None
        audit = json.loads(audit_row[0])
        assert audit["decision_trigger"] == "live_market_event"
        assert audit["decision_eligibility_asserted"] is False
        assert audit["execution_authorized"] is False
        assert audit["legacy_analytics_read"] is False
        assert paper_orders_store.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0

        future_event = MarketEventEnvelope.build(
            session_id="future-event-session",
            sequence=1,
            instrument_token=256265,
            received_at=decision_time + timedelta(seconds=1),
            normalized_tick={"ltp": 25002.0, "event_kind": "spot", "underlying": "NIFTY"},
        )
        rejected = loop.run_once(
            as_of=decision_time,
            market_events=[future_event],
            market_event_state={256265: future_event},
        )
        assert rejected["status"] == "decision_event_batch_rejected"
        assert rejected["market_event_batch"]["reason"] == "event_batch_stale_or_future"

        option_only_event = MarketEventEnvelope.build(
            session_id="option-only-session",
            sequence=1,
            instrument_token=123456,
            received_at=decision_time - timedelta(milliseconds=5),
            normalized_tick={
                "ltp": 100.0,
                "event_kind": "option",
                "underlying": "NIFTY",
            },
        )
        blocked = loop.run_once(
            as_of=decision_time,
            market_events=[option_only_event],
            market_event_state={123456: option_only_event},
        )
        assert blocked["status"] == "decision_event_spot_state_unavailable"
        assert blocked["market_event_batch"]["reason"] == "live_spot_hot_state_unavailable"
    finally:
        decisions_store.close()
        paper_orders_store.close()

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.strategy import decision_loop as decision_loop_module
from nse_quant.strategy.decision_loop import DecisionLoop, _build_decision_context_audit
from nse_quant.strategy.medallion_context_adapter import (
    MedallionStrategyContextRejected,
    adapt_medallion_decision_context,
    build_chain_snapshot_from_medallion_context,
    build_chain_snapshots_from_medallion_context,
    build_market_features_from_medallion_context,
)
from scripts.run_paper_loop import read_received_decision_context


def _record(
    *,
    symbol: str = "NIFTY",
    market_as_of: datetime | None = None,
    knowledge_cutoff: datetime | None = None,
) -> dict[str, Any]:
    market = market_as_of or datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    knowledge = knowledge_cutoff or market
    payload = {
        "symbol": symbol,
        "market_as_of": market.isoformat(),
        "knowledge_cutoff": knowledge.isoformat(),
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
    }
    return {
        "event_id": "a" * 64,
        "bundle_id": "a" * 64,
        "symbol": symbol,
        "payload_sha256": "b" * 64,
        "payload": payload,
        "decision_eligibility_asserted": False,
    }


def _read(
    monkeypatch: pytest.MonkeyPatch,
    records: list[dict[str, Any]],
    *,
    as_of: datetime,
    max_age_seconds: float = 60,
) -> dict[str, Any] | None:
    monkeypatch.setattr(
        medallion_decision_context_relay,
        "read_received_contexts",
        lambda *, relay_root, limit: records,
    )
    return read_received_decision_context(
        relay_root=Path("unused-relay-root"),
        symbol="NIFTY",
        as_of=as_of,
        max_age_seconds=max_age_seconds,
    )


def test_live_reader_returns_only_matching_receipt_confirmed_point_in_time_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    as_of = datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC)
    valid = _record()
    result = _read(
        monkeypatch,
        [
            _record(symbol="BANKNIFTY"),
            _record(market_as_of=as_of + timedelta(seconds=1)),
            _record(knowledge_cutoff=as_of + timedelta(seconds=1)),
            _record(market_as_of=as_of - timedelta(minutes=2)),
            valid,
        ],
        as_of=as_of,
    )
    assert result == valid


def test_live_reader_rejects_stale_context(monkeypatch: pytest.MonkeyPatch) -> None:
    as_of = datetime(2026, 12, 2, 8, 2, tzinfo=UTC)
    stale = _record()
    assert _read(monkeypatch, [stale], as_of=as_of, max_age_seconds=60) is None


def test_live_reader_requires_aware_decision_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="timezone_aware"):
        _read(
            monkeypatch,
            [],
            as_of=datetime(2026, 12, 2, 8, 0),
        )


def test_live_reader_requires_positive_freshness_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="must_be_positive"):
        _read(
            monkeypatch,
            [],
            as_of=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
            max_age_seconds=0,
        )


def test_live_context_gate_runs_before_legacy_analytics_when_no_positions() -> None:
    loop: Any = DecisionLoop.__new__(DecisionLoop)
    events: list[dict[str, Any]] = []
    loop.settings = SimpleNamespace(market_data=SimpleNamespace(default_symbol="NIFTY"))
    loop.kill_switch = SimpleNamespace(is_active=lambda: False)
    loop.positions = SimpleNamespace(get_open_strategy_positions=lambda: [])
    loop.decisions = SimpleNamespace(
        save_system_event=lambda **kwargs: events.append(kwargs),
    )
    loop.run_id = "test-run"
    loop.decision_context_provider = lambda _symbol, _as_of: _record()

    result = loop.run_once(as_of=datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC))

    assert result["status"] == "decision_context_not_eligible"
    assert result["legacy_analytics_read"] is False
    assert len(events) == 1
    assert events[0]["event_type"] == "decision_context_entry_gate"
    assert events[0]["payload"]["legacy_analytics_read"] is False


def test_decision_audit_persists_exact_gold_evaluation_and_policy_pins() -> None:
    record = {
        "bundle_id": "a" * 64,
        "payload_sha256": "b" * 64,
        "publication_seq": 7,
        "symbol": "NIFTY",
        "payload": {
            "symbol": "NIFTY",
            "market_as_of": "2026-12-02T08:00:00+00:00",
            "knowledge_cutoff": "2026-12-02T08:00:01+00:00",
            "feature_set_version": "decision-features@1",
            "member_manifest_sha256": "c" * 64,
            "members": {
                "spot_features": {
                    "build_id": "d" * 64,
                    "version": "spot@1",
                    "payload_sha256": "e" * 64,
                    "source_manifest_sha256": "f" * 64,
                    "job_id": "spot-job",
                    "source_pins": {"silver_revision": "silver-1"},
                    "payload": {"large": "payload-not-copied"},
                },
            },
            "evidence": {
                "registry_version": "evidence-registry@1",
                "policy_snapshot_id": "1" * 64,
                "policy_snapshot_sha256": "2" * 64,
                "policy_snapshot": {
                    "strategy_id": "iron_condor_monitor",
                    "strategy_version_id": "3" * 64,
                    "policy_id": "paper-policy",
                    "policy_version": "1.0.0",
                },
                "evaluations": {
                    "spot_features": {
                        "evaluation_id": "4" * 64,
                        "evaluation_sha256": "5" * 64,
                        "source_build_id": "d" * 64,
                        "source_payload_sha256": "e" * 64,
                        "role": "required",
                    },
                },
            },
        },
    }

    audit = _build_decision_context_audit(
        record,
        status="decision_context_not_eligible",
        reason="policy_not_approved",
        legacy_analytics_read=False,
    )

    assert audit["bundle_id"] == "a" * 64
    assert audit["member_pins"]["spot_features"]["build_id"] == "d" * 64
    assert audit["evaluation_pins"]["spot_features"]["evaluation_id"] == "4" * 64
    assert audit["policy_snapshot_id"] == "1" * 64
    assert audit["strategy_version_id"] == "3" * 64
    assert audit["legacy_analytics_read"] is False
    assert "payload" not in audit["member_pins"]["spot_features"]


def _strategy_context_document() -> dict[str, Any]:
    families = {
        "spot_features": {
            "version": "spot-features@1",
            "instrument": "NSE:NIFTY",
            "features": {"close": 24000.0, "realized_volatility_21d_annualized": 0.16},
            "decision_eligibility_asserted": False,
        },
        "multi_timeframe": {
            "version": "multi-timeframe@1",
            "instrument": "NSE:NIFTY",
            "timeframes_features": {"15m": {"trend": "UP"}, "1h": {"trend": "FLAT"}},
            "decision_eligibility_asserted": False,
        },
        "har_rv": {
            "version": "har-rv@2",
            "instrument": "NSE:NIFTY",
            "daily_rv": {"annualized_realized_volatility_21d": 0.12},
            "har_rv_forecast": {
                "forecast_annualized_volatility": 0.14,
                "diagnostic_only": True,
                "gate_eligible": False,
            },
            "decision_eligibility_asserted": False,
        },
        "vrp": {
            "version": "vrp@1",
            "underlying": "NIFTY",
            "gate": {
                "available": True,
                "passed": True,
                "variance_risk_premium": 0.01,
                "reasons": [],
            },
            "decision_eligibility_asserted": False,
        },
        "institutional_regime": {
            "version": "institutional-regime@1",
            "underlying": "NIFTY",
            "result": {"available": True, "regime_label": "TRENDING_BULL"},
            "decision_eligibility_asserted": False,
        },
        "option_chain": {
            "version": "option_chain_features@2",
            "bronze_pins": {"snapshot_id": "c" * 64},
            "feature": {
                "version": "option_chain_features@2",
                "underlying": "NIFTY",
                "expiry": "2026-12-10",
                "ts": "2026-12-02T08:00:00+00:00",
                "spot": 24100.0,
                "atm_iv": 0.18,
                "pcr": 0.92,
                "call_oi": 100000,
                "put_oi": 92000,
                "expected_move": 0.012,
                "observation_count": 40,
                "quality_status": "VALID",
            },
            "decision_eligibility_asserted": False,
        },
    }
    return {
        "version": "medallion-decision-context@1",
        "symbol": "NIFTY",
        "market_as_of": "2026-12-02T08:00:00+00:00",
        "knowledge_cutoff": "2026-12-02T08:00:02+00:00",
        "feature_set_version": "decision-features@1",
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
        "members": {
            family: {
                "build_id": str(index + 1) * 64,
                "payload_sha256": f"{index + 11:064x}",
                "source_manifest_sha256": f"{index + 21:064x}",
                "job_id": f"{family}-job",
                "version": payload["version"],
                "decision_eligibility_asserted": False,
                "payload": payload,
            }
            for index, (family, payload) in enumerate(families.items())
        },
        "evidence": {
            "registry_version": "evidence-registry@1",
            "policy_snapshot_id": "a" * 64,
            "policy_snapshot_sha256": "b" * 64,
            "evaluations": {
                family: {
                    "evaluation_id": f"{index + 31:064x}",
                    "evaluation_sha256": f"{index + 41:064x}",
                    "source_build_id": str(index + 1) * 64,
                    "source_payload_sha256": f"{index + 11:064x}",
                    "role": "observation",
                }
                for index, family in enumerate(families)
            },
            "policy_snapshot": {
                "family_roles": {
                    family: "observation" for family in families
                }
            },
        },
    }



def _cohort_strategy_context_document() -> dict[str, Any]:
    document = _strategy_context_document()
    market_ts = "2026-12-02T08:00:00+00:00"
    expiries = []
    for expiry_index, expiry in enumerate(("2026-12-10", "2026-12-17")):
        tokens = 1000 + expiry_index * 10
        marks = []
        for offset, option_type in enumerate(("CE", "PE")):
            marks.append(
                {
                    "ts": market_ts,
                    "underlying": "NIFTY",
                    "expiry": expiry,
                    "strike": 24100.0,
                    "option_type": option_type,
                    "tradingsymbol": f"NIFTY{expiry.replace('-', '')}24100{option_type}",
                    "instrument_token": tokens + offset,
                    "lot_size": 25,
                    "spot": 24100.0,
                    "ltp": 120.0 if option_type == "CE" else 110.0,
                    "bid": 119.5,
                    "ask": 120.5,
                    "volume": 1000,
                    "oi": 5000,
                    "iv": 0.18 + expiry_index * 0.01,
                    "delta": 0.5,
                    "gamma": 0.01,
                    "vega": 0.1,
                    "theta": -0.02,
                    "quote_status": "OK",
                    "quality_status": "VALID",
                }
            )
        expiries.append(
            {
                "expiry": expiry,
                "feature_ts": market_ts,
                "source": {
                    "build_id": str(expiry_index + 1) * 64,
                    "bronze_pins": {"snapshot_id": f"snapshot-{expiry}"},
                },
                "feature": {
                    "spot": 24100.0,
                    "atm_strike": 24100.0,
                    "atm_iv": 0.18 + expiry_index * 0.01,
                    "pcr": 0.92,
                    "call_oi": 100000,
                    "put_oi": 92000,
                    "total_volume": 2000,
                    "straddle": 230.0,
                    "expected_move": 0.012 + expiry_index * 0.001,
                    "observation_count": 2,
                    "quality_status": "VALID",
                },
                "quote_marks": marks,
            }
        )
    cohort_payload = {
        "version": "option_chain_cohort@1",
        "underlying": "NIFTY",
        "market_as_of": market_ts,
        "knowledge_cutoff": "2026-12-02T08:00:02+00:00",
        "expiry_count": 2,
        "quote_mark_count": 4,
        "quote_marks_complete": True,
        "decision_eligibility_asserted": False,
        "expiries": expiries,
    }
    member = document["members"]["option_chain"]
    member.update(
        {
            "build_id": "f" * 64,
            "version": "option_chain_cohort@1",
            "payload_sha256": "a" * 64,
            "source_manifest_sha256": "b" * 64,
            "job_id": "option-chain-cohort:" + "f" * 64,
            "payload": cohort_payload,
        }
    )
    evaluation = document["evidence"]["evaluations"]["option_chain"]
    evaluation["source_build_id"] = "f" * 64
    evaluation["source_payload_sha256"] = "a" * 64
    return document


def test_gold_option_chain_cohort_projects_all_expiries_as_exact_snapshots() -> None:
    document = _cohort_strategy_context_document()

    projection = adapt_medallion_decision_context(document)
    snapshots = build_chain_snapshots_from_medallion_context(document)
    near_features = build_market_features_from_medallion_context(
        document,
        expiry=date(2026, 12, 10),
    )
    far_features = build_market_features_from_medallion_context(
        document,
        expiry=date(2026, 12, 17),
    )

    assert projection["option_chain"]["expiry_count"] == 2
    assert projection["option_chain"]["quote_mark_count"] == 4
    assert projection["option_chain"]["quote_marks_available"] is True
    assert [snapshot.expiry.isoformat() for snapshot in snapshots] == [
        "2026-12-10",
        "2026-12-17",
    ]
    assert [len(snapshot.quotes) for snapshot in snapshots] == [2, 2]
    assert [snapshot.acquisition_id for snapshot in snapshots] == [
        "snapshot-2026-12-10",
        "snapshot-2026-12-17",
    ]
    assert near_features.atm_iv == pytest.approx(0.18)
    assert far_features.atm_iv == pytest.approx(0.19)


def test_gold_option_chain_cohort_rejects_duplicate_or_incomplete_expiry_marks() -> None:
    duplicate = _cohort_strategy_context_document()
    expiries = duplicate["members"]["option_chain"]["payload"]["expiries"]
    expiries[1]["expiry"] = expiries[0]["expiry"]
    with pytest.raises(
        MedallionStrategyContextRejected,
        match="STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRY_INVALID",
    ):
        adapt_medallion_decision_context(duplicate)

    incomplete = _cohort_strategy_context_document()
    incomplete["members"]["option_chain"]["payload"]["expiries"][1]["quote_marks"].pop()
    with pytest.raises(
        MedallionStrategyContextRejected,
        match="STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRY_INVALID",
    ):
        adapt_medallion_decision_context(incomplete)


def test_gold_strategy_adapter_projects_all_six_families_without_authority() -> None:
    adapted = adapt_medallion_decision_context(_strategy_context_document())

    assert adapted["market_features"]["spot"] == 24100.0
    assert adapted["market_features"]["atm_iv"] == 0.18
    assert adapted["multi_timeframe"]["15m"]["trend"] == "UP"
    assert adapted["har_rv"]["diagnostic_only"] is True
    assert adapted["vrp"]["passed"] is True
    assert adapted["institutional_regime"]["regime_label"] == "TRENDING_BULL"
    assert adapted["decision_eligibility_asserted"] is False
    assert adapted["execution_ready"] is False
    assert "gold_option_chain_has_no_leg_level_quote_marks" in adapted["unsupported_reasons"]


def test_gold_strategy_adapter_rejects_member_eligibility_escalation() -> None:
    document = _strategy_context_document()
    document["members"]["vrp"]["decision_eligibility_asserted"] = True

    with pytest.raises(
        MedallionStrategyContextRejected,
        match="VRP_ELIGIBILITY_INVALID",
    ):
        adapt_medallion_decision_context(document)



def test_gold_quote_marks_build_exact_typed_chain_snapshot() -> None:
    document = _strategy_context_document()
    option_feature = document["members"]["option_chain"]["payload"]["feature"]
    mark_template = {
        "ts": "2026-12-02T08:00:00+00:00",
        "underlying": "NIFTY",
        "expiry": "2026-12-10",
        "strike": 24100.0,
        "tradingsymbol": "NIFTY26121024100CE",
        "lot_size": 25,
        "spot": 24100.0,
        "ltp": 120.0,
        "bid": 119.5,
        "ask": 120.5,
        "volume": 1000,
        "oi": 5000,
        "iv": 0.18,
        "delta": 0.5,
        "gamma": 0.01,
        "vega": 0.1,
        "theta": -2.0,
        "quote_status": "VALID",
        "quality_status": "VALID",
    }
    option_feature["quote_marks"] = [
        {
            **mark_template,
            "option_type": "CE",
            "instrument_token": 9001,
        },
        {
            **mark_template,
            "option_type": "PE",
            "instrument_token": 9002,
            "strike": 24000.0,
            "tradingsymbol": "NIFTY26121024000PE",
        },
    ]
    option_feature["observation_count"] = 2
    option_feature["quote_marks_complete"] = True

    snapshot = build_chain_snapshot_from_medallion_context(document)

    assert snapshot.underlying == "NIFTY"
    assert snapshot.expiry.isoformat() == "2026-12-10"
    assert len(snapshot.quotes) == 2
    assert snapshot.quotes[0].instrument.instrument_token == 9001
    assert snapshot.quotes[0].exchange_ts == snapshot.ts



def test_gold_metrics_build_canonical_market_features_without_legacy_reads() -> None:
    features = build_market_features_from_medallion_context(_strategy_context_document())

    assert features.underlying == "NIFTY"
    assert features.spot == 24100.0
    assert features.atm_iv == 0.18
    assert features.realized_vol == 0.12
    assert features.expected_move_points == pytest.approx(289.2)
    assert features.diagnostics["decision_eligibility_asserted"] is False



def test_open_positions_use_fresh_gold_quote_marks_before_legacy_analytics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[dict[str, Any]] = []
    position = SimpleNamespace(
        strategy_position_id="position-1",
        underlying="NIFTY",
        expiry=date(2026, 12, 10),
    )
    second_position = SimpleNamespace(
        strategy_position_id="position-2",
        underlying="NIFTY",
        expiry=date(2026, 12, 17),
    )
    leg = SimpleNamespace(
        instrument=SimpleNamespace(
            option_type=SimpleNamespace(value="CE"),
            strike=24100.0,
            expiry=date(2026, 12, 10),
        )
    )
    second_leg = SimpleNamespace(
        instrument=SimpleNamespace(
            option_type=SimpleNamespace(value="CE"),
            strike=24100.0,
            expiry=date(2026, 12, 17),
        )
    )
    quote = SimpleNamespace(
        instrument=SimpleNamespace(
            option_type=SimpleNamespace(value="CE"),
            strike=24100.0,
        )
    )
    snapshot = SimpleNamespace(
        ts=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
        expiry=date(2026, 12, 10),
        quotes=[quote],
    )
    second_snapshot = SimpleNamespace(
        ts=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
        expiry=date(2026, 12, 17),
        quotes=[quote],
    )
    loop: Any = DecisionLoop.__new__(DecisionLoop)
    loop.settings = SimpleNamespace(market_data=SimpleNamespace(default_symbol="NIFTY"))
    loop.kill_switch = SimpleNamespace(is_active=lambda: False)
    loop.positions = SimpleNamespace(
        get_open_strategy_positions=lambda: [position, second_position],
        get_leg_positions=lambda position_id: (
            [leg] if position_id == "position-1" else [second_leg]
        ),
    )
    loop.decision_context_provider = lambda _symbol, _as_of: {
        "bundle_id": "a" * 64,
        "payload_sha256": "b" * 64,
        "publication_seq": 3,
        "decision_eligibility_asserted": False,
        "payload": _strategy_context_document(),
    }
    loop.quality_checker = SimpleNamespace(
        assess=lambda _snapshot, now: SimpleNamespace(is_usable=True)
    )
    loop.decisions = SimpleNamespace(
        save_system_event=lambda **kwargs: events.append(kwargs),
    )
    loop.run_id = "test-run"
    loop.context_only_mode = True
    monitor_calls: list[dict[str, Any]] = []

    def monitor(**kwargs: Any) -> tuple[list[dict[str, Any]], int]:
        monitor_calls.append(kwargs)
        grouped = kwargs["strategy_positions"]
        return ([{"status": "open", "position": grouped[0].strategy_position_id}], 0)

    monkeypatch.setattr(loop, "_monitor_open_positions", monitor)
    monkeypatch.setattr(
        decision_loop_module,
        "build_chain_snapshots_from_medallion_context",
        lambda _document: [snapshot, second_snapshot],
    )
    monkeypatch.setattr(
        decision_loop_module,
        "build_market_features_from_medallion_context",
        lambda _document, **_kwargs: object(),
    )

    result = loop.run_once(as_of=datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC))

    assert result["status"] == "monitoring_open_positions_gold_context"
    assert result["legacy_analytics_read"] is False
    assert result["position_outcomes"] == [
        {"status": "open", "position": "position-1"},
        {"status": "open", "position": "position-2"},
    ]
    assert [
        [position.strategy_position_id for position in call["strategy_positions"]]
        for call in monitor_calls
    ] == [["position-1"], ["position-2"]]
    assert events[0]["event_type"] == "decision_context_position_monitoring"


def test_context_only_mode_blocks_legacy_fallback_when_open_position_gold_is_missing() -> None:
    events: list[dict[str, Any]] = []
    position = SimpleNamespace(strategy_position_id="position-1")
    loop: Any = DecisionLoop.__new__(DecisionLoop)
    loop.settings = SimpleNamespace(market_data=SimpleNamespace(default_symbol="NIFTY"))
    loop.kill_switch = SimpleNamespace(is_active=lambda: False)
    loop.positions = SimpleNamespace(get_open_strategy_positions=lambda: [position])
    loop.decision_context_provider = lambda _symbol, _as_of: None
    loop.context_only_mode = True
    loop.decisions = SimpleNamespace(save_system_event=lambda **kwargs: events.append(kwargs))
    loop.run_id = "test-run"

    result = loop.run_once(as_of=datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC))

    assert result["status"] == "decision_context_unavailable"
    assert result["open_positions"] == 1
    assert result["legacy_analytics_read"] is False
    assert events[0]["event_type"] == "decision_context_position_monitoring_blocked"


def test_context_only_mode_blocks_position_exit_when_gold_leg_quotes_are_missing() -> None:
    events: list[dict[str, Any]] = []
    position = SimpleNamespace(strategy_position_id="position-1")
    loop: Any = DecisionLoop.__new__(DecisionLoop)
    loop.settings = SimpleNamespace(market_data=SimpleNamespace(default_symbol="NIFTY"))
    loop.kill_switch = SimpleNamespace(is_active=lambda: False)
    loop.positions = SimpleNamespace(get_open_strategy_positions=lambda: [position])
    loop.decision_context_provider = lambda _symbol, _as_of: {
        "bundle_id": "a" * 64,
        "payload_sha256": "b" * 64,
        "publication_seq": 3,
        "decision_eligibility_asserted": False,
        "payload": _strategy_context_document(),
    }
    loop.context_only_mode = True
    loop.decisions = SimpleNamespace(save_system_event=lambda **kwargs: events.append(kwargs))
    loop.run_id = "test-run"

    result = loop.run_once(as_of=datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC))

    assert result["status"] == "gold_context_position_monitoring_unavailable"
    assert result["legacy_analytics_read"] is False
    assert events[0]["event_type"] == "decision_context_position_monitoring_blocked"

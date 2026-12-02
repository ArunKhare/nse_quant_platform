from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from nse_quant.data_platform import medallion_decision_context_relay
from scripts.run_paper_loop import read_received_decision_context
from nse_quant.strategy.decision_loop import DecisionLoop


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
    loop = DecisionLoop.__new__(DecisionLoop)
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

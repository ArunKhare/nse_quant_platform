from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.data_platform.medallion_decision_context_cache import MedallionDecisionContextCache


def _record(
    *,
    sequence: int = 1,
    market_as_of: datetime | None = None,
    knowledge_cutoff: datetime | None = None,
    symbol: str = "NIFTY",
) -> dict[str, Any]:
    market = market_as_of or datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    knowledge = knowledge_cutoff or market
    return {
        "event_id": f"{sequence:064x}",
        "bundle_id": f"{sequence:064x}",
        "symbol": symbol,
        "publication_seq": sequence,
        "payload_sha256": "a" * 64,
        "received_at": market.isoformat(),
        "decision_eligibility_asserted": False,
        "payload": {
            "symbol": symbol,
            "market_as_of": market.isoformat(),
            "knowledge_cutoff": knowledge.isoformat(),
            "publication_asserted": True,
            "decision_eligibility_asserted": False,
            "members": {
                family: {}
                for family in (
                    "spot_features",
                    "multi_timeframe",
                    "har_rv",
                    "vrp",
                    "institutional_regime",
                    "option_chain",
                )
            },
        },
    }


def _cache(monkeypatch: pytest.MonkeyPatch, records: list[dict[str, Any]]) -> MedallionDecisionContextCache:
    monkeypatch.setattr(
        medallion_decision_context_relay,
        "read_received_contexts",
        lambda *, relay_root, limit: records,
    )
    return MedallionDecisionContextCache(
        relay_root=Path("unused"),
        max_age_seconds=60,
    )


def test_cache_refreshes_latest_sequence_and_serves_fresh_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC)
    cache = _cache(
        monkeypatch,
        [
            _record(sequence=1),
            _record(sequence=3, market_as_of=now - timedelta(seconds=5)),
            _record(sequence=2),
            _record(sequence=4, symbol="BANKNIFTY"),
        ],
    )

    assert cache.refresh() == 2
    record = cache.get("NIFTY", now)
    assert record is not None
    assert record["publication_seq"] == 3
    assert cache.get("BANKNIFTY", now) is not None
    assert cache.diagnostics()["read_mode"] == "in_memory"
    assert cache.diagnostics()["decision_eligibility_granted"] is False


def test_cache_rejects_stale_future_and_naive_context_clocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 2, 8, 2, tzinfo=UTC)
    stale = _record(sequence=1)
    future = _record(sequence=2, market_as_of=now + timedelta(seconds=1))
    naive = _record(sequence=3)
    naive["payload"]["market_as_of"] = "2026-12-02T08:00:00"
    cache = _cache(monkeypatch, [stale, future, naive])

    cache.refresh()

    assert cache.get("NIFTY", now) is None


def test_cache_rejects_context_that_claims_decision_eligibility(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = _record()
    record["payload"]["decision_eligibility_asserted"] = True
    cache = _cache(monkeypatch, [record])

    assert cache.refresh() == 0
    assert cache.get("NIFTY", datetime(2026, 12, 2, 8, 0, tzinfo=UTC)) is None


def test_cache_requires_timezone_aware_decision_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache = _cache(monkeypatch, [])
    with pytest.raises(ValueError, match="timezone_aware"):
        cache.get("NIFTY", datetime(2026, 12, 2, 8, 0))


def test_cache_rejects_receipt_created_after_decision_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC)
    record = _record(sequence=1)
    record["received_at"] = (now + timedelta(seconds=1)).isoformat()
    cache = _cache(monkeypatch, [record])

    cache.refresh()

    assert cache.get("NIFTY", now) is None


def test_context_cache_evicts_oldest_symbol_at_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 2, 8, 0, 30, tzinfo=UTC)
    records = [
        _record(sequence=1, symbol="NIFTY"),
        _record(sequence=2, symbol="BANKNIFTY"),
    ]
    monkeypatch.setattr(
        medallion_decision_context_relay,
        "read_received_contexts",
        lambda *, relay_root, limit: records,
    )
    cache = MedallionDecisionContextCache(
        relay_root=Path("unused"),
        max_age_seconds=60,
        max_entries=1,
    )
    assert cache.refresh() == 2
    assert cache.diagnostics()["cache_capacity"] == 1
    assert cache.diagnostics()["cache_evictions"] == 1
    assert cache.get("NIFTY", now) is None
    assert cache.get("BANKNIFTY", now) is not None


def test_context_cache_evicts_oldest_receipt_when_capacity_is_reached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    newer = _record(
        sequence=2,
        market_as_of=datetime(2026, 12, 2, 8, 1, tzinfo=UTC),
        symbol="BANKNIFTY",
    )
    older = _record(
        sequence=1,
        market_as_of=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
        symbol="NIFTY",
    )
    monkeypatch.setattr(
        medallion_decision_context_relay,
        "read_received_contexts",
        lambda *, relay_root, limit: [newer, older],
    )
    cache = MedallionDecisionContextCache(
        relay_root=Path("unused"),
        max_age_seconds=300,
        max_entries=1,
    )
    cache.refresh()
    now = datetime(2026, 12, 2, 8, 2, tzinfo=UTC)
    assert cache.get("NIFTY", now) is None
    assert cache.get("BANKNIFTY", now) is not None
    assert cache.diagnostics()["cache_evictions"] == 1


def test_relay_worker_consumes_and_refreshes_outside_caller_thread(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    from nse_quant.data_platform import medallion_decision_context_worker as worker_module

    class _Connection:
        def close(self) -> None:
            return None

    monkeypatch.setattr(worker_module.duckdb, "connect", lambda _path: _Connection())
    consumed = threading.Event()
    refreshed_after_receipt = threading.Event()
    caller = threading.current_thread()
    refresh_count = 0

    def consume(_conn: object, *, relay_root: Path, limit: int) -> list[dict[str, object]]:
        assert threading.current_thread() is not caller
        consumed.set()
        return [{"receipt_status": "WRITTEN"}]

    monkeypatch.setattr(worker_module.medallion_decision_context_relay, "consume_pending", consume)
    cache = MedallionDecisionContextCache(relay_root=Path("unused"), max_age_seconds=60)

    def refresh(*, as_of: datetime | None = None) -> int:
        nonlocal refresh_count
        refresh_count += 1
        if refresh_count >= 2:
            refreshed_after_receipt.set()
        return 0

    monkeypatch.setattr(cache, "refresh", refresh)
    worker = worker_module.MedallionDecisionContextRelayWorker(
        decisions_db_path=tmp_path / "decisions.duckdb",
        relay_root=tmp_path / "relay",
        cache=cache,
        poll_seconds=0.01,
    )
    worker.start()
    assert consumed.wait(2)
    assert refreshed_after_receipt.wait(2)
    worker.stop()
    assert worker.is_alive is False


def test_cache_evicts_stale_context_during_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime.now(UTC)
    record = _record(sequence=1, market_as_of=now)
    cache = _cache(monkeypatch, [record])
    cache.max_age_seconds = 60
    cache.refresh()
    assert cache.get("NIFTY", now + timedelta(seconds=120)) is None
    assert cache.diagnostics()["cached_symbols"] == []
    assert cache.diagnostics()["cache_evictions"] == 1

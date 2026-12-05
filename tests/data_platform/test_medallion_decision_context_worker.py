from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.data_platform.medallion_decision_context_worker import MedallionDecisionContextRelayWorker


class _Cache:
    def __init__(self) -> None:
        self.refresh_count = 0
        self.errors: list[Exception] = []
        self.refreshed_after_receipt = threading.Event()

    @property
    def has_refresh_error(self) -> bool:
        return bool(self.errors)

    def refresh(self, *, as_of: Any) -> None:
        self.refresh_count += 1
        if self.refresh_count >= 2:
            self.refreshed_after_receipt.set()

    def note_refresh_error(self, error: Exception) -> None:
        self.errors.append(error)


def test_relay_worker_wakes_on_cross_process_event_file(tmp_path: Path, monkeypatch: Any) -> None:
    import pytest

    pytest.importorskip("watchdog")
    relay_root = tmp_path / "relay"
    events_dir = relay_root / "events"
    events_dir.mkdir(parents=True)
    first_scan = threading.Event()
    event_received = threading.Event()
    calls = 0

    def consume_pending(
        _conn: Any,
        *,
        relay_root: Path,
        limit: int,
    ) -> list[dict[str, str]]:
        nonlocal calls
        calls += 1
        first_scan.set()
        if (relay_root / "events" / "published-event.json").exists():
            event_received.set()
            return [{"receipt_status": "WRITTEN"}]
        return []

    monkeypatch.setattr(medallion_decision_context_relay, "consume_pending", consume_pending)
    cache = _Cache()
    worker = MedallionDecisionContextRelayWorker(
        decisions_db_path=tmp_path / "decisions.duckdb",
        relay_root=relay_root,
        cache=cache,  # type: ignore[arg-type]
        poll_seconds=10.0,
        batch_limit=10,
        event_wakeup_enabled=True,
    )
    worker.start()
    try:
        assert first_scan.wait(timeout=3.0)
        temporary = events_dir / ".published-event.tmp"
        temporary.write_text("{}", encoding="utf-8")
        temporary.replace(events_dir / "published-event.json")
        assert event_received.wait(timeout=3.0)
        diagnostics = worker.diagnostics()
        assert diagnostics["event_watcher_active"] is True
        assert diagnostics["last_wakeup_source"] == "filesystem_event"
        assert diagnostics["decision_eligibility_granted"] is False
        assert cache.refreshed_after_receipt.wait(timeout=3.0)
    finally:
        worker.stop()
    assert not worker.is_alive
    assert calls >= 2


def test_relay_worker_retains_poll_fallback_when_watcher_unavailable(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    def unavailable(self: MedallionDecisionContextRelayWorker) -> None:
        raise OSError("watcher unavailable")

    monkeypatch.setattr(MedallionDecisionContextRelayWorker, "_start_event_watcher", unavailable)
    cache = _Cache()
    worker = MedallionDecisionContextRelayWorker(
        decisions_db_path=tmp_path / "decisions.duckdb",
        relay_root=tmp_path / "relay",
        cache=cache,  # type: ignore[arg-type]
        poll_seconds=0.02,
        batch_limit=10,
        event_wakeup_enabled=True,
    )
    worker.start()
    try:
        # Worker startup includes opening DuckDB before attempting the watcher.
        # Wait for the diagnostic state instead of assuming the thread is ready
        # after a fixed sleep (which is flaky on slower Windows runners).
        deadline = time.monotonic() + 3.0
        diagnostics = worker.diagnostics()
        while diagnostics["watcher_error"] is None and time.monotonic() < deadline:
            threading.Event().wait(0.01)
            diagnostics = worker.diagnostics()
        assert worker.is_alive
        assert diagnostics["event_watcher_active"] is False
        assert diagnostics["watcher_error"] is not None

        deadline = time.monotonic() + 3.0
        while diagnostics["fallback_poll_count"] < 1 and time.monotonic() < deadline:
            threading.Event().wait(0.01)
            diagnostics = worker.diagnostics()
        assert diagnostics["fallback_poll_count"] >= 1
        assert diagnostics["decision_eligibility_granted"] is False
    finally:
        worker.stop()
    assert not worker.is_alive

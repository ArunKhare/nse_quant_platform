from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from nse_quant.market_data.kite_stream import _stamp_snapshot_batch


def test_snapshot_batch_uses_one_timestamp_for_all_expiries() -> None:
    snapshots = [SimpleNamespace(ts=None), SimpleNamespace(ts=None)]
    captured_at = datetime(2026, 11, 28, 6, 0, tzinfo=UTC)

    _stamp_snapshot_batch(snapshots, captured_at)

    assert [snapshot.ts for snapshot in snapshots] == [captured_at, captured_at]


def test_snapshot_batch_timestamp_advances_between_capture_cycles() -> None:
    snapshots = [SimpleNamespace(ts=None), SimpleNamespace(ts=None)]
    first_capture = datetime(2026, 11, 28, 6, 0, tzinfo=UTC)
    second_capture = datetime(2026, 11, 28, 6, 0, 1, tzinfo=UTC)

    _stamp_snapshot_batch(snapshots, first_capture)
    _stamp_snapshot_batch(snapshots, second_capture)

    assert [snapshot.ts for snapshot in snapshots] == [second_capture, second_capture]


def test_capture_only_never_opens_operational_store(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    def fail_if_opened(**kwargs):
        raise AssertionError("capture-only must not open market_data.duckdb")

    monkeypatch.setattr(kite_stream, "open_market_data_store", fail_if_opened)

    assert kite_stream._open_operational_store(capture_only=True) is None


def test_legacy_operational_store_remains_explicit_opt_in(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    expected = object()
    calls = []

    def open_store(*, require_existing):
        calls.append(require_existing)
        return expected

    monkeypatch.setattr(kite_stream, "open_market_data_store", open_store)

    assert kite_stream._open_operational_store(capture_only=False) is expected
    assert calls == [True]

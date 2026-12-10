from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import scripts.export_daily_rv as export_daily_rv

import scripts.check_iv_capture as check_iv_capture
import scripts.export_replay as export_replay


class _Result:
    def __init__(self, *, frame=None, row=None) -> None:
        self.frame = frame
        self.row = row

    def fetchdf(self):
        return self.frame

    def fetchone(self):
        return self.row


class _Connection:
    def __init__(self, *, frame=None, row=None) -> None:
        self.frame = frame
        self.row = row

    def execute(self, *_args, **_kwargs):
        return _Result(frame=self.frame, row=self.row)


class _Store:
    def __init__(self, *, frame=None, row=None) -> None:
        self.conn = _Connection(frame=frame, row=row)
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_daily_rv_export_uses_named_read_only_market_store(monkeypatch, tmp_path: Path) -> None:
    trade_date = date(2026, 11, 27)
    store = _Store(
        frame=pd.DataFrame(
            [
                {
                    "underlying": "NIFTY",
                    "trade_date": trade_date,
                    "realized_volatility": 0.12,
                    "observation_count": 375,
                }
            ]
        )
    )
    calls: list[dict[str, object]] = []

    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        export_daily_rv,
        "open_market_data_store",
        open_store,
    )
    monkeypatch.setattr(
        "argparse.ArgumentParser.parse_args",
        lambda _self: SimpleNamespace(
            symbol="NIFTY",
            output=str(tmp_path / "daily_rv.csv"),
        ),
    )

    assert export_daily_rv.main() == 0
    assert calls == [{"read_only": True}]
    assert store.closed
    assert (tmp_path / "daily_rv.csv").is_file()


def test_iv_capture_check_uses_named_read_only_market_store(monkeypatch) -> None:
    store = _Store(row=(1,))
    calls: list[dict[str, object]] = []
    notifications: list[str] = []

    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        check_iv_capture,
        "open_market_data_store",
        open_store,
    )
    monkeypatch.setattr(check_iv_capture, "date", SimpleNamespace(today=lambda: date(2026, 11, 27)))
    monkeypatch.setattr(
        check_iv_capture,
        "Notifier",
        lambda: SimpleNamespace(send=notifications.append),
    )

    assert check_iv_capture.main() == 0
    assert calls == [{"read_only": True}]
    assert store.closed
    assert notifications == []


def test_replay_export_uses_named_read_only_market_store(monkeypatch) -> None:
    store = _Store()
    calls: list[dict[str, object]] = []
    exporter_stores: list[object] = []

    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        export_replay,
        "open_market_data_store",
        open_store,
    )

    class _Exporter:
        def __init__(self, received_store) -> None:
            exporter_stores.append(received_store)

        def export_recent_snapshots(self, **_kwargs):
            return Path("replay.json")

    monkeypatch.setattr(export_replay, "ReplayExporter", _Exporter)
    monkeypatch.setattr(
        export_replay,
        "parse_args",
        lambda: SimpleNamespace(
            minutes=30,
            from_dt=None,
            to_dt=None,
            underlying="NIFTY",
            output="replay.json",
        ),
    )

    assert export_replay.main() == 0
    assert calls == [{"read_only": True}]
    assert exporter_stores == [store]
    assert store.closed

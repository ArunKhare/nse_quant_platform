from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

from scripts import build_research_panel


class _ReadOnlyMarketStore:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_research_panel_reads_the_named_market_data_store_read_only(
    monkeypatch,
    tmp_path: Path,
) -> None:
    store = _ReadOnlyMarketStore()
    calls: list[dict[str, object]] = []

    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        build_research_panel,
        "open_market_data_store",
        open_store,
    )
    monkeypatch.setattr(
        build_research_panel,
        "parse_args",
        lambda: SimpleNamespace(
            symbol="NIFTY",
            rv_regimes="rv.csv",
            iv_daily="iv.csv",
            output=str(tmp_path / "panel.csv"),
        ),
    )
    trade_date = date(2026, 11, 27)
    monkeypatch.setattr(
        build_research_panel,
        "build_daily_candles",
        lambda *_args, **_kwargs: pd.DataFrame(
            [{"trade_date": trade_date, "underlying": "NIFTY", "open": 1.0,
              "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10,
              "candle_count": 1, "daily_return": 0.0, "range_pct": 0.0}]
        ),
    )
    monkeypatch.setattr(
        build_research_panel,
        "build_spot_feature_daily",
        lambda *_args, **_kwargs: pd.DataFrame(
            [{"trade_date": trade_date, "underlying": "NIFTY", "mean_close": 1.5}]
        ),
    )

    def load_csv(path):
        if path == "rv.csv":
            return pd.DataFrame(
                [{"trade_date": trade_date, "realized_volatility": 0.1,
                  "rv_percentile": 50.0, "rv_regime": "NORMAL"}]
            )
        return pd.DataFrame(columns=["trade_date"])

    monkeypatch.setattr(build_research_panel, "load_csv", load_csv)

    assert build_research_panel.main() == 0
    assert calls == [{"read_only": True}]
    assert store.closed is True
    assert (tmp_path / "panel.csv").is_file()

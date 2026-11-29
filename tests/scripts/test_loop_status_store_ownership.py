from __future__ import annotations

from types import SimpleNamespace

import pytest

from scripts import loop_status


class _Cursor:
    def __init__(self, sql: str, *, fail: bool = False) -> None:
        self.sql = sql
        self.fail = fail

    def fetchone(self):
        if self.fail:
            raise RuntimeError("query failed")
        if "COUNT(*)" in self.sql:
            return (0,)
        return None

    def fetchall(self):
        if self.fail:
            raise RuntimeError("query failed")
        return []


class _Connection:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.queries: list[str] = []

    def execute(self, sql: str, _parameters=None):
        self.queries.append(sql)
        return _Cursor(sql, fail=self.fail)


class _Store:
    def __init__(self, *, fail: bool = False) -> None:
        self.conn = _Connection(fail=fail)
        self.closed = False

    def close(self) -> None:
        self.closed = True


def _settings():
    return SimpleNamespace(
        market_data=SimpleNamespace(default_symbol="NIFTY"),
        safety=SimpleNamespace(
            dry_run=True,
            trading_enabled=False,
            paper_trading=True,
        ),
        analytics=SimpleNamespace(min_iv_rank=0.5),
        research=SimpleNamespace(enforce_regime_policy=False),
    )


def test_loop_status_routes_queries_to_named_read_only_stores(
    monkeypatch,
    capsys,
) -> None:
    market = _Store()
    decisions = _Store()
    paper_orders = _Store()
    calls: list[tuple[str, dict[str, object]]] = []

    def open_store(name: str, store: _Store):
        def _open(**kwargs):
            calls.append((name, kwargs))
            return store
        return _open

    monkeypatch.setattr(loop_status, "parse_args", lambda: SimpleNamespace(config=None, symbol=None))
    monkeypatch.setattr(loop_status, "get_settings", lambda _config: _settings())
    monkeypatch.setattr(loop_status, "open_market_data_store", open_store("market", market))
    monkeypatch.setattr(loop_status, "open_decisions_store", open_store("decisions", decisions))
    monkeypatch.setattr(loop_status, "open_paper_orders_store", open_store("paper_orders", paper_orders))

    assert loop_status.main() == 0
    output = capsys.readouterr().out
    assert "Paper execution counts" in output
    assert "risk_decisions: 0" in output
    assert calls == [
        ("market", {"read_only": True}),
        ("decisions", {"read_only": True}),
        ("paper_orders", {"read_only": True}),
    ]
    assert market.closed and decisions.closed and paper_orders.closed

    market_sql = "\n".join(market.conn.queries)
    decisions_sql = "\n".join(decisions.conn.queries)
    paper_sql = "\n".join(paper_orders.conn.queries)
    assert "spot_features" in market_sql
    assert "market_regimes" in market_sql
    assert "FROM decisions" in decisions_sql
    assert "risk_decisions" in decisions_sql
    assert "FROM orders" in paper_sql
    assert "FROM positions" in paper_sql
    assert "FROM exit_events" in paper_sql
    assert "risk_decisions" not in paper_sql
    assert "FROM decisions" not in market_sql


def test_loop_status_closes_all_open_stores_when_query_fails(monkeypatch) -> None:
    market = _Store(fail=True)
    decisions = _Store()
    paper_orders = _Store()

    monkeypatch.setattr(loop_status, "parse_args", lambda: SimpleNamespace(config=None, symbol=None))
    monkeypatch.setattr(loop_status, "get_settings", lambda _config: _settings())
    monkeypatch.setattr(loop_status, "open_market_data_store", lambda **_kwargs: market)
    monkeypatch.setattr(loop_status, "open_decisions_store", lambda **_kwargs: decisions)
    monkeypatch.setattr(loop_status, "open_paper_orders_store", lambda **_kwargs: paper_orders)

    with pytest.raises(RuntimeError, match="query failed"):
        loop_status.main()

    assert market.closed and decisions.closed and paper_orders.closed

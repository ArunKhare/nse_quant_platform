from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace

from scripts import regime_coverage_report


class _Cursor:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return self.rows


class _Connection:
    def __init__(self, rows_by_table):
        self.rows_by_table = rows_by_table
        self.queries = []

    def execute(self, sql, _parameters=None):
        self.queries.append(sql)
        for table, rows in self.rows_by_table.items():
            if table in sql:
                return _Cursor(rows)
        raise AssertionError(f"Unexpected SQL: {sql}")


class _Store:
    def __init__(self, rows_by_table):
        self.conn = _Connection(rows_by_table)
        self.closed = False

    def close(self):
        self.closed = True


def test_regime_report_routes_reads_to_three_named_stores_and_joins_exact_ids(
    monkeypatch,
    capsys,
):
    early = datetime(2026, 1, 1, 9, tzinfo=UTC)
    later = datetime(2026, 1, 2, 9, tzinfo=UTC)
    market = _Store({"market_regimes": [(early, "BULL|NORMAL"), (later, "BEAR|HIGH")]})
    decisions = _Store(
        {
            "decisions": [
                (datetime(2026, 1, 1, 10, tzinfo=UTC), "paper_filled",
                 json.dumps({"proposal": {"proposal_id": "proposal-1"}})),
                (datetime(2026, 1, 2, 10, tzinfo=UTC), "paper_filled",
                 json.dumps({"proposal": {"proposal_id": "proposal-2"}})),
            ]
        }
    )
    paper = _Store(
        {
            "strategy_positions": [("proposal-1", "position-1"), ("proposal-2", "position-2")],
            "post_trade_reviews": [
                ("position-1", later, -25.0),
                ("position-1", early, 10.0),
                ("position-2", later, 40.0),
            ],
        }
    )
    calls = []
    def opener(store):
        def open_store(**kwargs):
            calls.append((store, kwargs))
            return store
        return open_store

    monkeypatch.setattr(regime_coverage_report, "open_market_data_store", opener(market))
    monkeypatch.setattr(regime_coverage_report, "open_decisions_store", opener(decisions))
    monkeypatch.setattr(regime_coverage_report, "open_paper_orders_store", opener(paper))
    monkeypatch.setattr(
        regime_coverage_report,
        "parse_args",
        lambda: SimpleNamespace(symbol="NIFTY"),
    )

    assert regime_coverage_report.main() == 0
    output = capsys.readouterr().out
    assert "BULL|NORMAL,1,0,0,1,0.00%,-25.00" in output
    assert "BEAR|HIGH,1,0,0,1,100.00%,40.00" in output
    assert calls == [
        (market, {"read_only": True}),
        (decisions, {"read_only": True}),
        (paper, {"read_only": True}),
    ]
    assert market.closed and decisions.closed and paper.closed
    assert "post_trade_reviews" not in " ".join(market.conn.queries + decisions.conn.queries)
    assert "market_regimes" not in " ".join(decisions.conn.queries)
    assert "decisions" not in " ".join(paper.conn.queries)


def test_regime_report_closes_opened_stores_when_later_open_fails(monkeypatch):
    market = _Store({})
    def fail_open(**_kwargs):
        raise RuntimeError("decisions store unavailable")

    monkeypatch.setattr(
        regime_coverage_report,
        "open_market_data_store",
        lambda **_kwargs: market,
    )
    monkeypatch.setattr(regime_coverage_report, "open_decisions_store", fail_open)
    monkeypatch.setattr(
        regime_coverage_report,
        "parse_args",
        lambda: SimpleNamespace(symbol="NIFTY"),
    )
    try:
        regime_coverage_report.main()
    except RuntimeError as exc:
        assert str(exc) == "decisions store unavailable"
    else:
        raise AssertionError("Expected store-open failure")
    assert market.closed


def test_coverage_tiers_preserve_thresholds():
    assert regime_coverage_report.coverage_tier(0) == "INSUFFICIENT"
    assert regime_coverage_report.coverage_tier(10) == "INITIAL_EVIDENCE"
    assert regime_coverage_report.coverage_tier(30) == "USABLE"
    assert regime_coverage_report.coverage_tier(100) == "STRONG"
    assert regime_coverage_report.coverage_tier(300) == "ROBUST"

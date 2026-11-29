from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from scripts import decision_report, export_active_policy


class _Store:
    def __init__(self, policy=None) -> None:
        self.policy = policy
        self.closed = False

    def latest_regime_policy(self, *, symbol, as_of):
        assert symbol == "NIFTY"
        assert as_of.tzinfo is not None
        return self.policy

    def close(self) -> None:
        self.closed = True


class _Frame:
    def to_dict(self, *, orient):
        assert orient == "records"
        return []


def test_decision_report_uses_named_read_only_decisions_store(
    monkeypatch,
    tmp_path: Path,
) -> None:
    store = _Store()
    calls: list[dict[str, object]] = []
    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        decision_report,
        "open_decisions_store",
        open_store,
    )
    monkeypatch.setattr(
        decision_report,
        "parse_args",
        lambda: SimpleNamespace(
            run_id="run-1",
            from_ts=None,
            to_ts=None,
            output=str(tmp_path / "decision-report.json"),
        ),
    )

    class _Repository:
        def __init__(self, *, store):
            assert store is store_expected

        def feature_gate_summary(self, **_kwargs):
            return _Frame()

        def rejection_reasons(self, **_kwargs):
            return _Frame()

        def funnel(self, **_kwargs):
            return _Frame()

    store_expected = store
    monkeypatch.setattr(decision_report, "DecisionAnalyticsRepository", _Repository)

    assert decision_report.main() == 0
    assert calls == [{"read_only": True}]
    assert store.closed
    assert (tmp_path / "decision-report.json").is_file()


def test_active_policy_export_uses_named_read_only_market_store(
    monkeypatch,
    tmp_path: Path,
) -> None:
    store = _Store(policy=None)
    calls: list[dict[str, object]] = []
    def open_store(**kwargs):
        calls.append(kwargs)
        return store

    monkeypatch.setattr(
        export_active_policy,
        "open_market_data_store",
        open_store,
    )
    monkeypatch.setattr(
        export_active_policy,
        "parse_args",
        lambda: SimpleNamespace(
            symbol="NIFTY",
            as_of=datetime(2026, 11, 27, tzinfo=UTC).isoformat(),
            output=str(tmp_path / "active-policy.json"),
        ),
    )

    assert export_active_policy.main() == 0
    assert calls == [{"read_only": True}]
    assert store.closed
    assert (tmp_path / "active-policy.json").is_file()

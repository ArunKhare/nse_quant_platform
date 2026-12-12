"""Medallion-owner integration tests for bounded analytics warmup execution."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb

from nse_quant.core.constants import IST
from nse_quant.core.settings import (
    MedallionWarmupPolicySettings,
    MedallionWarmupSettings,
    load_settings,
)
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.historical_candle_capture import capture_provider_candles
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def _capture_one_candle(journal_root: Path) -> None:
    calendar = NSETradingCalendar()
    now = datetime.now(UTC)
    local_day = now.astimezone(IST).date()
    sessions = calendar.sessions_between(local_day - timedelta(days=60), local_day)
    session = [item for item in sessions if item.closes_at.astimezone(UTC) <= now][-1]
    candle_time = session.opens_at.replace(hour=10, minute=0)
    capture_provider_candles(
        journal_root=journal_root,
        session_id="warmup-source-session",
        candles=[
            {
                "date": candle_time,
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 1250,
                "oi": 0,
                "symbol": "NIFTY",
                "interval": "1m",
                "instrument_token": 256265,
            }
        ],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="warmup-test-capture",
    )


def _warmup_settings(*, enabled: bool = True) -> MedallionWarmupSettings:
    return MedallionWarmupSettings(
        enabled=enabled,
        evaluation_interval_seconds=3600,
        max_instruments_per_cycle=1,
        policies=[
            MedallionWarmupPolicySettings(
                policy_id="har-rv-nifty-test",
                policy_version="1.0.0",
                analytics_family="realized_volatility",
                timeframe="1d",
                minimum_observations=274,
                minimum_window_seconds=20_000_000,
                maximum_age_seconds=86_400,
                maximum_gap_seconds=172_800,
            ),
            MedallionWarmupPolicySettings(
                policy_id="mtf-60m-nifty-test",
                policy_version="1.0.0",
                analytics_family="multi_timeframe_trend",
                timeframe="60m",
                minimum_observations=61,
                minimum_window_seconds=3_600,
                maximum_age_seconds=7_200,
                maximum_gap_seconds=0,
            ),
        ],
    )


def _consumer(
    root: Path,
    journal_root: Path,
    *,
    warmup_settings: MedallionWarmupSettings,
) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=root / "medallion.duckdb",
        manifest_root=root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision="a" * 40,
        poll_seconds=0.01,
        warmup_settings=warmup_settings,
        trading_calendar=NSETradingCalendar(),
    )


def test_warmup_runs_inside_owner_and_cadence_survives_restart(tmp_path: Path) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    _capture_one_candle(journal_root)
    root = tmp_path / "medallion"

    first = _consumer(root, journal_root, warmup_settings=_warmup_settings()).run_once()
    warmup = [item for item in first if item.get("instrument") == "NIFTY"]

    assert len(warmup) == 1
    assert warmup[0]["status"] == "WARMUP_EVALUATED"
    assert warmup[0]["decision_eligible"] is False
    families = cast(dict[str, object], warmup[0]["families"])
    rv_result = cast(dict[str, object], families["realized_volatility"])
    mtf_result = cast(dict[str, object], families["multi_timeframe_trend"])
    assert rv_result["state"] in {"COLD", "DEGRADED"}
    assert "60m" in mtf_result

    conn = duckdb.connect(str(root / "medallion.duckdb"), read_only=True)
    try:
        assert conn.execute(
            'SELECT last_status FROM "analytics_warmup"."runtime_schedule" WHERE instrument_symbol = \'NIFTY\''
        ).fetchone() == ("WARMUP_EVALUATED",)
        assert conn.execute('SELECT count(*) FROM "analytics_warmup"."checkpoints"').fetchone() == (0,)
        assert conn.execute('SELECT symbol, last_status FROM "medallion_audit"."har_rv_gold_schedule"').fetchall() == [
            ("NIFTY", "INCOMPLETE_SOURCE_COVERAGE")
        ]
    finally:
        conn.close()

    # Only admitted current-session inputs define the dynamic scope. The old
    # manually configured RELIANCE entry is not promoted by configuration.
    second = _consumer(root, journal_root, warmup_settings=_warmup_settings()).run_once()
    second_warmups = [item for item in second if item.get("instrument") is not None]
    assert second_warmups == []

    conn = duckdb.connect(str(root / "medallion.duckdb"), read_only=True)
    try:
        assert conn.execute(
            'SELECT symbol, last_status FROM "medallion_audit"."har_rv_gold_schedule" ORDER BY symbol'
        ).fetchall() == [("NIFTY", "INCOMPLETE_SOURCE_COVERAGE")]
    finally:
        conn.close()


def test_mtf_gold_scheduler_runs_when_warmup_evaluator_is_disabled(tmp_path: Path, monkeypatch: Any) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    owner = _consumer(
        tmp_path / "medallion",
        journal_root,
        warmup_settings=_warmup_settings(enabled=False),
    )
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.multi_timeframe_gold_schedule (
            symbol VARCHAR, instrument_token BIGINT, timeframe_key VARCHAR,
            last_attempt_at TIMESTAMPTZ, last_status VARCHAR, last_build_id VARCHAR,
            last_error VARCHAR, PRIMARY KEY(symbol, instrument_token, timeframe_key)
        )
        """
    )
    monkeypatch.setattr(
        consumer_module,
        "select_due_active_instruments",
        lambda *_args, **_kwargs: [SimpleNamespace(symbol="NIFTY", instrument_token=256265)],
    )
    calls: list[dict[str, object]] = []

    def publish(_conn: duckdb.DuckDBPyConnection, **kwargs: object) -> dict[str, object]:
        calls.append(kwargs)
        return {"status": "PUBLISHED", "build_id": "a" * 64, "decision_eligibility_asserted": False}

    monkeypatch.setattr(consumer_module, "publish_multi_timeframe_gold", publish)
    try:
        result = owner._run_multi_timeframe_gold_cycle(
            conn,
            now=datetime(2026, 12, 11, 10, 0, tzinfo=UTC),
        )
        assert result[0]["status"] == "PUBLISHED"
        assert calls[0]["timeframes"] == ("60m",)
        assert conn.execute(
            "SELECT last_status,last_build_id FROM medallion_audit.multi_timeframe_gold_schedule"
        ).fetchone() == ("PUBLISHED", "a" * 64)
    finally:
        conn.close()


def test_disabled_warmup_skips_evaluation_but_har_rv_gold_cycle_continues(tmp_path: Path) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    _capture_one_candle(journal_root)
    root = tmp_path / "medallion"

    outcomes = _consumer(root, journal_root, warmup_settings=_warmup_settings(enabled=False)).run_once()
    assert not any(item.get("instrument") == "NIFTY" for item in outcomes)

    conn = duckdb.connect(str(root / "medallion.duckdb"), read_only=True)
    try:
        assert conn.execute('SELECT count(*) FROM "analytics_warmup"."runtime_schedule"').fetchone() == (0,)
        assert conn.execute(
            'SELECT last_status FROM "medallion_audit"."har_rv_gold_schedule" WHERE symbol=\'NIFTY\''
        ).fetchone() == ("INCOMPLETE_SOURCE_COVERAGE",)
    finally:
        conn.close()


def test_har_rv_scheduler_returns_without_policy_or_registration(tmp_path: Path, monkeypatch: Any) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    settings = MedallionWarmupSettings(enabled=False, policies=[])
    owner = _consumer(tmp_path / "medallion", journal_root, warmup_settings=settings)
    conn = duckdb.connect(":memory:")
    selector_calls: list[object] = []
    initializer_calls: list[object] = []

    def record_selector(*args: object, **kwargs: object) -> list[object]:
        selector_calls.append((args, kwargs))
        return []

    def record_initializer(*args: object, **kwargs: object) -> None:
        initializer_calls.append((args, kwargs))

    monkeypatch.setattr(
        consumer_module,
        "select_due_active_instruments",
        record_selector,
    )
    monkeypatch.setattr(
        consumer_module,
        "initialize_har_rv_gold",
        record_initializer,
    )
    try:
        assert owner._run_har_rv_gold_cycle(conn) == []
        assert selector_calls == []
        assert initializer_calls == []
        assert conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='medallion_audit' AND table_name='har_rv_gold_schedule'"
        ).fetchone() == (0,)
    finally:
        conn.close()


def test_loaded_config_registers_har_rv_policy_without_enabling_warmup() -> None:
    settings_path = Path(__file__).resolve().parents[2] / "config" / "settings.yaml"
    configured = load_settings(settings_path)
    policies = configured.medallion.warmup.policies
    rv_policies = [
        item for item in policies if item.analytics_family == "realized_volatility" and item.timeframe == "1d"
    ]
    assert len(rv_policies) == 1
    assert rv_policies[0].policy_id == "har-rv-1d"
    assert rv_policies[0].policy_version == "1.0.0"
    assert rv_policies[0].minimum_observations == 274
    assert rv_policies[0].minimum_window_seconds == 20_000_000
    assert rv_policies[0].maximum_age_seconds == 86_400
    assert rv_policies[0].maximum_gap_seconds == 172_800
    assert [item.policy_id for item in policies if item.analytics_family == "multi_timeframe_trend"] == [
        "mtf-1m",
        "mtf-15m",
        "mtf-60m",
        "mtf-4h",
    ]
    assert configured.medallion.warmup.enabled is False


def test_har_rv_scheduler_respects_cycle_cap_and_records_incomplete_attempts(tmp_path: Path, monkeypatch: Any) -> None:
    journal_root = tmp_path / "bronze" / "journals"
    journal_root.mkdir(parents=True)
    base = _warmup_settings(enabled=False)
    settings = MedallionWarmupSettings(
        enabled=False,
        evaluation_interval_seconds=base.evaluation_interval_seconds,
        max_instruments_per_cycle=2,
        policies=[item for item in base.policies if item.analytics_family == "realized_volatility"],
    )
    owner = _consumer(tmp_path / "medallion", journal_root, warmup_settings=settings)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.har_rv_gold_schedule (
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            last_attempt_at TIMESTAMPTZ NOT NULL,
            last_status VARCHAR NOT NULL,
            last_build_id VARCHAR,
            last_error VARCHAR,
            PRIMARY KEY (symbol, instrument_token)
        )
        """
    )
    eligible: list[object] = [SimpleNamespace(symbol=f"SYM{i}", instrument_token=1000 + i) for i in range(5)]
    selector_limits: list[int] = []
    publication_calls: list[tuple[str, int]] = []

    def select_due(*_args: object, limit: int, **_kwargs: object) -> list[object]:
        selector_limits.append(limit)
        selected = eligible[:limit]
        del eligible[:limit]
        return selected

    def publish_incomplete(
        _conn: duckdb.DuckDBPyConnection,
        *,
        symbol: str,
        instrument_token: int,
        **_kwargs: object,
    ) -> dict[str, object]:
        publication_calls.append((symbol, instrument_token))
        return {
            "status": "INCOMPLETE_SOURCE_COVERAGE",
            "reason": "TEST_INCOMPLETE_COVERAGE",
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module, "select_due_active_instruments", select_due)
    monkeypatch.setattr(consumer_module, "publish_har_rv_gold", publish_incomplete)
    try:
        first = owner._run_har_rv_gold_cycle(conn, now=datetime(2026, 12, 12, 10, tzinfo=UTC))
        second = owner._run_har_rv_gold_cycle(conn, now=datetime(2026, 12, 12, 11, tzinfo=UTC))
        assert len(first) == 2
        assert len(second) == 2
        assert selector_limits == [2, 2]
        assert len(publication_calls) == 4
        assert conn.execute(
            "SELECT symbol, instrument_token, last_status FROM medallion_audit.har_rv_gold_schedule ORDER BY symbol"
        ).fetchall() == [(f"SYM{i}", 1000 + i, "INCOMPLETE_SOURCE_COVERAGE") for i in range(4)]
        assert [item["status"] for item in first + second] == ["INCOMPLETE_SOURCE_COVERAGE"] * 4
        assert all(item["decision_eligibility_asserted"] is False for item in first + second)
    finally:
        conn.close()

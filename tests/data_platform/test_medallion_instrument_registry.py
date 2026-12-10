from __future__ import annotations

from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.core.settings import get_settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import medallion_instrument_registry as registry
from nse_quant.data_platform.medallion_mtf_policy_review import build_mtf_policy_review


def _store() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """CREATE TABLE medallion_audit.jobs (
            job_id VARCHAR,parent_job_id VARCHAR,command_name VARCHAR,actor_id VARCHAR,
            scope_ref VARCHAR,code_revision VARCHAR,config_hash VARCHAR,created_at TIMESTAMPTZ
        )"""
    )
    conn.execute(
        """CREATE TABLE medallion_audit.job_events (
            job_id VARCHAR,event_index INTEGER,state VARCHAR,recorded_at TIMESTAMPTZ,reason_code VARCHAR
        )"""
    )
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        """CREATE TABLE silver.market_candles_1m (
            symbol VARCHAR,instrument_token BIGINT,"interval" VARCHAR,source VARCHAR,
            origin_kind VARCHAR,candle_ts TIMESTAMPTZ,recorded_at TIMESTAMPTZ,job_id VARCHAR,
            publication_asserted BOOLEAN,decision_eligibility_asserted BOOLEAN
        )"""
    )
    return conn


def _job(conn: duckdb.DuckDBPyConnection, job_id: str, parent_id: str | None, command: str, state: str) -> None:
    conn.execute(
        "INSERT INTO medallion_audit.jobs VALUES (?,?,?,?,?,?,?,?)",
        [job_id, parent_id, command, "test", "scope", "revision", "config", datetime.now(UTC)],
    )
    for index, value in enumerate(("PLANNED", "RUNNING", state), start=1):
        conn.execute(
            "INSERT INTO medallion_audit.job_events VALUES (?,?,?,?,?)",
            [job_id, index, value, datetime.now(UTC), None],
        )


def _admit(
    conn: duckdb.DuckDBPyConnection,
    *,
    symbol: str,
    token: int,
    candle_ts: datetime,
    child_state: str = "SUCCEEDED",
    parent_state: str = "SUCCEEDED",
    source: str = "kite_rest_historical",
) -> None:
    parent = f"parent-{symbol}-{token}"
    child = f"child-{symbol}-{token}"
    _job(conn, parent, None, "medallion.ingest_kite_session@1", parent_state)
    _job(conn, child, parent, "medallion.normalize_historical_candles_1m@1", child_state)
    conn.execute(
        "INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            symbol,
            token,
            "1m",
            source,
            "historical_import",
            candle_ts,
            candle_ts + timedelta(minutes=1),
            child,
            False,
            False,
        ],
    )


def test_registry_only_admits_successful_latest_session_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(registry, "initialize_market_candles_silver", lambda _conn: None)
    conn = _store()
    calendar = NSETradingCalendar()
    as_of = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    session = calendar.session_for_date(as_of.date())
    previous = calendar.session_for_date(datetime(2026, 12, 2).date())
    assert session is not None and previous is not None
    current_candle = session.opens_at.astimezone(UTC) + timedelta(minutes=5)
    old_candle = previous.opens_at.astimezone(UTC) + timedelta(minutes=5)
    try:
        _admit(conn, symbol="NIFTY", token=256265, candle_ts=current_candle)
        _admit(conn, symbol="RELIANCE", token=738561, candle_ts=old_candle)
        _admit(conn, symbol="BANKNIFTY", token=260105, candle_ts=current_candle, child_state="FAILED")
        _admit(conn, symbol="SBIN", token=779521, candle_ts=current_candle, parent_state="FAILED")
        _admit(conn, symbol="INFY", token=408065, candle_ts=current_candle, source="manual_import")
        result = registry.refresh_active_instrument_registry(conn, calendar=calendar, as_of=as_of)
        assert result["status"] == "RECONCILED"
        assert result["active_count"] == 1
        active = registry.read_active_instruments(conn)
        assert [(item.symbol, item.instrument_token) for item in active] == [("NIFTY", 256265)]
    finally:
        conn.close()


def test_registry_deactivates_pairs_absent_from_latest_completed_session(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(registry, "initialize_market_candles_silver", lambda _conn: None)
    conn = _store()
    calendar = NSETradingCalendar()
    as_of = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    session = calendar.session_for_date(as_of.date())
    assert session is not None
    _admit(
        conn,
        symbol="NIFTY",
        token=256265,
        candle_ts=session.opens_at.astimezone(UTC) + timedelta(minutes=5),
    )
    try:
        registry.refresh_active_instrument_registry(conn, calendar=calendar, as_of=as_of)
        assert len(registry.read_active_instruments(conn)) == 1
        next_session = datetime(2026, 12, 4, 10, 0, tzinfo=UTC)
        result = registry.refresh_active_instrument_registry(conn, calendar=calendar, as_of=next_session)
        assert result["active_count"] == 0
        assert registry.read_active_instruments(conn) == []
    finally:
        conn.close()


def test_sql_due_selection_is_bounded_and_excludes_not_due_pairs() -> None:
    conn = _store()
    registry.initialize_instrument_processing_registry(conn)
    now = datetime(2026, 12, 3, 8, 2, tzinfo=UTC)
    registry_rows = [("NIFTY", 256265), ("BANKNIFTY", 260105), ("TCS", 11536)]
    for symbol, token in registry_rows:
        conn.execute(
            "INSERT INTO medallion_audit.instrument_processing_registry VALUES (?,?,?,?,?,?,?,?,?,?)",
            [
                symbol,
                token,
                "kite_rest_historical",
                "historical_import",
                datetime(2026, 12, 2).date(),
                now - timedelta(days=1),
                now - timedelta(days=1),
                True,
                now - timedelta(days=1),
                now - timedelta(days=1),
            ],
        )
    conn.execute(
        """CREATE TABLE medallion_audit.spot_features_gold_schedule (
            symbol VARCHAR,instrument_token BIGINT,last_attempt_at TIMESTAMPTZ
        )"""
    )
    conn.execute(
        "INSERT INTO medallion_audit.spot_features_gold_schedule VALUES (?,?,?)",
        ["NIFTY", 256265, now - timedelta(seconds=30)],
    )
    try:
        due = registry.select_due_active_instruments(
            conn,
            schedule="spot_features",
            as_of=now,
            interval_seconds=60,
            limit=1,
        )
        assert [(item.symbol, item.instrument_token) for item in due] == [("BANKNIFTY", 260105)]
    finally:
        conn.close()


def test_registry_blocks_symbol_token_remap_until_identity_review(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(registry, "initialize_market_candles_silver", lambda _conn: None)
    conn = _store()
    calendar = NSETradingCalendar()
    first_as_of = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    first_session = calendar.session_for_date(first_as_of.date())
    next_session = calendar.session_for_date(datetime(2026, 12, 4).date())
    assert first_session is not None and next_session is not None
    _admit(
        conn,
        symbol="NIFTY",
        token=256265,
        candle_ts=first_session.opens_at.astimezone(UTC) + timedelta(minutes=5),
    )
    _admit(
        conn,
        symbol="NIFTY",
        token=999999,
        candle_ts=next_session.opens_at.astimezone(UTC) + timedelta(minutes=5),
    )
    try:
        registry.refresh_active_instrument_registry(conn, calendar=calendar, as_of=first_as_of)
        result = registry.refresh_active_instrument_registry(
            conn,
            calendar=calendar,
            as_of=datetime(2026, 12, 4, 10, 0, tzinfo=UTC),
        )
        assert result["status"] == "BLOCKED"
        assert result["reason"] == "INSTRUMENT_TOKEN_REMAP_REQUIRES_REVIEW"
        assert registry.read_active_instruments(conn) == []
    finally:
        conn.close()



def test_registry_initialization_creates_versioned_tables_idempotently() -> None:
    conn = _store()
    try:
        assert conn.execute(
            """
            SELECT count(*) FROM information_schema.tables
            WHERE table_schema='medallion_audit'
              AND table_name IN (
                  'instrument_processing_registry',
                  'instrument_processing_registry_schema_versions'
              )
            """
        ).fetchone() == (0,)

        registry.initialize_instrument_processing_registry(conn)
        registry.initialize_instrument_processing_registry(conn)

        assert conn.execute(
            """
            SELECT version,definition
            FROM medallion_audit.instrument_processing_registry_schema_versions
            """
        ).fetchall() == [(1, registry.VERSION)]
        assert conn.execute(
            """
            SELECT count(*) FROM information_schema.columns
            WHERE table_schema='medallion_audit'
              AND table_name='instrument_processing_registry'
            """
        ).fetchone() == (10,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.instrument_processing_registry"
        ).fetchone() == (0,)
    finally:
        conn.close()



def test_initialized_registry_unblocks_read_only_mtf_review_without_active_pairs() -> None:
    conn = _store()
    calendar = NSETradingCalendar()
    as_of = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    try:
        registry.initialize_instrument_processing_registry(conn)

        report = build_mtf_policy_review(
            conn,
            settings=get_settings(),
            calendar=calendar,
            as_of=as_of,
        )

        assert report["review_status"] == "BLOCKED"
        assert report["review_reason"] == "NO_ACTIVE_INSTRUMENTS"
        assert report["active_instrument_count"] == 0
        assert conn.execute(
            "SELECT version,definition "
            "FROM medallion_audit.instrument_processing_registry_schema_versions"
        ).fetchall() == [(1, registry.VERSION)]
    finally:
        conn.close()

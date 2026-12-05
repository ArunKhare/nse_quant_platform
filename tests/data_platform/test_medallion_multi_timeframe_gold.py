from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta

import duckdb
import pytest

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.medallion_multi_timeframe_gold import (
    MultiTimeframeGoldRejected,
    publish_multi_timeframe_gold,
    read_multi_timeframe_gold,
    replay_multi_timeframe_gold,
)


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _seed(conn: duckdb.DuckDBPyConnection, *, gap_session: int | None = None) -> datetime:
    calendar = NSETradingCalendar()
    end = date(2026, 12, 1)
    start = end - timedelta(days=25)
    sessions = calendar.sessions_between(start, end, include_special=False)[-11:]
    assert len(sessions) == 11
    conn.execute('CREATE SCHEMA "silver"')
    conn.execute(
        """
        CREATE TABLE "silver"."market_candles_1m" (
            source_observation_id VARCHAR, revision_id VARCHAR,
            capture_event_id VARCHAR, envelope_hash VARCHAR, payload_hash VARCHAR,
            capture_session_id VARCHAR, source_record_id VARCHAR, source VARCHAR,
            origin_kind VARCHAR, symbol VARCHAR, instrument_token BIGINT,
            "interval" VARCHAR, candle_ts TIMESTAMPTZ, open DOUBLE, high DOUBLE,
            low DOUBLE, close DOUBLE, volume BIGINT, oi BIGINT, source_payload BLOB,
            source_revision VARCHAR, received_at TIMESTAMPTZ, normalized_at TIMESTAMPTZ,
            recorded_at TIMESTAMPTZ, job_id VARCHAR, publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    rows = []
    for session_index, session in enumerate(sessions):
        for minute_index in range(375):
            if gap_session == session_index and minute_index == 100:
                continue
            timestamp = session.opens_at + timedelta(minutes=minute_index)
            identity = f"RELIANCE:{timestamp.isoformat()}"
            source_id = _sha(identity.encode())
            event_id = _sha((identity + ":event").encode())
            envelope_hash = _sha((identity + ":envelope").encode())
            capture_id = f"capture-{session.session_date.isoformat()}"
            record_id = f"record-{session_index}-{minute_index}"
            price = 100.0 + (session_index * 375 + minute_index) / 100.0
            source_payload = _canonical({
                "date": timestamp.isoformat(), "symbol": "RELIANCE",
                "instrument_token": 738561, "interval": "1m",
                "open": price, "high": price + 0.5, "low": price - 0.5,
                "close": price + 0.1, "volume": 1000,
            })
            payload_hash = _sha(source_payload)
            revision_id = _sha((source_id + payload_hash).encode())
            recorded = timestamp + timedelta(minutes=1)
            rows.append((
                source_id, revision_id, event_id, envelope_hash, payload_hash,
                capture_id, record_id, "kite_rest_historical", "historical_import",
                "RELIANCE", 738561, "1m", timestamp, price, price + 0.5,
                price - 0.5, price + 0.1, 1000, None, source_payload,
                revision_id, recorded, recorded, recorded, "source-job",
                False, False,
            ))
    conn.executemany(
        'INSERT INTO "silver"."market_candles_1m" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        rows,
    )
    return sessions[-1].closes_at + timedelta(seconds=2)


def _build(
    conn: duckdb.DuckDBPyConnection,
    as_of: datetime,
    *,
    timeframes: tuple[str, ...] = ("1m", "15m", "60m"),
) -> dict[str, object]:
    return publish_multi_timeframe_gold(
        conn, symbol="RELIANCE", instrument_token=738561,
        timeframes=timeframes, as_of=as_of,
        evaluated_at=as_of + timedelta(seconds=1),
        calendar=NSETradingCalendar(), actor_id="test", code_revision="test-revision",
    )


def test_multi_timeframe_gold_publishes_immutable_source_pinned_build_and_replays() -> None:
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of)
        assert result["status"] == "PUBLISHED"
        assert result["decision_eligibility_asserted"] is False
        build_id = str(result["build_id"])
        stored = read_multi_timeframe_gold(conn, build_id=build_id)
        payload = stored["payload"]
        assert isinstance(payload, dict)
        assert set(payload["timeframes_features"]) == {"1m", "15m", "60m"}
        assert stored["source_row_count"] > 0
        replay = replay_multi_timeframe_gold(
            conn, build_id=build_id, calendar=NSETradingCalendar(),
            actor_id="test", code_revision="test-revision",
        )
        assert replay["status"] == "REPLAYED"
        assert replay["build_id"] == build_id
        retry = _build(conn, as_of)
        assert retry["status"] == "ALREADY_PUBLISHED"
    finally:
        conn.close()


def test_multi_timeframe_gold_fails_closed_on_source_gap() -> None:
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn, gap_session=10)
        result = _build(conn, as_of)
        assert result["status"] == "INCOMPLETE_SOURCE_COVERAGE"
        assert result["decision_eligibility_asserted"] is False
        row = conn.execute('SELECT count(*) FROM "gold"."multi_timeframe_builds"').fetchone()
        assert row is not None
        assert row[0] == 0
    finally:
        conn.close()


def test_multi_timeframe_gold_rejects_implicit_or_unsupported_timeframes() -> None:
    conn = duckdb.connect(":memory:")
    try:
        as_of = datetime(2026, 12, 1, 15, 30, tzinfo=IST)
        with pytest.raises(MultiTimeframeGoldRejected, match="UNSUPPORTED_INTERVAL"):
            publish_multi_timeframe_gold(
                conn, symbol="RELIANCE", instrument_token=738561,
                timeframes=("1m", "1mo"), as_of=as_of,
                evaluated_at=as_of + timedelta(seconds=1),
                calendar=NSETradingCalendar(), actor_id="test",
                code_revision="test-revision",
            )
    finally:
        conn.close()


def test_multi_timeframe_gold_reader_rejects_payload_tampering() -> None:
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of)
        build_id = str(result["build_id"])
        conn.execute(
            'UPDATE "gold"."multi_timeframe_builds" SET payload=? WHERE build_id=?',
            [b"{}", build_id],
        )
        with pytest.raises(MultiTimeframeGoldRejected, match="INTEGRITY_FAILURE"):
            read_multi_timeframe_gold(conn, build_id=build_id)
    finally:
        conn.close()


def test_multi_timeframe_gold_resamples_four_hour_bars(monkeypatch) -> None:
    from nse_quant.data_platform import medallion_multi_timeframe_gold as gold

    monkeypatch.setattr(gold, "TIMEFRAME_REQUIREMENTS", {"4h": 10})
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of, timeframes=("4h",))
        assert result["status"] == "PUBLISHED"
        stored = read_multi_timeframe_gold(conn, build_id=str(result["build_id"]))
        payload = stored["payload"]
        assert isinstance(payload, dict)
        four_hour = payload["timeframes_features"]["4h"]
        assert four_hour["interval_minutes"] == 240
        assert four_hour["required_buckets"] == 10
        assert four_hour["completed_buckets"] == 10
        assert stored["decision_eligibility_asserted"] is False
    finally:
        conn.close()

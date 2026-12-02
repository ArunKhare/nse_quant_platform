from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta

import duckdb
import pytest

import nse_quant.data_platform.medallion_har_rv_gold as har_gold
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _seed(conn: duckdb.DuckDBPyConnection, *, gap_session: int | None = None) -> datetime:
    calendar = NSETradingCalendar()
    days = (date(2026, 11, 26), date(2026, 11, 27), date(2026, 11, 30))
    sessions = [calendar.session_for_date(day) for day in days]
    assert all(session is not None for session in sessions)
    conn.execute('CREATE SCHEMA "silver"')
    conn.execute(
        """
        CREATE TABLE "silver"."market_candles_1m" (
            source_observation_id VARCHAR, revision_id VARCHAR,
            payload_hash VARCHAR, capture_event_id VARCHAR, envelope_hash VARCHAR,
            capture_session_id VARCHAR, source_record_id VARCHAR, candle_ts TIMESTAMPTZ,
            received_at TIMESTAMPTZ, recorded_at TIMESTAMPTZ, job_id VARCHAR,
            source_payload BLOB, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
            volume BIGINT, symbol VARCHAR, instrument_token BIGINT, "interval" VARCHAR,
            source VARCHAR, origin_kind VARCHAR, publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    rows = []
    for session_index, session in enumerate(sessions):
        assert session is not None
        for minute_index in range(375):
            if gap_session == session_index and minute_index == 100:
                continue
            timestamp = session.opens_at + timedelta(minutes=minute_index)
            price = 100.0 + session_index + minute_index * 0.001
            identity = f"{session.session_date.isoformat()}-{minute_index:03d}"
            source_id = _sha(identity.encode())
            event_id = _sha((identity + ":event").encode())
            envelope_hash = _sha((identity + ":envelope").encode())
            payload = _canonical({
                "date": timestamp.isoformat(), "symbol": "RELIANCE",
                "instrument_token": 738561, "interval": "1m",
                "open": price, "high": price + 0.5, "low": price - 0.5,
                "close": price + 0.1, "volume": 1000,
            })
            payload_hash = _sha(payload)
            revision_id = _sha((source_id + payload_hash).encode())
            recorded = timestamp + timedelta(minutes=1)
            rows.append((
                source_id, revision_id, payload_hash, event_id, envelope_hash,
                f"capture-{session.session_date.isoformat()}", f"record-{identity}",
                timestamp, recorded, recorded, "source-job", payload, price,
                price + 0.5, price - 0.5, price + 0.1, 1000, "RELIANCE",
                738561, "1m", "kite_rest_historical", "historical_import", False, False,
            ))
    conn.executemany(
        """
        INSERT INTO "silver"."market_candles_1m"
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        rows,
    )
    assert sessions[-1] is not None
    return sessions[-1].closes_at + timedelta(seconds=2)


def _patch_history(monkeypatch) -> None:
    monkeypatch.setattr(har_gold, "SESSION_COUNT", 3)
    monkeypatch.setattr(har_gold, "MINIMUM_DAILY_OBSERVATIONS", 2)
    monkeypatch.setattr(
        har_gold,
        "calibrate_har_rv_forecast_errors",
        lambda _values: {
            "method": "rolling_origin_absolute_annualized_variance_error",
            "version": har_gold.HAR_RV_CALIBRATION_VERSION,
            "minimum_samples": har_gold.CALIBRATION_MINIMUM_SAMPLES,
            "samples": 30,
            "horizon_sessions": 21,
            "error_quantile": 0.90,
            "gate_margin_eligible": True,
            "diagnostic_only": False,
            "reason": None,
            "absolute_error_p90": 0.012,
            "mean_absolute_error": 0.008,
        },
    )
    monkeypatch.setattr(
        har_gold,
        "forecast_har_rv_30d",
        lambda _values: (
            0.2,
            {
                "method": "har_rv_5m_intraday_plus_overnight",
                "forecast_annualized_volatility": 0.2,
                "diagnostic_only": True,
                "gate_eligible": False,
            },
        ),
    )


def _build(conn: duckdb.DuckDBPyConnection, as_of: datetime) -> dict[str, object]:
    return har_gold.publish_har_rv_gold(
        conn, symbol="RELIANCE", instrument_token=738561, as_of=as_of,
        evaluated_at=as_of + timedelta(seconds=1), calendar=NSETradingCalendar(),
        actor_id="test", code_revision="test-revision",
    )


def test_har_rv_gold_publishes_native_daily_rv_and_replays(monkeypatch) -> None:
    _patch_history(monkeypatch)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of)
        assert result["status"] == "PUBLISHED"
        assert result["decision_eligibility_asserted"] is False
        build_id = str(result["build_id"])
        stored = har_gold.read_har_rv_gold(conn, build_id=build_id)
        payload = stored["payload"]
        assert isinstance(payload, dict)
        assert payload["daily_rv"]["observation_count"] == 2
        assert payload["har_rv_forecast"]["forecast_annualized_volatility"] == 0.2
        assert payload["calibration"]["absolute_error_p90"] == 0.012
        assert payload["calibration"]["gate_margin_eligible"] is True
        assert payload["source"]["legacy_captured_rv_used"] is False
        assert stored["source_row_count"] == 3 * 375
        replay = har_gold.replay_har_rv_gold(
            conn, build_id=build_id, calendar=NSETradingCalendar(),
            actor_id="test", code_revision="test-revision",
        )
        assert replay["status"] == "REPLAYED"
        assert replay["build_id"] == build_id
        assert _build(conn, as_of)["status"] == "ALREADY_PUBLISHED"
    finally:
        conn.close()


def test_har_rv_gold_fails_closed_on_incomplete_session(monkeypatch) -> None:
    _patch_history(monkeypatch)
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(conn, gap_session=2)
        result = _build(conn, as_of)
        assert result["status"] == "INCOMPLETE_SOURCE_COVERAGE"
        assert result["decision_eligibility_asserted"] is False
        row = conn.execute('SELECT count(*) FROM "gold"."har_rv_builds_v2"').fetchone()
        assert row is not None
        assert row[0] == 0
    finally:
        conn.close()


def test_har_rv_gold_does_not_publish_when_model_is_unavailable(monkeypatch) -> None:
    monkeypatch.setattr(har_gold, "SESSION_COUNT", 3)
    monkeypatch.setattr(har_gold, "MINIMUM_DAILY_OBSERVATIONS", 2)
    monkeypatch.setattr(
        har_gold, "forecast_har_rv_30d",
        lambda _values: (None, {"diagnostic_only": True, "gate_eligible": False}),
    )
    conn = duckdb.connect(":memory:")
    try:
        as_of = _seed(conn)
        result = _build(conn, as_of)
        assert result["status"] == "HAR_MODEL_UNAVAILABLE"
        row = conn.execute('SELECT count(*) FROM "gold"."har_rv_builds_v2"').fetchone()
        assert row is not None
        assert row[0] == 0
    finally:
        conn.close()


def test_har_rv_gold_reader_rejects_payload_tampering(monkeypatch) -> None:
    _patch_history(monkeypatch)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of)
        build_id = str(result["build_id"])
        conn.execute(
            'UPDATE "gold"."har_rv_builds_v2" SET payload=? WHERE build_id=?',
            [b"{}", build_id],
        )
        with pytest.raises(har_gold.HARRVGoldRejected, match="INTEGRITY_FAILURE"):
            har_gold.read_har_rv_gold(conn, build_id=build_id)
    finally:
        conn.close()


def test_har_rv_gold_does_not_publish_without_minimum_calibration_samples(monkeypatch) -> None:
    _patch_history(monkeypatch)
    monkeypatch.setattr(
        har_gold,
        "calibrate_har_rv_forecast_errors",
        lambda _values: {
            "version": har_gold.HAR_RV_CALIBRATION_VERSION,
            "samples": har_gold.CALIBRATION_MINIMUM_SAMPLES - 1,
            "gate_margin_eligible": False,
            "diagnostic_only": True,
            "absolute_error_p90": 0.012,
        },
    )
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        as_of = _seed(conn)
        result = _build(conn, as_of)
        assert result["status"] == "HAR_CALIBRATION_UNAVAILABLE"
        assert result["decision_eligibility_asserted"] is False
        row = conn.execute(
            'SELECT count(*) FROM "gold"."har_rv_builds_v2"'
        ).fetchone()
        assert row is not None
        assert row[0] == 0
    finally:
        conn.close()

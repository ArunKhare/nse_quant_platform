from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.medallion_return_windows_gold import (
    ReturnWindowPolicy,
    ReturnWindowsGoldRejected,
    publish_return_windows_gold,
    read_return_windows_gold,
    replay_return_windows_gold,
)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _connection():
    conn = duckdb.connect(":memory:")
    AuditLedger(conn).initialize()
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
    return conn


def _seed(conn, *, count: int = 8, gap_at: int | None = None) -> datetime:
    start = datetime(2026, 12, 10, 9, 15, tzinfo=UTC)
    rows = []
    for index in range(count):
        if index == gap_at:
            continue
        timestamp = start + timedelta(minutes=index)
        identity = f"RELIANCE:{timestamp.isoformat()}"
        source_id = _sha(identity.encode())
        event_id = _sha((identity + ":event").encode())
        envelope_hash = _sha((identity + ":envelope").encode())
        price = 100.0 + index
        payload = _canonical({
            "date": timestamp.isoformat(), "symbol": "RELIANCE",
            "instrument_token": 738561, "interval": "1m",
            "open": price, "high": price + 1, "low": price - 1,
            "close": price + 0.5, "volume": 1000,
        })
        payload_hash = _sha(payload)
        revision_id = _sha((source_id + payload_hash).encode())
        received = timestamp + timedelta(seconds=2)
        recorded = timestamp + timedelta(minutes=1)
        rows.append((
            source_id, revision_id, event_id, envelope_hash, payload_hash,
            "capture-001", f"record-{index}", "kite_rest_historical",
            "historical_import", "RELIANCE", 738561, "1m", timestamp,
            price, price + 1, price - 1, price + 0.5, 1000, None, payload,
            revision_id, received, received, recorded, "source-job", False, False,
        ))
    conn.executemany(
        'INSERT INTO "silver"."market_candles_1m" '
        'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        rows,
    )
    return start + timedelta(minutes=count, seconds=5)


def _publish(conn, as_of):
    return publish_return_windows_gold(
        conn, symbol="RELIANCE", instrument_token=738561,
        policy=ReturnWindowPolicy(window_returns=3, cadence_microseconds=60_000_000),
        as_of=as_of, evaluated_at=as_of + timedelta(seconds=1),
        actor_id="test", code_revision="a" * 40,
    )


def test_native_return_windows_gold_builds_exact_outputs_and_replays():
    conn = _connection()
    try:
        as_of = _seed(conn)
        result = _publish(conn, as_of)
        assert result["status"] == "PUBLISHED"
        assert result["decision_eligibility_asserted"] is False
        stored = read_return_windows_gold(conn, build_id=str(result["build_id"]))
        observations = stored["payload"]["observations"]
        assert len(observations) == 8
        assert [row["status"] for row in observations[:3]] == ["UNAVAILABLE"] * 3
        assert observations[3]["status"] == "COMPUTED_RESEARCH_WINDOW"
        assert observations[3]["sum_squared_simple_returns"] is not None
        assert observations[3]["mean_squared_simple_returns"] is not None
        assert all(row["decision_eligibility_asserted"] is False for row in observations)
        replay = replay_return_windows_gold(
            conn, build_id=str(result["build_id"]), actor_id="test", code_revision="a" * 40,
        )
        assert replay["status"] == "REPLAYED"
    finally:
        conn.close()


def test_native_return_windows_gold_marks_cadence_gaps_unavailable():
    conn = _connection()
    try:
        as_of = _seed(conn, count=8, gap_at=4)
        result = _publish(conn, as_of)
        stored = read_return_windows_gold(conn, build_id=str(result["build_id"]))
        observations = stored["payload"]["observations"]
        assert observations[4]["status"] == "UNAVAILABLE"
        assert "ELAPSED_CADENCE_MISMATCH" in observations[4]["reason_codes"]
        last_observation = observations[-1]
        assert last_observation["source_ordinal"] == len(observations) - 1
        assert last_observation["status"] == "UNAVAILABLE"
        assert "ELAPSED_CADENCE_MISMATCH" in last_observation["reason_codes"]
    finally:
        conn.close()


def test_native_return_windows_gold_rejects_unsupported_policy_and_tampering():
    conn = _connection()
    try:
        as_of = _seed(conn)
        with pytest.raises(ReturnWindowsGoldRejected, match="EXPLICIT_BOUNDED"):
            ReturnWindowPolicy(window_returns=1, cadence_microseconds=60_000_000)
        result = _publish(conn, as_of)
        build_id = str(result["build_id"])
        conn.execute(
            'UPDATE "gold"."return_windows_builds" SET payload=? WHERE build_id=?',
            [b"{}", build_id],
        )
        with pytest.raises(ReturnWindowsGoldRejected, match="INTEGRITY_FAILURE"):
            read_return_windows_gold(conn, build_id=build_id)
    finally:
        conn.close()


def test_native_return_windows_gold_is_provider_neutral_at_silver_boundary():
    conn = _connection()
    try:
        as_of = _seed(conn)
        conn.execute(
            'UPDATE "silver"."market_candles_1m" SET source=?',
            ["alternate_historical_provider"],
        )
        result = _publish(conn, as_of)
        assert result["status"] == "PUBLISHED"
        stored = read_return_windows_gold(conn, build_id=str(result["build_id"]))
        assert stored["payload"]["source_interval"] == "1m"
        assert stored["decision_eligibility_asserted"] is False
    finally:
        conn.close()

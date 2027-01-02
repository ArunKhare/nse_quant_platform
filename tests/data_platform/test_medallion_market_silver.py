import json
from dataclasses import replace
from datetime import UTC, datetime

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent
from nse_quant.data_platform.medallion_market_silver import (
    initialize_market_silver,
    normalize_kite_session,
)


@pytest.fixture
def connection(tmp_path):
    conn = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    AuditLedger(conn).initialize()
    conn.execute(
        """
        CREATE SCHEMA bronze;
        CREATE TABLE bronze.event_variants (
            capture_event_id VARCHAR,
            envelope_hash VARCHAR,
            payload BLOB,
            payload_hash VARCHAR,
            capture_session_id VARCHAR,
            source_record_id VARCHAR,
            received_at TIMESTAMPTZ,
            exchange_ts TIMESTAMPTZ,
            payload_format VARCHAR,
            source VARCHAR,
            ingest_sequence BIGINT,
            envelope_json VARCHAR,
            origin_kind VARCHAR
        )
        """
    )
    yield conn
    conn.close()


def _event(*, token: int = 738561, price: float = 125.5) -> BronzeEvent:
    received = datetime(2026, 11, 30, 9, 15, tzinfo=UTC)
    payload = json.dumps(
        {
            "instrument_token": token,
            "last_price": price,
            "exchange_timestamp": "2026-11-30T09:15:00+00:00",
            "ohlc": {"open": 124.0, "high": 126.0, "low": 123.5, "close": 125.0},
            "volume": 1200,
            "oi": 400,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    return BronzeEvent(
        source="kite_websocket",
        capture_session_id="session-001",
        source_record_id="frame-000000000001",
        received_at=received,
        payload=payload,
        payload_format="kite_decoded_tick_json@1",
        origin_kind="live_provider",
        instrument_ref=f"NSE:RELIANCE:SPOT:{token}",
    )


def _insert(conn, event: BronzeEvent) -> None:
    conn.execute(
        "INSERT INTO bronze.event_variants VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            event.capture_event_id,
            event.envelope_hash,
            event.payload,
            event.payload_hash,
            event.capture_session_id,
            event.source_record_id,
            event.received_at,
            event.exchange_ts,
            event.payload_format,
            event.source,
            1,
            event.envelope_json,
            event.origin_kind,
        ],
    )


def _parent(ledger: AuditLedger) -> str:
    job = ledger.plan_job(
        command_name="medallion.ingest_kite_session@1",
        actor_id="test",
        scope_ref="sha256:" + "a" * 64,
        code_revision="b" * 40,
        config_hash="c" * 64,
    )
    return job


def test_normalizes_exact_live_tick_into_medallion_silver(connection) -> None:
    event = _event()
    _insert(connection, event)
    parent = _parent(AuditLedger(connection))

    with AuditLedger(connection).execution(parent):
        result = normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )

    assert result["status"] == "NORMALIZED"
    assert result["source_observations"] == 1
    row = connection.execute(
        """
        SELECT capture_event_id, payload_hash, instrument_token, instrument_ref, last_price,
               open_price, high_price, low_price, close_price, volume, oi,
               source_payload, publication_asserted, decision_eligibility_asserted
        FROM silver.market_observations
        """
    ).fetchall()
    assert len(row) == 1
    assert row[0][:11] == (
        event.capture_event_id,
        event.payload_hash,
        738561,
        "NSE:RELIANCE:SPOT:738561",
        125.5,
        124.0,
        126.0,
        123.5,
        125.0,
        1200,
        400,
    )
    assert bytes(row[0][11]) == event.payload
    assert row[0][12:] == (False, False)


@pytest.mark.parametrize(
    "instrument_ref",
    [
        "NFO:NIFTY:FUT:2026-12-31:738561",
        "NFO:NIFTY:OPT:2026-12-31:25000:CE:738561",
    ],
)
def test_normalizes_canonical_derivative_instrument_identity(connection, instrument_ref: str) -> None:
    event = replace(_event(), instrument_ref=instrument_ref)
    _insert(connection, event)
    parent = _parent(AuditLedger(connection))
    with AuditLedger(connection).execution(parent):
        normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )
    assert connection.execute(
        "SELECT instrument_ref FROM silver.market_observations"
    ).fetchone() == (instrument_ref,)


def test_rejects_canonical_instrument_token_mismatch(connection) -> None:
    event = BronzeEvent(
        source="kite_websocket",
        capture_session_id="session-001",
        source_record_id="frame-000000000001",
        received_at=datetime(2026, 11, 30, 9, 15, tzinfo=UTC),
        payload=json.dumps({"instrument_token": 738561, "last_price": 125.5}).encode(),
        payload_format="kite_decoded_tick_json@1",
        origin_kind="live_provider",
        instrument_ref="NSE:RELIANCE:SPOT:999",
    )
    _insert(connection, event)
    parent = _parent(AuditLedger(connection))
    with AuditLedger(connection).execution(parent), pytest.raises(
        ValueError, match="INSTRUMENT_REFERENCE_INVALID"
    ):
        normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )
    assert connection.execute(
        "SELECT count(*) FROM silver.market_observations"
    ).fetchone() == (0,)


def test_market_silver_v2_schema_migrates_additive_instrument_reference(tmp_path) -> None:
    conn = duckdb.connect(str(tmp_path / "legacy-medallion.duckdb"))
    try:
        conn.execute(
            """
            CREATE SCHEMA silver;
            CREATE TABLE silver.market_observation_schema_versions (
                version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL
            );
            INSERT INTO silver.market_observation_schema_versions
            VALUES (1, 'medallion-market-silver@2');
            CREATE TABLE silver.market_observations (capture_event_id VARCHAR PRIMARY KEY);
            """
        )
        initialize_market_silver(conn)
        columns = {
            row[1]
            for row in conn.execute(
                "PRAGMA table_info('silver.market_observations')"
            ).fetchall()
        }
        assert "instrument_ref" in columns
        assert conn.execute(
            "SELECT version, definition FROM silver.market_observation_schema_versions"
        ).fetchone() == (2, "medallion-market-silver@3")
    finally:
        conn.close()


def test_rejects_invalid_tick_without_partial_silver_write(connection) -> None:
    event = _event(token=0)
    _insert(connection, event)
    parent = _parent(AuditLedger(connection))

    with AuditLedger(connection).execution(parent), pytest.raises(ValueError, match="INSTRUMENT_TOKEN_INVALID"):
        normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )

    assert connection.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema='silver' AND table_name='market_observations'"
    ).fetchone() == (1,)
    assert connection.execute("SELECT count(*) FROM silver.market_observations").fetchone() == (0,)


def test_exact_retry_does_not_duplicate_source_observation(connection) -> None:
    event = _event()
    _insert(connection, event)
    ledger = AuditLedger(connection)
    parent = _parent(ledger)
    with ledger.execution(parent):
        normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )
    # A second normalization attempt is separately audited and remains idempotent.
    parent2 = _parent(ledger)
    with ledger.execution(parent2):
        normalize_kite_session(
            connection,
            capture_session_id="session-001",
            parent_job_id=parent2,
            actor_id="medallion_owner",
            code_revision="d" * 40,
        )
    assert connection.execute("SELECT count(*) FROM silver.market_observations").fetchone() == (1,)



def test_replays_core_silver_from_unified_bronze_after_base_prune(connection) -> None:
    event = _event()
    _insert(connection, event)
    connection.execute(
        """
        CREATE TABLE bronze.archive_parquet_rows AS
        SELECT * FROM bronze.event_variants
        """
    )
    connection.execute("DELETE FROM bronze.event_variants")
    connection.execute(
        """
        CREATE VIEW bronze.event_variants_unified AS
        SELECT * FROM bronze.event_variants
        UNION ALL BY NAME
        SELECT * FROM bronze.archive_parquet_rows
        """
    )
    parent = _parent(AuditLedger(connection))

    without_fallback = normalize_kite_session(
        connection,
        capture_session_id="session-001",
        parent_job_id=parent,
        actor_id="medallion_owner",
        code_revision="d" * 40,
    )
    assert without_fallback["status"] == "NORMALIZED"
    assert without_fallback["source_observations"] == 0

    parent_with_fallback = _parent(AuditLedger(connection))
    result = normalize_kite_session(
        connection,
        capture_session_id="session-001",
        parent_job_id=parent_with_fallback,
        actor_id="medallion_owner",
        code_revision="d" * 40,
        replay_unified_fallback=True,
        replay_allow_kite_source=True,
    )

    assert result["status"] == "NORMALIZED"
    assert result["source_observations"] == 1
    assert connection.execute(
        "SELECT capture_event_id, instrument_ref FROM silver.market_observations"
    ).fetchall() == [(event.capture_event_id, "NSE:RELIANCE:SPOT:738561")]

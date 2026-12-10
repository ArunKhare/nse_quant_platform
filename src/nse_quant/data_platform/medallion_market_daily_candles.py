"""Canonical provider-captured daily candle normalization into Medallion Silver."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp

VERSION = "medallion-market-candles-1d@1"
COMMAND = "medallion.normalize_historical_candles_1d@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"
PAYLOAD_FORMAT = "kite_historical_candle_json@1"
MAX_ROWS = 100_000
MAX_PAYLOAD = 1_048_576


class HistoricalDailyCandleRejected(ValueError):
    """Provider daily candle source or Silver normalization was rejected."""


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _number(value: object, field: str, *, positive: bool = True) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise HistoricalDailyCandleRejected(f"HISTORICAL_DAILY_CANDLE_{field.upper()}_INVALID")
    number = float(value)
    if not math.isfinite(number) or (positive and number <= 0):
        raise HistoricalDailyCandleRejected(f"HISTORICAL_DAILY_CANDLE_{field.upper()}_INVALID")
    return number


def initialize_market_candles_1d_silver(conn: Any) -> None:
    """Initialize the separately versioned provider daily-candle dataset."""
    conn.execute('CREATE SCHEMA IF NOT EXISTS "silver"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."market_candle_1d_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute(
        'SELECT version, definition FROM "silver"."market_candle_1d_schema_versions"'
    ).fetchall()
    if versions and versions != [(1, VERSION)]:
        raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_SCHEMA_UNSUPPORTED")
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."market_candles_1d" ('
        "source_observation_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL, "
        "capture_event_id VARCHAR NOT NULL, envelope_hash VARCHAR NOT NULL, "
        "payload_hash VARCHAR NOT NULL, capture_session_id VARCHAR NOT NULL, "
        "source_record_id VARCHAR NOT NULL, source VARCHAR NOT NULL, origin_kind VARCHAR NOT NULL, "
        "symbol VARCHAR NOT NULL, instrument_token BIGINT NOT NULL, \"interval\" VARCHAR NOT NULL, "
        "candle_ts TIMESTAMPTZ NOT NULL, open DOUBLE NOT NULL, high DOUBLE NOT NULL, "
        "low DOUBLE NOT NULL, close DOUBLE NOT NULL, volume BIGINT NOT NULL, oi BIGINT, "
        "source_payload BLOB NOT NULL, source_revision VARCHAR NOT NULL, "
        "received_at TIMESTAMPTZ NOT NULL, normalized_at TIMESTAMPTZ NOT NULL, "
        "recorded_at TIMESTAMPTZ NOT NULL, job_id VARCHAR NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "PRIMARY KEY (source_observation_id, revision_id))"
    )
    if not versions:
        if conn.execute('SELECT 1 FROM "silver"."market_candles_1d" LIMIT 1').fetchone():
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "silver"."market_candle_1d_schema_versions" VALUES (1, ?)',
            [VERSION],
        )


def normalize_historical_daily_candle_session(
    conn: Any,
    *,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    """Normalize a sealed Kite daily-candle session, preserving exact source pins."""
    if not all(
        isinstance(value, str) and value.strip()
        for value in (capture_session_id, parent_job_id, actor_id, code_revision)
    ):
        raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_IDENTITY_REQUIRED")
    initialize_market_candles_1d_silver(conn)
    ledger = AuditLedger(conn)
    ledger.register_contract(
        DatasetContract(
            name="silver.market_candles_1d",
            version="1",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("source_observation_id", "revision_id"),
            required_columns=(
                "source_observation_id", "revision_id", "recorded_at",
                "capture_event_id", "envelope_hash", "payload_hash",
                "received_at", "candle_ts", "instrument_token",
            ),
            owner="medallion_market_candles_1d",
        )
    )
    bronze = conn.execute(
        'SELECT capture_event_id, envelope_hash, payload, payload_hash, '
        'source_record_id, received_at, exchange_ts, payload_format, '
        'envelope_json, source, origin_kind '
        'FROM "bronze"."event_variants" WHERE capture_session_id=? '
        'AND source=? ORDER BY ingest_sequence',
        [capture_session_id, SOURCE],
    ).fetchall()
    selected = [row for row in bronze if row[7] == PAYLOAD_FORMAT]
    if len(selected) > MAX_ROWS:
        raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_SESSION_ROW_BOUND")
    normalized: list[tuple[object, ...]] = []
    lineage: list[tuple[str, str, str]] = []
    for (
        event_id, envelope_hash, payload_value, payload_hash, record_id,
        received_value, exchange_value, payload_format, envelope_json, source, origin_kind,
    ) in selected:
        payload = bytes(payload_value)
        if not 0 < len(payload) <= MAX_PAYLOAD or _sha(payload) != payload_hash:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_BRONZE_PAYLOAD_INTEGRITY_FAILURE")
        if source != SOURCE or origin_kind != ORIGIN_KIND or payload_format != PAYLOAD_FORMAT:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_SOURCE_ORIGIN_INVALID")
        if _sha(envelope_json.encode()) != envelope_hash:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_ENVELOPE_HASH_MISMATCH")
        try:
            envelope = json.loads(envelope_json)
            candle = json.loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_JSON_INVALID") from None
        expected_event_id = _sha(_canonical([source, capture_session_id, record_id]).encode())
        if (
            not isinstance(envelope, dict)
            or not isinstance(candle, dict)
            or envelope.get("capture_session_id") != capture_session_id
            or envelope.get("source_record_id") != record_id
            or envelope.get("source") != source
            or envelope.get("payload_hash") != payload_hash
            or envelope.get("payload_format") != payload_format
            or envelope.get("origin_kind") != origin_kind
            or event_id != expected_event_id
        ):
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_ENVELOPE_IDENTITY_MISMATCH")
        symbol = candle.get("symbol")
        token = candle.get("instrument_token")
        if not isinstance(symbol, str) or not symbol.strip() or type(token) is not int or token <= 0:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_INSTRUMENT_INVALID")
        if candle.get("interval") != "day":
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_INTERVAL_INVALID")
        expected_ref = f"NSE:{symbol}:{token}:day"
        if envelope.get("instrument_ref") != expected_ref:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_INSTRUMENT_REF_MISMATCH")
        candle_ts = normalize_kite_rest_timestamp(candle.get("date"), field="date")
        received_at = normalize_kite_rest_timestamp(received_value, field="received_at")
        exchange_ts = normalize_kite_rest_timestamp(exchange_value, field="exchange_ts")
        if candle_ts is None or received_at is None or exchange_ts is None or candle_ts != exchange_ts:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_CLOCK_MISMATCH")
        open_price = _number(candle.get("open"), "open")
        high_price = _number(candle.get("high"), "high")
        low_price = _number(candle.get("low"), "low")
        close_price = _number(candle.get("close"), "close")
        if (
            high_price < max(open_price, close_price, low_price)
            or low_price > min(open_price, close_price, high_price)
        ):
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_OHLC_INCONSISTENT")
        volume = candle.get("volume")
        oi = candle.get("oi")
        if type(volume) is not int or volume < 0:
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_VOLUME_INVALID")
        if oi is not None and (type(oi) is not int or oi < 0):
            raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_OI_INVALID")
        source_observation_id = _sha(
            _canonical([SOURCE, "NSE", symbol, token, "day", candle_ts.isoformat()]).encode()
        )
        revision_id = _sha(_canonical([VERSION, source_observation_id, payload_hash]).encode())
        lineage.append((event_id, envelope_hash, payload_hash))
        normalized.append((
            source_observation_id, revision_id, event_id, envelope_hash, payload_hash,
            capture_session_id, record_id, SOURCE, ORIGIN_KIND, symbol, token, "day",
            candle_ts, open_price, high_price, low_price, close_price, volume, oi,
            payload, revision_id, received_at,
        ))
    lineage_hash = _sha(_canonical(lineage).encode())
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + _sha(capture_session_id.encode()),
        code_revision=code_revision,
        parent_job_id=parent_job_id,
        config_hash=lineage_hash,
    )
    with ledger.execution(job):
        conn.execute("BEGIN TRANSACTION")
        try:
            for row in normalized:
                existing = conn.execute(
                    'SELECT payload_hash, capture_event_id FROM "silver"."market_candles_1d" '
                    "WHERE source_observation_id=? AND revision_id=?",
                    [row[0], row[1]],
                ).fetchone()
                if existing is not None:
                    if existing[0] != row[4]:
                        raise HistoricalDailyCandleRejected("MEDALLION_MARKET_CANDLE_1D_IMMUTABLE_CONFLICT")
                    continue
                conn.execute(
                    'INSERT INTO "silver"."market_candles_1d" VALUES '
                    '(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    [*row, datetime.now(UTC), datetime.now(UTC), job, False, False],
                )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "candles": len(normalized),
        "lineage_sha256": lineage_hash,
        "job_id": job,
        "decision_eligibility_asserted": False,
    }

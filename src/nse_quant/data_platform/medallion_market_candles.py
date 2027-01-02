"""Canonical provider-captured candle normalization into Medallion Silver."""

from __future__ import annotations

import hashlib
import logging
import math
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pyarrow as pa

from nse_quant.data_platform import json_codec
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.json_codec import (
    sha256_hex,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp

logger = logging.getLogger(__name__)

VERSION = "medallion-market-candles-1m@1"
COMMAND = "medallion.normalize_historical_candles_1m@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"
PAYLOAD_FORMAT = "kite_historical_candle_json@1"
MAX_ROWS = 2_000_000
MAX_PAYLOAD = 1_048_576

_WRITE_BATCH_ROWS = 100_000
_EXPECTED_CANDLE_COLUMNS = (
    "source_observation_id",
    "revision_id",
    "capture_event_id",
    "envelope_hash",
    "payload_hash",
    "capture_session_id",
    "source_record_id",
    "source",
    "origin_kind",
    "symbol",
    "instrument_token",
    "interval",
    "candle_ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "oi",
    "source_payload",
    "source_revision",
    "received_at",
    "normalized_at",
    "recorded_at",
    "job_id",
    "publication_asserted",
    "decision_eligibility_asserted",
)
_CANDLE_STAGE_SCHEMA = pa.schema(
    [
        ("source_observation_id", pa.string()),
        ("revision_id", pa.string()),
        ("capture_event_id", pa.string()),
        ("envelope_hash", pa.string()),
        ("payload_hash", pa.string()),
        ("capture_session_id", pa.string()),
        ("source_record_id", pa.string()),
        ("source", pa.string()),
        ("origin_kind", pa.string()),
        ("symbol", pa.string()),
        ("instrument_token", pa.int64()),
        ("interval", pa.string()),
        ("candle_ts", pa.timestamp("us", tz="UTC")),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.int64()),
        ("oi", pa.int64()),
        ("source_payload", pa.binary()),
        ("source_revision", pa.string()),
        ("received_at", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass(frozen=True)
class _CandleDatasetSpec:
    version: str
    command: str
    source: str
    origin_kind: str
    payload_format: str
    interval: str
    max_rows: int
    max_payload: int
    schema_table: str
    data_table: str
    contract_name: str
    owner: str
    include_interval_in_obs_id: bool
    decision_key: str
    error_cls: type[ValueError]
    err_prefix: str
    field_err_prefix: str
    err_interval: str


_SPEC_1M = _CandleDatasetSpec(
    version=VERSION,
    command=COMMAND,
    source=SOURCE,
    origin_kind=ORIGIN_KIND,
    payload_format=PAYLOAD_FORMAT,
    interval="1m",
    max_rows=MAX_ROWS,
    max_payload=MAX_PAYLOAD,
    schema_table="market_candle_1m_schema_versions",
    data_table="market_candles_1m",
    contract_name="silver.market_candles_1m",
    owner="medallion_market_candles",
    include_interval_in_obs_id=False,
    decision_key="decision_eligible",
    error_cls=ValueError,
    err_prefix="MEDALLION_MARKET_CANDLE_",
    field_err_prefix="HISTORICAL_CANDLE_",
    err_interval="MEDALLION_MARKET_CANDLE_INTERVAL_NOT_CANONICAL",
)


def _sha(raw: bytes) -> str:
    return sha256_hex(raw)


def _canonical(value: object) -> bytes:
    return json_codec.canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _is_plain_ascii_json(value: str) -> bool:
    return value.isascii() and all(ord(ch) >= 0x20 and ch not in {'"', "\\"} for ch in value)


def _number(value: object, field: str, *, spec: _CandleDatasetSpec) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise spec.error_cls(f"{spec.field_err_prefix}{field.upper()}_INVALID")
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise spec.error_cls(f"{spec.field_err_prefix}{field.upper()}_INVALID")
    return number


def _flush_columnar_batch(cols: list[list[Any]]) -> pa.RecordBatch:
    arrays = [pa.array(col, type=field.type) for col, field in zip(cols, _CANDLE_STAGE_SCHEMA, strict=True)]
    for col in cols:
        col.clear()
    return pa.RecordBatch.from_arrays(arrays, schema=_CANDLE_STAGE_SCHEMA)


def initialize_candle_silver(conn: Any, *, spec: _CandleDatasetSpec) -> None:
    """Initialize and schema-check a versioned provider candle Silver table."""
    conn.execute('CREATE SCHEMA IF NOT EXISTS "silver"')
    conn.execute(
        f'CREATE TABLE IF NOT EXISTS "silver"."{spec.schema_table}" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute(f'SELECT version, definition FROM "silver"."{spec.schema_table}"').fetchall()
    if versions and versions != [(1, spec.version)]:
        raise spec.error_cls(f"{spec.err_prefix}SCHEMA_UNSUPPORTED")
    conn.execute(
        f'CREATE TABLE IF NOT EXISTS "silver"."{spec.data_table}" ('
        "source_observation_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL, "
        "capture_event_id VARCHAR NOT NULL, envelope_hash VARCHAR NOT NULL, "
        "payload_hash VARCHAR NOT NULL, capture_session_id VARCHAR NOT NULL, "
        "source_record_id VARCHAR NOT NULL, source VARCHAR NOT NULL, origin_kind VARCHAR NOT NULL, "
        'symbol VARCHAR NOT NULL, instrument_token BIGINT NOT NULL, "interval" VARCHAR NOT NULL, '
        "candle_ts TIMESTAMPTZ NOT NULL, open DOUBLE NOT NULL, high DOUBLE NOT NULL, "
        "low DOUBLE NOT NULL, close DOUBLE NOT NULL, volume BIGINT NOT NULL, oi BIGINT, "
        "source_payload BLOB NOT NULL, source_revision VARCHAR NOT NULL, "
        "received_at TIMESTAMPTZ NOT NULL, normalized_at TIMESTAMPTZ NOT NULL, "
        "recorded_at TIMESTAMPTZ NOT NULL, job_id VARCHAR NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "PRIMARY KEY (source_observation_id, revision_id))"
    )
    actual_columns = tuple(
        str(row[1]) for row in conn.execute(f"PRAGMA table_info('silver.{spec.data_table}')").fetchall()
    )
    if actual_columns != _EXPECTED_CANDLE_COLUMNS:
        raise spec.error_cls(f"{spec.err_prefix}SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute(f'SELECT 1 FROM "silver"."{spec.data_table}" LIMIT 1').fetchone():
            raise spec.error_cls(f"{spec.err_prefix}PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            f'INSERT INTO "silver"."{spec.schema_table}" VALUES (1, ?)',
            [spec.version],
        )


def normalize_candle_session(
    conn: Any,
    *,
    spec: _CandleDatasetSpec,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    allow_unified_fallback: bool = False,
) -> dict[str, object]:
    """Normalize a sealed Kite candle session into Silver with Arrow bulk staging."""
    started = time.perf_counter()
    if not all(
        isinstance(value, str) and value.strip()
        for value in (capture_session_id, parent_job_id, actor_id, code_revision)
    ):
        raise spec.error_cls(f"{spec.err_prefix}IDENTITY_REQUIRED")

    initialize_candle_silver(conn, spec=spec)
    ledger = AuditLedger(conn)
    ledger.initialize()
    ledger.register_contract(
        DatasetContract(
            name=spec.contract_name,
            version="1",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("source_observation_id", "revision_id"),
            required_columns=(
                "source_observation_id",
                "revision_id",
                "recorded_at",
                "capture_event_id",
                "envelope_hash",
                "payload_hash",
                "received_at",
                "candle_ts",
                "instrument_token",
            ),
            owner=spec.owner,
        )
    )

    fetch_started = time.perf_counter()
    selected = conn.execute(
        "SELECT capture_event_id, envelope_hash, payload, payload_hash, "
        "source_record_id, received_at, exchange_ts, payload_format, "
        "envelope_json, source, origin_kind "
        'FROM "bronze"."event_variants" '
        "WHERE capture_session_id=? AND source=? AND payload_format=? "
        "ORDER BY ingest_sequence LIMIT ?",
        [capture_session_id, spec.source, spec.payload_format, spec.max_rows + 1],
    ).fetchall()
    if not selected and allow_unified_fallback:
        selected = conn.execute(
            "SELECT capture_event_id, envelope_hash, payload, payload_hash, "
            "source_record_id, received_at, exchange_ts, payload_format, "
            "envelope_json, source, origin_kind "
            'FROM "bronze"."event_variants_unified" '
            "WHERE capture_session_id=? AND source=? AND payload_format=? "
            "ORDER BY ingest_sequence LIMIT ?",
            [capture_session_id, spec.source, spec.payload_format, spec.max_rows + 1],
        ).fetchall()
    if len(selected) > spec.max_rows:
        raise spec.error_cls(f"{spec.err_prefix}SESSION_ROW_BOUND")
    fetch_ms = (time.perf_counter() - fetch_started) * 1000.0
    logger.info(
        "Candle normalization fetch completed interval=%s session=%s rows=%d duration_ms=%.2f",
        spec.interval,
        capture_session_id,
        len(selected),
        fetch_ms,
    )

    event_id_prefix = (
        b'["' + spec.source.encode("ascii") + b'","' + capture_session_id.encode("ascii") + b'","'
        if _is_plain_ascii_json(capture_session_id) and _is_plain_ascii_json(spec.source)
        else None
    )
    lineage_hasher = hashlib.sha256(b"[")
    lineage_count = 0
    seen_stage_keys: dict[tuple[str, str], str] = {}
    cols: list[list[Any]] = [[] for _ in _CANDLE_STAGE_SCHEMA]
    batches: list[pa.RecordBatch] = []

    validate_started = time.perf_counter()
    for (
        event_id,
        envelope_hash,
        payload_value,
        payload_hash,
        record_id,
        received_value,
        exchange_value,
        payload_format,
        envelope_json,
        source,
        origin_kind,
    ) in selected:
        payload = payload_value if type(payload_value) is bytes else bytes(payload_value)
        if not 0 < len(payload) <= spec.max_payload or _sha(payload) != payload_hash:
            raise spec.error_cls(f"{spec.err_prefix}BRONZE_PAYLOAD_INTEGRITY_FAILURE")
        if source != spec.source or origin_kind != spec.origin_kind or payload_format != spec.payload_format:
            raise spec.error_cls(f"{spec.err_prefix}SOURCE_ORIGIN_INVALID")
        if not isinstance(envelope_json, str):
            raise spec.error_cls(f"{spec.err_prefix}JSON_INVALID")
        envelope_bytes = envelope_json.encode("utf-8")
        if _sha(envelope_bytes) != envelope_hash:
            raise spec.error_cls(f"{spec.err_prefix}ENVELOPE_HASH_MISMATCH")
        try:
            envelope = json_codec.loads(envelope_bytes)
            candle = json_codec.loads(payload)
        except (TypeError, ValueError, json_codec.JSONDecodeError):
            raise spec.error_cls(f"{spec.err_prefix}JSON_INVALID") from None

        if event_id_prefix is not None and isinstance(record_id, str) and _is_plain_ascii_json(record_id):
            expected_event_id = _sha(event_id_prefix + record_id.encode("ascii") + b'"]')
        else:
            expected_event_id = _sha(_canonical([source, capture_session_id, record_id]))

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
            raise spec.error_cls(f"{spec.err_prefix}ENVELOPE_IDENTITY_MISMATCH")

        symbol = candle.get("symbol")
        token = candle.get("instrument_token")
        if (
            not isinstance(symbol, str)
            or not symbol
            or symbol != symbol.strip()
            or symbol != symbol.upper()
            or type(token) is not int
            or token <= 0
        ):
            raise spec.error_cls(f"{spec.err_prefix}INSTRUMENT_INVALID")
        if candle.get("interval") != spec.interval:
            raise spec.error_cls(spec.err_interval)
        expected_ref = f"NSE:{symbol}:{token}:{spec.interval}"
        if envelope.get("instrument_ref") != expected_ref:
            raise spec.error_cls(f"{spec.err_prefix}INSTRUMENT_REF_MISMATCH")

        candle_ts = normalize_kite_rest_timestamp(candle.get("date"), field="date")
        received_at = normalize_kite_rest_timestamp(received_value, field="received_at")
        exchange_ts = normalize_kite_rest_timestamp(exchange_value, field="exchange_ts")
        if candle_ts is None or received_at is None or exchange_ts is None or candle_ts != exchange_ts:
            raise spec.error_cls(f"{spec.err_prefix}CLOCK_MISMATCH")

        open_price = _number(candle.get("open"), "open", spec=spec)
        high_price = _number(candle.get("high"), "high", spec=spec)
        low_price = _number(candle.get("low"), "low", spec=spec)
        close_price = _number(candle.get("close"), "close", spec=spec)
        if high_price < max(open_price, close_price, low_price) or low_price > min(open_price, close_price, high_price):
            raise spec.error_cls(f"{spec.err_prefix}OHLC_INCONSISTENT")

        volume = candle.get("volume")
        oi = candle.get("oi")
        if type(volume) is not int or volume < 0:
            raise spec.error_cls(f"{spec.err_prefix}VOLUME_INVALID")
        if oi is not None and (type(oi) is not int or oi < 0):
            raise spec.error_cls(f"{spec.err_prefix}OI_INVALID")

        obs_identity: list[object] = [spec.source, "NSE", symbol, token]
        if spec.include_interval_in_obs_id:
            obs_identity.append(spec.interval)
        obs_identity.append(candle_ts.isoformat())
        source_observation_id = _sha(_canonical(obs_identity))
        revision_id = _sha(_canonical([spec.version, source_observation_id, payload_hash]))

        if (
            _is_plain_ascii_json(event_id)
            and _is_plain_ascii_json(envelope_hash)
            and _is_plain_ascii_json(payload_hash)
        ):
            lineage_hasher.update(
                (b',["' if lineage_count else b'["')
                + event_id.encode("ascii")
                + b'","'
                + envelope_hash.encode("ascii")
                + b'","'
                + payload_hash.encode("ascii")
                + b'"]'
            )
        else:
            lineage_hasher.update(
                (b"," if lineage_count else b"") + _canonical([event_id, envelope_hash, payload_hash])
            )
        lineage_count += 1

        pk = (source_observation_id, revision_id)
        prior_hash = seen_stage_keys.get(pk)
        if prior_hash is not None:
            if prior_hash != payload_hash:
                raise spec.error_cls(f"{spec.err_prefix}IMMUTABLE_CONFLICT")
            continue
        seen_stage_keys[pk] = payload_hash

        values = (
            source_observation_id,
            revision_id,
            event_id,
            envelope_hash,
            payload_hash,
            capture_session_id,
            record_id,
            spec.source,
            spec.origin_kind,
            symbol,
            token,
            spec.interval,
            candle_ts,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            oi,
            payload,
            revision_id,
            received_at,
        )
        for col, item in zip(cols, values, strict=True):
            col.append(item)
        if len(cols[0]) >= _WRITE_BATCH_ROWS:
            batches.append(_flush_columnar_batch(cols))

    if cols[0]:
        batches.append(_flush_columnar_batch(cols))
    del selected

    lineage_hasher.update(b"]")
    lineage_hash = lineage_hasher.hexdigest()
    unique_count = len(seen_stage_keys)
    validate_ms = (time.perf_counter() - validate_started) * 1000.0
    logger.info(
        "Candle normalization validated interval=%s session=%s rows=%d unique_rows=%d batches=%d duration_ms=%.2f",
        spec.interval,
        capture_session_id,
        lineage_count,
        unique_count,
        len(batches),
        validate_ms,
    )

    job = ledger.plan_job(
        command_name=spec.command,
        actor_id=actor_id,
        scope_ref="sha256:" + _sha(capture_session_id.encode("utf-8")),
        code_revision=code_revision,
        parent_job_id=parent_job_id,
        config_hash=lineage_hash,
    )

    inserted_count = 0
    existing_count = 0
    token_id = uuid4().hex
    temp_table = f"_silver_candles_stage_{token_id}"
    arrow_view = f"_silver_candles_batch_{token_id}"
    write_started = time.perf_counter()
    try:
        with ledger.execution(job):
            if batches:
                conn.execute(
                    f"""
                    CREATE TEMP TABLE "{temp_table}" (
                        source_observation_id VARCHAR,
                        revision_id VARCHAR,
                        capture_event_id VARCHAR,
                        envelope_hash VARCHAR,
                        payload_hash VARCHAR,
                        capture_session_id VARCHAR,
                        source_record_id VARCHAR,
                        source VARCHAR,
                        origin_kind VARCHAR,
                        symbol VARCHAR,
                        instrument_token BIGINT,
                        "interval" VARCHAR,
                        candle_ts TIMESTAMPTZ,
                        open DOUBLE,
                        high DOUBLE,
                        low DOUBLE,
                        close DOUBLE,
                        volume BIGINT,
                        oi BIGINT,
                        source_payload BLOB,
                        source_revision VARCHAR,
                        received_at TIMESTAMPTZ
                    )
                    """
                )
                for batch in batches:
                    registered = False
                    try:
                        conn.register(arrow_view, batch)
                        registered = True
                        conn.execute(f'INSERT INTO "{temp_table}" SELECT * FROM "{arrow_view}"')
                    finally:
                        if registered:
                            conn.unregister(arrow_view)
                batches.clear()

                conn.execute("BEGIN TRANSACTION")
                try:
                    conflict_row = conn.execute(
                        f"""
                        SELECT
                            count(*) FILTER (
                                WHERE target.source_observation_id IS NOT NULL
                                  AND target.payload_hash IS DISTINCT FROM stage.payload_hash
                            ),
                            count(target.source_observation_id)
                        FROM "{temp_table}" AS stage
                        LEFT JOIN "silver"."{spec.data_table}" AS target
                            ON target.source_observation_id = stage.source_observation_id
                           AND target.revision_id = stage.revision_id
                        """
                    ).fetchone()
                    if conflict_row is None:
                        raise RuntimeError(f"{spec.err_prefix}CONFLICT_CHECK_FAILED")
                    conflict_count, existing_count = map(int, conflict_row)
                    if conflict_count:
                        raise spec.error_cls(f"{spec.err_prefix}IMMUTABLE_CONFLICT")

                    inserted_count = unique_count - existing_count
                    inserted_at = datetime.now(UTC)
                    conn.execute(
                        f"""
                        INSERT INTO "silver"."{spec.data_table}" (
                            source_observation_id, revision_id, capture_event_id, envelope_hash,
                            payload_hash, capture_session_id, source_record_id, source,
                            origin_kind, symbol, instrument_token, "interval", candle_ts,
                            open, high, low, close, volume, oi, source_payload, source_revision,
                            received_at, normalized_at, recorded_at, job_id,
                            publication_asserted, decision_eligibility_asserted
                        )
                        SELECT
                            stage.source_observation_id, stage.revision_id, stage.capture_event_id,
                            stage.envelope_hash, stage.payload_hash, stage.capture_session_id,
                            stage.source_record_id, stage.source, stage.origin_kind, stage.symbol,
                            stage.instrument_token, stage."interval", stage.candle_ts,
                            stage.open, stage.high, stage.low, stage.close, stage.volume,
                            stage.oi, stage.source_payload, stage.source_revision,
                            stage.received_at, ?, ?, ?, FALSE, FALSE
                        FROM "{temp_table}" AS stage
                        WHERE NOT EXISTS (
                            SELECT 1 FROM "silver"."{spec.data_table}" AS target
                            WHERE target.source_observation_id = stage.source_observation_id
                              AND target.revision_id = stage.revision_id
                        )
                        """,
                        [inserted_at, inserted_at, job],
                    )
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
    finally:
        conn.execute(f'DROP TABLE IF EXISTS "{temp_table}"')

    write_ms = (time.perf_counter() - write_started) * 1000.0
    total_ms = (time.perf_counter() - started) * 1000.0
    logger.info(
        "Candle normalization completed interval=%s session=%s candles=%d inserted=%d existing=%d "
        "job_id=%s write_ms=%.2f total_ms=%.2f",
        spec.interval,
        capture_session_id,
        lineage_count,
        inserted_count,
        existing_count,
        job,
        write_ms,
        total_ms,
    )
    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "candles": lineage_count,
        "inserted": inserted_count,
        "existing": existing_count,
        "lineage_sha256": lineage_hash,
        "job_id": job,
        spec.decision_key: False,
    }


def initialize_market_candles_silver(conn: Any) -> None:
    """Initialize the canonical 1m provider-candle Silver table."""
    initialize_candle_silver(conn, spec=_SPEC_1M)


def normalize_historical_candle_session(
    conn: Any,
    *,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    allow_unified_fallback: bool = False,
) -> dict[str, object]:
    """Normalize a sealed Kite 1m-candle session, preserving exact source pins."""
    return normalize_candle_session(
        conn,
        spec=_SPEC_1M,
        capture_session_id=capture_session_id,
        parent_job_id=parent_job_id,
        actor_id=actor_id,
        code_revision=code_revision,
        allow_unified_fallback=allow_unified_fallback,
    )

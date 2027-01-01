"""Medallion-native, audited normalization of live Kite tick observations.

This is a Silver source-observation layer, not candle construction, Gold
publication, or decision eligibility. The Medallion store owner is the only
writer and invokes this after the sealed session has been committed to Bronze.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import math
import os
import re
import tempfile
import time
from bisect import bisect_left
from collections import deque
from concurrent.futures import Future, ProcessPoolExecutor
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from nse_quant.data_platform import json_codec
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.json_codec import sha256_hex

VERSION = "medallion-market-silver@3"
COMMAND = "medallion.normalize_market_ticks@1"
PAYLOAD_FORMAT = "kite_decoded_tick_json@1"
_DEFAULT_MAX_ROWS = 10_000_000
_DEFAULT_WRITE_THREADS = 2
_DEFAULT_PYTHON_WORKERS = min(4, max(1, os.cpu_count() or 1))
MAX_PAYLOAD = 1_048_576
_INT64_MAX = (1 << 63) - 1
_SILVER_WRITE_BATCH_ROWS = 100_000
_SILVER_COMMIT_ROW_GROUPS = 2
_SILVER_CHECKPOINT_ROWS = 1_000_000
_VALIDATION_PROFILE_SAMPLE_INTERVAL = 997
_EVENT_ID_SOURCE_BYTES = b"kite_websocket"
_V2_REVISION_PREFIX = b'["medallion-market-silver@2","'
_V3_REVISION_PREFIX = b'["medallion-market-silver@3","'
_SILVER_WRITE_SCHEMA = pa.schema(
    [
        ("capture_event_id", pa.string()),
        ("envelope_hash", pa.string()),
        ("payload_hash", pa.string()),
        ("capture_session_id", pa.string()),
        ("source_record_id", pa.string()),
        ("instrument_token", pa.int64()),
        ("instrument_ref", pa.string()),
        ("exchange_ts", pa.timestamp("us", tz="UTC")),
        ("received_at", pa.timestamp("us", tz="UTC")),
        ("last_price", pa.float64()),
        ("open_price", pa.float64()),
        ("high_price", pa.float64()),
        ("low_price", pa.float64()),
        ("close_price", pa.float64()),
        ("volume", pa.int64()),
        ("oi", pa.int64()),
        ("source_payload", pa.binary()),
        ("source_revision", pa.string()),
    ]
)
FETCH_CHUNK_SIZE = 100_000
logger = logging.getLogger(__name__)
_PLAIN_ASCII_JSON_RE = re.compile(r"\A[\x20-\x21\x23-\x5b\x5d-\x7e]*\Z")


def _resolve_default_max_rows() -> int:
    raw = os.getenv("MEDALLION_MARKET_SILVER_MAX_ROWS", "").strip()
    if not raw:
        return _DEFAULT_MAX_ROWS
    try:
        parsed = int(raw)
        return parsed if parsed > 0 else _DEFAULT_MAX_ROWS
    except ValueError:
        return _DEFAULT_MAX_ROWS


MAX_ROWS = _resolve_default_max_rows()


def _resolve_write_threads() -> int:
    raw = os.getenv("MEDALLION_MARKET_SILVER_WRITE_THREADS", "").strip()
    if not raw:
        return _DEFAULT_WRITE_THREADS
    try:
        parsed = int(raw)
        return parsed if parsed > 0 else _DEFAULT_WRITE_THREADS
    except ValueError:
        return _DEFAULT_WRITE_THREADS


SILVER_WRITE_THREADS = _resolve_write_threads()


def _resolve_python_workers() -> int:
    raw = os.getenv("MEDALLION_MARKET_SILVER_PYTHON_WORKERS", "").strip()
    if not raw:
        return _DEFAULT_PYTHON_WORKERS
    try:
        parsed = int(raw)
        return parsed if parsed > 0 else _DEFAULT_PYTHON_WORKERS
    except ValueError:
        return _DEFAULT_PYTHON_WORKERS


PYTHON_WORKERS = _resolve_python_workers()


def _sha(raw: bytes) -> str:
    return sha256_hex(raw)


def _canonical(value: object) -> bytes:
    return json_codec.canonical_hash_bytes(value)


def _is_plain_ascii_json(value: str) -> bool:
    return bool(_PLAIN_ASCII_JSON_RE.match(value))


def _segment_for_record(
    record_id: str,
    segment_ends: tuple[int, ...],
    segment_names: tuple[str, ...],
) -> str | None:
    if not record_id.startswith("frame-") or not segment_ends:
        return None
    try:
        sequence = int(record_id.removeprefix("frame-"))
    except ValueError:
        return None
    index = bisect_left(segment_ends, sequence)
    return segment_names[index] if index < len(segment_names) else None


def _flush_columnar_batch(columns: list[list[Any]]) -> pa.RecordBatch:
    arrays = [pa.array(col, type=field.type) for col, field in zip(columns, _SILVER_WRITE_SCHEMA, strict=True)]
    for col in columns:
        col.clear()
    return pa.RecordBatch.from_arrays(arrays, schema=_SILVER_WRITE_SCHEMA)


def _aware(value: object) -> datetime | None:
    if isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None:
        return value.astimezone(UTC)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        if parsed.tzinfo is not None and parsed.utcoffset() is not None:
            return parsed.astimezone(UTC)
    return None


def _price(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) and number > 0 else None


def _validate_canonical_ref(
    canonical_ref: str,
    token_str: str,
    cache: dict[str, tuple[str, bytes | None]],
) -> bytes | None:
    cached = cache.get(canonical_ref)
    if cached is not None:
        cached_token, ref_ascii = cached
        if cached_token != token_str:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
        return ref_ascii

    parts = canonical_ref.split(":")
    valid_symbol = (
        bool(parts[1]) and parts[1] == parts[1].strip() and parts[1] == parts[1].upper() if len(parts) > 1 else False
    )
    valid_spot = len(parts) == 4 and parts[0] == "NSE" and parts[2] == "SPOT" and valid_symbol
    valid_future = len(parts) == 5 and parts[0] == "NFO" and parts[2] == "FUT" and valid_symbol
    valid_option = (
        len(parts) == 7 and parts[0] == "NFO" and valid_symbol and parts[2] == "OPT" and parts[5] in {"CE", "PE"}
    )
    if not (valid_spot or valid_future or valid_option) or parts[-1] != token_str:
        raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
    if valid_future:
        try:
            date.fromisoformat(parts[3])
        except ValueError as exc:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID") from exc
    elif valid_option:
        try:
            date.fromisoformat(parts[3])
            strike = float(parts[4])
        except (ValueError, OverflowError) as exc:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID") from exc
        if not math.isfinite(strike) or strike <= 0:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")

    ref_ascii = canonical_ref.encode("ascii") if _is_plain_ascii_json(canonical_ref) else None
    cache[canonical_ref] = (token_str, ref_ascii)
    return ref_ascii


def _validate_bronze_chunk(
    rows: list[tuple[Any, ...]],
    capture_session_id: str,
    allowed_sources: tuple[str, ...],
    replay_unified_fallback: bool,
    start_index: int,
) -> tuple[pa.RecordBatch | None, bytes, int, str, dict[str, float], int]:
    """Validate one chunk of Bronze rows and return an Arrow batch + lineage bytes."""
    columns: list[list[Any]] = [[] for _ in _SILVER_WRITE_SCHEMA]
    (
        col_event_id,
        col_envelope_hash,
        col_payload_hash,
        col_session_id,
        col_record_id,
        col_token,
        col_instrument_ref,
        col_exchange_ts,
        col_received_at,
        col_last_price,
        col_open_price,
        col_high_price,
        col_low_price,
        col_close_price,
        col_volume,
        col_oi,
        col_source_payload,
        col_source_revision,
    ) = (col.append for col in columns)

    validated_canonical_refs: dict[str, tuple[str, bytes | None]] = {}
    last_ts_str: str | None = None
    last_ts_dt: datetime | None = None
    event_id_prefix = (
        b'["' + _EVENT_ID_SOURCE_BYTES + b'","' + capture_session_id.encode("ascii") + b'","'
        if _is_plain_ascii_json(capture_session_id)
        else None
    )
    lineage_parts: list[bytes] = []
    profile_seconds = {
        "row_total": 0.0,
        "payload_hash": 0.0,
        "envelope_hash": 0.0,
        "json_decode": 0.0,
        "identity_hash": 0.0,
        "revision_hash": 0.0,
    }
    profile_sampled_rows = 0
    last_record_id = ""

    for offset, (
        event_id,
        envelope_hash,
        payload_value,
        payload_hash,
        record_id,
        received,
        exchange,
        fmt,
        envelope_json,
        source,
        origin_kind,
    ) in enumerate(rows):
        processed_count = start_index + offset
        profile_row = processed_count % _VALIDATION_PROFILE_SAMPLE_INTERVAL == 0
        profile_row_started = time.perf_counter() if profile_row else 0.0
        if profile_row:
            profile_sampled_rows += 1

        if payload_value is None:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")
        payload = payload_value if type(payload_value) is bytes else bytes(payload_value)
        if len(payload) > MAX_PAYLOAD:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")

        profile_started = time.perf_counter() if profile_row else 0.0
        payload_digest = _sha(payload)
        if profile_row:
            profile_seconds["payload_hash"] += time.perf_counter() - profile_started
        if payload_digest != payload_hash:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")
        source_ok = source in allowed_sources if replay_unified_fallback else source == "kite_websocket"
        if not source_ok or origin_kind != "live_provider":
            raise ValueError("MEDALLION_MARKET_SILVER_SOURCE_ORIGIN_INVALID")
        if not isinstance(envelope_json, str):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID")

        envelope_bytes = envelope_json.encode("utf-8")
        profile_started = time.perf_counter() if profile_row else 0.0
        actual_envelope_hash = _sha(envelope_bytes)
        if profile_row:
            profile_seconds["envelope_hash"] += time.perf_counter() - profile_started
        if actual_envelope_hash != envelope_hash:
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_HASH_MISMATCH")

        profile_started = time.perf_counter() if profile_row else 0.0
        try:
            envelope = json_codec.loads(envelope_bytes)
        except (TypeError, ValueError, json_codec.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID") from None
        if profile_row:
            profile_seconds["json_decode"] += time.perf_counter() - profile_started
        if not isinstance(envelope, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID")

        instrument_ref = envelope.get("instrument_ref")
        if instrument_ref is not None and not isinstance(instrument_ref, str):
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")

        profile_started = time.perf_counter() if profile_row else 0.0
        envelope_source = envelope.get("source")
        identity_source = (
            "kite_websocket"
            if replay_unified_fallback and source == "kite" and envelope_source == "kite_websocket"
            else source
        )
        if (
            event_id_prefix is not None
            and identity_source == "kite_websocket"
            and isinstance(record_id, str)
            and _is_plain_ascii_json(record_id)
        ):
            expected_event_id = _sha(event_id_prefix + record_id.encode("ascii") + b'"]')
        else:
            expected_event_id = _sha(_canonical([identity_source, capture_session_id, record_id]))
        if profile_row:
            profile_seconds["identity_hash"] += time.perf_counter() - profile_started

        if (
            envelope.get("capture_session_id") != capture_session_id
            or envelope.get("source_record_id") != record_id
            or envelope_source != identity_source
            or envelope.get("payload_hash") != payload_hash
            or envelope.get("payload_format") != fmt
            or envelope.get("origin_kind") != origin_kind
            or envelope.get("instrument_ref") != instrument_ref
            or event_id != expected_event_id
        ):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_IDENTITY_MISMATCH")

        profile_started = time.perf_counter() if profile_row else 0.0
        try:
            tick = json_codec.loads(payload)
        except (UnicodeDecodeError, ValueError, json_codec.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_JSON_INVALID") from None
        if profile_row:
            profile_seconds["json_decode"] += time.perf_counter() - profile_started
        if not isinstance(tick, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_OBJECT_REQUIRED")

        token = tick.get("instrument_token")
        if type(token) is not int or not 0 < token <= _INT64_MAX:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_TOKEN_INVALID")
        token_str = str(token)
        canonical_ref = None if instrument_ref == token_str else instrument_ref
        canonical_ref_b: bytes | None = None
        if canonical_ref is not None:
            canonical_ref_b = _validate_canonical_ref(canonical_ref, token_str, validated_canonical_refs)
        elif instrument_ref != token_str:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_MISSING")

        receipt = _aware(received)
        if receipt is None:
            raise ValueError("MEDALLION_MARKET_SILVER_RECEIPT_CLOCK_INVALID")
        raw_exchange_ts = tick.get("exchange_timestamp")
        if type(raw_exchange_ts) is str:
            if raw_exchange_ts == last_ts_str:
                event_clock = last_ts_dt
            else:
                event_clock = _aware(raw_exchange_ts)
                if event_clock is not None:
                    last_ts_str = raw_exchange_ts
                    last_ts_dt = event_clock
        else:
            event_clock = _aware(raw_exchange_ts)
        if event_clock is None:
            event_clock = _aware(exchange)

        last = _price(tick.get("last_price"))
        ohlc = tick.get("ohlc")
        if ohlc is not None and not isinstance(ohlc, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_OHLC_OBJECT_INVALID")
        if isinstance(ohlc, dict):
            open_price = _price(ohlc.get("open"))
            high_price = _price(ohlc.get("high"))
            low_price = _price(ohlc.get("low"))
            close_price = _price(ohlc.get("close"))
        else:
            open_price = high_price = low_price = close_price = None

        volume = tick.get("volume")
        oi = tick.get("oi")
        if volume is not None and (type(volume) is not int or not 0 <= volume <= _INT64_MAX):
            raise ValueError("MEDALLION_MARKET_SILVER_VOLUME_INVALID")
        if oi is not None and (type(oi) is not int or not 0 <= oi <= _INT64_MAX):
            raise ValueError("MEDALLION_MARKET_SILVER_OI_INVALID")

        # event_id, envelope_hash, and payload_hash already matched _sha(...) hex digests above
        event_id_b = event_id.encode("ascii")
        envelope_hash_b = envelope_hash.encode("ascii")
        payload_hash_b = payload_hash.encode("ascii")
        profile_started = time.perf_counter() if profile_row else 0.0
        if canonical_ref is None:
            revision = _sha(
                _V2_REVISION_PREFIX + event_id_b + b'","' + envelope_hash_b + b'","' + payload_hash_b + b'"]'
            )
        elif canonical_ref_b is not None:
            revision = _sha(
                _V3_REVISION_PREFIX
                + event_id_b
                + b'","'
                + envelope_hash_b
                + b'","'
                + payload_hash_b
                + b'","'
                + canonical_ref_b
                + b'"]'
            )
        else:
            revision = _sha(_canonical([VERSION, event_id, envelope_hash, payload_hash, canonical_ref]))
        if profile_row:
            profile_seconds["revision_hash"] += time.perf_counter() - profile_started

        lineage_parts.append(b'["' + event_id_b + b'","' + envelope_hash_b + b'","' + payload_hash_b + b'"]')
        col_event_id(event_id)
        col_envelope_hash(envelope_hash)
        col_payload_hash(payload_hash)
        col_session_id(capture_session_id)
        col_record_id(record_id)
        col_token(token)
        col_instrument_ref(canonical_ref)
        col_exchange_ts(event_clock)
        col_received_at(receipt)
        col_last_price(last)
        col_open_price(open_price)
        col_high_price(high_price)
        col_low_price(low_price)
        col_close_price(close_price)
        col_volume(volume)
        col_oi(oi)
        col_source_payload(payload)
        col_source_revision(revision)
        last_record_id = record_id
        if profile_row:
            profile_seconds["row_total"] += time.perf_counter() - profile_row_started

    batch = _flush_columnar_batch(columns) if columns[0] else None
    return batch, b",".join(lineage_parts), len(lineage_parts), last_record_id, profile_seconds, profile_sampled_rows


def initialize_market_silver(conn: Any) -> None:
    """Initialize only the versioned tables inside the unified Medallion file."""
    conn.execute('CREATE SCHEMA IF NOT EXISTS "silver"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."market_observation_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "silver"."market_observation_schema_versions"').fetchall()
    if versions == [(1, "medallion-market-silver@2")]:
        columns = {row[1] for row in conn.execute("PRAGMA table_info('silver.market_observations')").fetchall()}
        if "instrument_ref" not in columns:
            conn.execute('ALTER TABLE "silver"."market_observations" ADD COLUMN instrument_ref VARCHAR')
        conn.execute(
            'UPDATE "silver"."market_observation_schema_versions" SET version=2, definition=? WHERE version=1',
            [VERSION],
        )
        versions = [(2, VERSION)]
    if versions and versions != [(2, VERSION)]:
        raise ValueError("MEDALLION_MARKET_SILVER_SCHEMA_UNSUPPORTED")
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."market_observations" ('
        "capture_event_id VARCHAR PRIMARY KEY, envelope_hash VARCHAR NOT NULL, "
        "payload_hash VARCHAR NOT NULL, capture_session_id VARCHAR NOT NULL, "
        "source_record_id VARCHAR NOT NULL, instrument_token BIGINT NOT NULL, instrument_ref VARCHAR, "
        "exchange_ts TIMESTAMPTZ, received_at TIMESTAMPTZ NOT NULL, "
        "last_price DOUBLE, open_price DOUBLE, high_price DOUBLE, low_price DOUBLE, "
        "close_price DOUBLE, volume BIGINT, oi BIGINT, source_payload BLOB NOT NULL, "
        "source_revision VARCHAR NOT NULL, normalized_at TIMESTAMPTZ NOT NULL, "
        "source_observation_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL, "
        "recorded_at TIMESTAMPTZ NOT NULL, job_id VARCHAR NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)"
    )
    if not versions:
        if conn.execute('SELECT 1 FROM "silver"."market_observations" LIMIT 1').fetchone():
            raise ValueError("MEDALLION_MARKET_SILVER_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "silver"."market_observation_schema_versions" VALUES (2, ?)',
            [VERSION],
        )


def normalize_kite_session(
    conn: Any,
    *,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    segment_record_ends: tuple[tuple[int, str], ...] = (),
    replay_unified_fallback: bool = False,
    replay_allow_kite_source: bool = False,
    max_rows_override: int | None = None,
) -> dict[str, object]:
    """Normalize every supported decoded tick in one committed capture session."""
    run_started = time.perf_counter()
    token_id = uuid4().hex
    arrow_view = f"_silver_market_obs_batch_{token_id}"
    stage_parquet_path = Path(tempfile.gettempdir()) / f"_silver_market_obs_stage_{token_id}.parquet"
    stage_writer: pq.ParquetWriter | None = None
    staged_count = 0
    inserted_count = 0
    existing_count = 0
    distinct_events = 0

    def _stage_arrow_batch(arrow_batch: pa.RecordBatch) -> None:
        nonlocal staged_count, stage_writer
        if stage_writer is None:
            stage_writer = pq.ParquetWriter(
                stage_parquet_path,
                _SILVER_WRITE_SCHEMA,
                compression="snappy",
            )
        stage_writer.write_batch(arrow_batch)
        staged_count += arrow_batch.num_rows

    if not all(
        isinstance(value, str) and value.strip()
        for value in (capture_session_id, parent_job_id, actor_id, code_revision)
    ):
        raise ValueError("MEDALLION_MARKET_SILVER_IDENTITY_REQUIRED")

    initialize_market_silver(conn)
    ledger = AuditLedger(conn)
    ledger.initialize()
    ledger.register_contract(
        DatasetContract(
            name="silver.market_observations",
            version="2",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("capture_event_id",),
            required_columns=(
                "capture_event_id",
                "envelope_hash",
                "payload_hash",
                "instrument_ref",
                "source_observation_id",
                "revision_id",
                "recorded_at",
                "received_at",
            ),
            owner="medallion_market_silver",
        )
    )

    fetch_started = time.perf_counter()
    logger.info(
        "Silver normalization stage started stage=bronze_fetch session=%s",
        capture_session_id,
    )
    meta = conn.execute(
        "SELECT COUNT(*), MIN(ingest_sequence), MAX(ingest_sequence) "
        'FROM "bronze"."event_variants" '
        "WHERE capture_session_id=? AND source=? AND payload_format=?",
        [capture_session_id, "kite_websocket", PAYLOAD_FORMAT],
    ).fetchone()
    total_selected = int(meta[0]) if meta else 0
    min_seq = meta[1] if meta else None
    max_seq = meta[2] if meta else None

    source_table = '"bronze"."event_variants"'
    allowed_sources: tuple[str, ...] = ("kite_websocket",)
    if total_selected == 0 and replay_unified_fallback:
        source_table = '"bronze"."event_variants_unified"'
        allowed_sources = ("kite_websocket", "kite") if replay_allow_kite_source else ("kite_websocket",)
        placeholders = ", ".join("?" for _ in allowed_sources)
        meta = conn.execute(
            f"SELECT COUNT(*), MIN(ingest_sequence), MAX(ingest_sequence) "
            f"FROM {source_table} "
            f"WHERE capture_session_id=? AND source IN ({placeholders}) AND payload_format=?",
            [capture_session_id, *allowed_sources, PAYLOAD_FORMAT],
        ).fetchone()
        total_selected = int(meta[0]) if meta else 0
        min_seq = meta[1] if meta else None
        max_seq = meta[2] if meta else None

    effective_max_rows = max_rows_override if max_rows_override is not None else MAX_ROWS
    if total_selected > effective_max_rows:
        raise ValueError("MEDALLION_MARKET_SILVER_SESSION_ROW_BOUND")

    logger.info(
        "Silver normalization stage completed stage=bronze_fetch session=%s rows=%d duration_ms=%.2f",
        capture_session_id,
        total_selected,
        (time.perf_counter() - fetch_started) * 1000,
    )

    def _iter_bronze_chunks():
        if total_selected == 0 or min_seq is None or max_seq is None:
            return
        chunk_start = int(min_seq)
        seq_end = int(max_seq)
        placeholders = ", ".join("?" for _ in allowed_sources)
        while chunk_start <= seq_end:
            chunk_stop = chunk_start + FETCH_CHUNK_SIZE
            rows = conn.execute(
                "SELECT capture_event_id, envelope_hash, payload, payload_hash, "
                "source_record_id, received_at, exchange_ts, payload_format, "
                "envelope_json, source, origin_kind "
                f"FROM {source_table} "
                f"WHERE capture_session_id=? AND source IN ({placeholders}) AND payload_format=? "
                "AND ingest_sequence >= ? AND ingest_sequence < ? "
                "ORDER BY ingest_sequence",
                [capture_session_id, *allowed_sources, PAYLOAD_FORMAT, chunk_start, chunk_stop],
            ).fetchall()
            if rows:
                yield rows
            chunk_start = chunk_stop

    effective_workers = PYTHON_WORKERS if total_selected > FETCH_CHUNK_SIZE else 1
    validation_started = time.perf_counter()
    logger.info(
        "Silver normalization stage started stage=python_validation session=%s python_workers=%d",
        capture_session_id,
        effective_workers,
    )
    segment_ends = tuple(end for end, _name in segment_record_ends)
    segment_names = tuple(name for _end, name in segment_record_ends)
    lineage_count = 0
    lineage_hasher = hashlib.sha256(b"[")
    profile_seconds = {
        "row_total": 0.0,
        "payload_hash": 0.0,
        "envelope_hash": 0.0,
        "json_decode": 0.0,
        "identity_hash": 0.0,
        "revision_hash": 0.0,
    }
    profile_sampled_rows = 0
    next_validation_progress = validation_started + 10.0

    def _consume_chunk_result(
        result: tuple[pa.RecordBatch | None, bytes, int, str, dict[str, float], int],
    ) -> None:
        nonlocal lineage_count, profile_sampled_rows, next_validation_progress
        batch, lineage_bytes, chunk_rows, last_record_id, chunk_profile, chunk_sampled = result
        if chunk_rows:
            if lineage_count:
                lineage_hasher.update(b",")
            lineage_hasher.update(lineage_bytes)
            lineage_count += chunk_rows
        if batch is not None:
            _stage_arrow_batch(batch)
        for key, value in chunk_profile.items():
            profile_seconds[key] += value
        profile_sampled_rows += chunk_sampled

        progress_now = time.perf_counter()
        if lineage_count == total_selected or progress_now >= next_validation_progress:
            logger.info(
                "Silver normalization progress stage=python_validation session=%s processed=%d total=%d "
                "segment=%s record=%s python_workers=%d",
                capture_session_id,
                lineage_count,
                total_selected,
                _segment_for_record(last_record_id, segment_ends, segment_names) or "unknown",
                last_record_id,
                effective_workers,
            )
            next_validation_progress = progress_now + 10.0

    try:
        submitted_rows = 1
        if effective_workers == 1:
            for chunk in _iter_bronze_chunks():
                _consume_chunk_result(
                    _validate_bronze_chunk(
                        chunk,
                        capture_session_id,
                        allowed_sources,
                        replay_unified_fallback,
                        submitted_rows,
                    )
                )
                submitted_rows += len(chunk)
        else:
            max_in_flight = effective_workers + 1
            pending: deque[Future[tuple[pa.RecordBatch | None, bytes, int, str, dict[str, float], int]]] = deque()
            with ProcessPoolExecutor(max_workers=effective_workers) as pool:
                for chunk in _iter_bronze_chunks():
                    pending.append(
                        pool.submit(
                            _validate_bronze_chunk,
                            chunk,
                            capture_session_id,
                            allowed_sources,
                            replay_unified_fallback,
                            submitted_rows,
                        )
                    )
                    submitted_rows += len(chunk)
                    if len(pending) >= max_in_flight:
                        _consume_chunk_result(pending.popleft().result())
                while pending:
                    _consume_chunk_result(pending.popleft().result())

        if stage_writer is not None:
            stage_writer.close()
            stage_writer = None

        logger.info(
            "Silver normalization stage completed stage=python_validation session=%s selected_rows=%d duration_ms=%.2f",
            capture_session_id,
            total_selected,
            (time.perf_counter() - validation_started) * 1000,
        )
        profile_scale = total_selected / profile_sampled_rows if profile_sampled_rows else 0.0
        estimated_profile_ms = {name: seconds * profile_scale * 1000 for name, seconds in profile_seconds.items()}
        measured_substeps_ms = sum(
            estimated_profile_ms[name]
            for name in ("payload_hash", "envelope_hash", "json_decode", "identity_hash", "revision_hash")
        )
        logger.info(
            "Silver normalization validation profile session=%s sampled_rows=%d sample_interval=%d "
            "estimated_total_ms=%.2f payload_hash_ms=%.2f envelope_hash_ms=%.2f json_decode_ms=%.2f "
            "identity_hash_ms=%.2f revision_hash_ms=%.2f other_validation_ms=%.2f",
            capture_session_id,
            profile_sampled_rows,
            _VALIDATION_PROFILE_SAMPLE_INTERVAL,
            estimated_profile_ms["row_total"],
            estimated_profile_ms["payload_hash"],
            estimated_profile_ms["envelope_hash"],
            estimated_profile_ms["json_decode"],
            estimated_profile_ms["identity_hash"],
            estimated_profile_ms["revision_hash"],
            max(0.0, estimated_profile_ms["row_total"] - measured_substeps_ms),
        )

        lineage_started = time.perf_counter()
        logger.info("Silver normalization stage started stage=lineage_hash session=%s", capture_session_id)
        lineage_hasher.update(b"]")
        lineage_hash = lineage_hasher.hexdigest()
        logger.info(
            "Silver normalization stage completed stage=lineage_hash session=%s rows=%d duration_ms=%.2f",
            capture_session_id,
            lineage_count,
            (time.perf_counter() - lineage_started) * 1000,
        )

        job = ledger.plan_job(
            command_name=COMMAND,
            actor_id=actor_id,
            scope_ref="sha256:" + _sha(capture_session_id.encode("utf-8")),
            code_revision=code_revision,
            parent_job_id=parent_job_id,
            config_hash=lineage_hash,
        )

        with ledger.execution(job):
            if staged_count == 0:
                logger.info(
                    "Silver normalization skipped empty session=%s job_id=%s total_ms=%.2f",
                    capture_session_id,
                    job,
                    (time.perf_counter() - run_started) * 1000,
                )
            else:
                write_started = time.perf_counter()
                logger.info(
                    "Silver normalization stage started stage=silver_write session=%s rows=%d python_workers=%d",
                    capture_session_id,
                    lineage_count,
                    effective_workers,
                )
                escaped_stage_path = stage_parquet_path.as_posix().replace("'", "''")
                stage_ref = f"read_parquet('{escaped_stage_path}')"
                conn.execute("SET preserve_insertion_order = false")
                conn.execute(f"SET threads = {SILVER_WRITE_THREADS}")
                try:
                    intra_rows = conn.execute(
                        f"""
                        SELECT count(*), count(DISTINCT capture_event_id)
                        FROM (
                            SELECT DISTINCT
                                capture_event_id,
                                envelope_hash,
                                payload_hash,
                                source_revision,
                                instrument_ref
                            FROM {stage_ref}
                        )
                        """
                    ).fetchall()
                    intra_row = intra_rows[0] if intra_rows else None
                    if intra_row is None:
                        raise RuntimeError("MEDALLION_MARKET_SILVER_CONFLICT_CHECK_FAILED")
                    distinct_tuples, distinct_events = map(int, intra_row)
                    if distinct_tuples != distinct_events:
                        logger.error(
                            "Silver intra-batch immutable conflict session=%s distinct_tuples=%d distinct_events=%d",
                            capture_session_id,
                            distinct_tuples,
                            distinct_events,
                        )
                        raise ValueError("MEDALLION_MARKET_SILVER_IMMUTABLE_CONFLICT")

                    conflict_rows = conn.execute(
                        f"""
                        SELECT
                            count(*) FILTER (
                                WHERE target.capture_event_id IS NOT NULL
                                  AND (
                                      target.envelope_hash IS DISTINCT FROM stage.envelope_hash
                                      OR target.payload_hash IS DISTINCT FROM stage.payload_hash
                                      OR target.source_revision IS DISTINCT FROM stage.source_revision
                                      OR target.instrument_ref IS DISTINCT FROM stage.instrument_ref
                                  )
                            ),
                            count(DISTINCT target.capture_event_id)
                        FROM {stage_ref} AS stage
                        LEFT JOIN "silver"."market_observations" AS target
                            ON target.capture_event_id = stage.capture_event_id
                        """
                    ).fetchall()
                    conflict_row = conflict_rows[0] if conflict_rows else None
                    if conflict_row is None:
                        raise RuntimeError("MEDALLION_MARKET_SILVER_CONFLICT_CHECK_FAILED")
                    conflict_count, existing_count = map(int, conflict_row)
                    if conflict_count:
                        logger.error(
                            "Silver immutable conflict against existing target session=%s conflicts=%d",
                            capture_session_id,
                            conflict_count,
                        )
                        raise ValueError("MEDALLION_MARKET_SILVER_IMMUTABLE_CONFLICT")

                    inserted_count = distinct_events - existing_count
                    inserted_at = datetime.now(UTC)
                    logger.info(
                        "Silver normalization stage started stage=silver_bulk_insert session=%s rows=%d "
                        "inserted=%d existing=%d",
                        capture_session_id,
                        distinct_events,
                        inserted_count,
                        existing_count,
                    )
                    if inserted_count > 0:
                        needs_dedup = staged_count != distinct_events
                        needs_anti_join = existing_count > 0 or needs_dedup
                        chunk_source = (
                            f"""(
                                SELECT *
                                FROM "{arrow_view}"
                                QUALIFY row_number() OVER (
                                    PARTITION BY capture_event_id
                                    ORDER BY source_record_id
                                ) = 1
                            )"""
                            if needs_dedup
                            else f'"{arrow_view}"'
                        )
                        anti_join_clause = (
                            """
                            WHERE NOT EXISTS (
                                SELECT 1 FROM "silver"."market_observations" AS target
                                WHERE target.capture_event_id = stage.capture_event_id
                            )
                            """
                            if needs_anti_join
                            else ""
                        )
                        insert_sql = f"""
                            INSERT INTO "silver"."market_observations" (
                                capture_event_id, envelope_hash, payload_hash, capture_session_id,
                                source_record_id, instrument_token, instrument_ref, exchange_ts, received_at,
                                last_price, open_price, high_price, low_price, close_price, volume, oi,
                                source_payload, source_revision, normalized_at, source_observation_id,
                                revision_id, recorded_at, job_id, publication_asserted,
                                decision_eligibility_asserted
                            )
                            SELECT
                                stage.capture_event_id, stage.envelope_hash, stage.payload_hash,
                                stage.capture_session_id, stage.source_record_id, stage.instrument_token,
                                stage.instrument_ref, stage.exchange_ts, stage.received_at,
                                stage.last_price, stage.open_price, stage.high_price, stage.low_price,
                                stage.close_price, stage.volume, stage.oi, stage.source_payload,
                                stage.source_revision, ?, stage.capture_event_id,
                                stage.source_revision, ?, ?, FALSE, FALSE
                            FROM {chunk_source} AS stage
                            {anti_join_clause}
                        """
                        parquet_file = pq.ParquetFile(stage_parquet_path)
                        committed_rows = 0
                        committed_chunks = 0
                        rows_since_checkpoint = 0
                        try:
                            num_row_groups = parquet_file.num_row_groups
                            for group_start in range(0, num_row_groups, _SILVER_COMMIT_ROW_GROUPS):
                                group_end = min(group_start + _SILVER_COMMIT_ROW_GROUPS, num_row_groups)
                                chunk_table = parquet_file.read_row_groups(list(range(group_start, group_end)))
                                chunk_rows = chunk_table.num_rows
                                registered = False
                                try:
                                    conn.register(arrow_view, chunk_table)
                                    registered = True
                                    conn.execute("BEGIN TRANSACTION")
                                    try:
                                        conn.execute(insert_sql, [inserted_at, inserted_at, job])
                                        conn.execute("COMMIT")
                                    except BaseException:
                                        conn.execute("ROLLBACK")
                                        raise
                                finally:
                                    if registered:
                                        with contextlib.suppress(Exception):
                                            conn.unregister(arrow_view)
                                    del chunk_table

                                committed_rows += chunk_rows
                                committed_chunks += 1
                                rows_since_checkpoint += chunk_rows
                                if rows_since_checkpoint >= _SILVER_CHECKPOINT_ROWS:
                                    with contextlib.suppress(Exception):
                                        conn.execute("CHECKPOINT")
                                    rows_since_checkpoint = 0
                                    logger.info(
                                        "Silver normalization progress stage=silver_bulk_insert session=%s "
                                        "committed_rows=%d total_staged=%d chunks=%d",
                                        capture_session_id,
                                        committed_rows,
                                        staged_count,
                                        committed_chunks,
                                    )
                            if committed_chunks > 1 and rows_since_checkpoint > 0:
                                with contextlib.suppress(Exception):
                                    conn.execute("CHECKPOINT")
                        finally:
                            with contextlib.suppress(Exception):
                                parquet_file.close()
                finally:
                    with contextlib.suppress(Exception):
                        conn.execute("SET preserve_insertion_order = true")
                        conn.execute("RESET threads")
                logger.info(
                    "Silver normalization stage completed stage=silver_bulk_insert session=%s rows=%d "
                    "inserted=%d existing=%d",
                    capture_session_id,
                    distinct_events,
                    inserted_count,
                    existing_count,
                )
                logger.info(
                    "Silver normalization stage completed stage=silver_write session=%s rows=%d inserted=%d "
                    "existing=%d duration_ms=%.2f total_ms=%.2f",
                    capture_session_id,
                    distinct_events,
                    inserted_count,
                    existing_count,
                    (time.perf_counter() - write_started) * 1000,
                    (time.perf_counter() - run_started) * 1000,
                )
    finally:
        if stage_writer is not None:
            with contextlib.suppress(Exception):
                stage_writer.close()
        with contextlib.suppress(Exception):
            stage_parquet_path.unlink(missing_ok=True)

    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "source_observations": distinct_events,
        "lineage_sha256": lineage_hash,
        "job_id": job,
        "decision_eligible": False,
    }

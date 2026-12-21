"""Medallion-native, audited normalization of live Kite tick observations.

This is a Silver source-observation layer, not candle construction, Gold
publication, or decision eligibility. The Medallion store owner is the only
writer and invokes this after the sealed session has been committed to Bronze.
"""

from __future__ import annotations

import hashlib
import logging
import math
import time
from bisect import bisect_left
from collections import deque
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa

from nse_quant.data_platform import json_codec
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy

VERSION = "medallion-market-silver@3"
COMMAND = "medallion.normalize_market_ticks@1"
PAYLOAD_FORMAT = "kite_decoded_tick_json@1"
MAX_ROWS = 10_000_000
MAX_PAYLOAD = 1_048_576
_SILVER_WRITE_BATCH_ROWS = 100_000
_VALIDATION_PROFILE_SAMPLE_INTERVAL = 997
_SILVER_WRITE_STAGE = "_silver_market_observation_batch"
_SILVER_WRITE_TEMP_TABLE = "_silver_market_observation_stage"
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
logger = logging.getLogger(__name__)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> bytes:
    return json_codec.canonical_hash_bytes(value)


def _is_plain_ascii_json(value: str) -> bool:
    return value.isascii() and all(ord(char) >= 0x20 and char not in {'"', "\\"} for char in value)


def _segment_for_record(
    record_id: str,
    segment_record_ends: tuple[tuple[int, str], ...],
) -> str | None:
    if not record_id.startswith("frame-") or not segment_record_ends:
        return None
    try:
        sequence = int(record_id.removeprefix("frame-"))
    except ValueError:
        return None
    index = bisect_left(tuple(end for end, _name in segment_record_ends), sequence)
    return segment_record_ends[index][1] if index < len(segment_record_ends) else None


def _silver_write_batch(rows: list[tuple[object, ...]]) -> pa.RecordBatch:
    arrays = [
        pa.array([row[index] for row in rows], type=field.type) for index, field in enumerate(_SILVER_WRITE_SCHEMA)
    ]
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
    number = float(value)
    return number if math.isfinite(number) and number > 0 else None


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
) -> dict[str, object]:
    """Normalize every supported decoded tick in one committed capture session."""
    if not all(
        isinstance(value, str) and value.strip()
        for value in (capture_session_id, parent_job_id, actor_id, code_revision)
    ):
        raise ValueError("MEDALLION_MARKET_SILVER_IDENTITY_REQUIRED")
    initialize_market_silver(conn)
    ledger = AuditLedger(conn)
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
    logger.info("Silver normalization stage started stage=bronze_fetch session=%s", capture_session_id)
    bronze = conn.execute(
        "SELECT capture_event_id, envelope_hash, payload, payload_hash, "
        "source_record_id, received_at, exchange_ts, payload_format, "
        "envelope_json, source, origin_kind "
        'FROM "bronze"."event_variants" WHERE capture_session_id=? '
        "AND source=? ORDER BY ingest_sequence",
        [capture_session_id, "kite_websocket"],
    ).fetchall()
    logger.info(
        "Silver normalization stage completed stage=bronze_fetch session=%s rows=%d duration_ms=%.2f",
        capture_session_id,
        len(bronze),
        (time.perf_counter() - fetch_started) * 1000,
    )
    validation_started = time.perf_counter()
    logger.info(
        "Silver normalization stage started stage=python_validation session=%s python_workers=1",
        capture_session_id,
    )
    total_selected = sum(1 for row in bronze if row[7] == PAYLOAD_FORMAT)
    if total_selected > MAX_ROWS:
        raise ValueError("MEDALLION_MARKET_SILVER_SESSION_ROW_BOUND")
    rows: deque[tuple[object, ...]] = deque()
    lineage_count = 0
    lineage_hasher = hashlib.sha256()
    validated_canonical_refs: dict[str, str] = {}
    event_id_prefix = (
        b'["' + _EVENT_ID_SOURCE_BYTES + b'","' + capture_session_id.encode("ascii") + b'","'
        if _is_plain_ascii_json(capture_session_id)
        else None
    )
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
    processed_count = 0
    next_validation_progress = validation_started + 10.0
    for (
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
    ) in bronze:
        if fmt != PAYLOAD_FORMAT:
            continue
        processed_count += 1
        profile_row = processed_count % _VALIDATION_PROFILE_SAMPLE_INTERVAL == 0
        profile_row_started = time.perf_counter() if profile_row else 0.0
        if profile_row:
            profile_sampled_rows += 1
        payload = payload_value if type(payload_value) is bytes else bytes(payload_value)
        if len(payload) > MAX_PAYLOAD:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")
        profile_started = time.perf_counter() if profile_row else 0.0
        payload_digest = _sha(payload)
        if profile_row:
            profile_seconds["payload_hash"] += time.perf_counter() - profile_started
        if payload_digest != payload_hash:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")
        if source != "kite_websocket" or origin_kind != "live_provider":
            raise ValueError("MEDALLION_MARKET_SILVER_SOURCE_ORIGIN_INVALID")
        profile_started = time.perf_counter() if profile_row else 0.0
        actual_envelope_hash = _sha(envelope_json.encode("utf-8"))
        if profile_row:
            profile_seconds["envelope_hash"] += time.perf_counter() - profile_started
        if actual_envelope_hash != envelope_hash:
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_HASH_MISMATCH")
        profile_started = time.perf_counter() if profile_row else 0.0
        try:
            envelope = json_codec.loads(envelope_json)
        except (TypeError, json_codec.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID") from None
        if profile_row:
            profile_seconds["json_decode"] += time.perf_counter() - profile_started
        if not isinstance(envelope, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID")
        instrument_ref = envelope.get("instrument_ref")
        if instrument_ref is not None and not isinstance(instrument_ref, str):
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
        profile_started = time.perf_counter() if profile_row else 0.0
        if event_id_prefix is not None and _is_plain_ascii_json(record_id):
            expected_event_id = _sha(event_id_prefix + record_id.encode("ascii") + b'"]')
        else:
            expected_event_id = _sha(_canonical([source, capture_session_id, record_id]))
        if profile_row:
            profile_seconds["identity_hash"] += time.perf_counter() - profile_started
        if (
            envelope.get("capture_session_id") != capture_session_id
            or envelope.get("source_record_id") != record_id
            or envelope.get("source") != source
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
        except (UnicodeDecodeError, json_codec.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_JSON_INVALID") from None
        if profile_row:
            profile_seconds["json_decode"] += time.perf_counter() - profile_started
        if not isinstance(tick, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_OBJECT_REQUIRED")
        token = tick.get("instrument_token")
        if type(token) is not int or token <= 0:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_TOKEN_INVALID")
        token_str = str(token)
        canonical_ref = None if instrument_ref == token_str else instrument_ref
        if canonical_ref is not None:
            cached_token = validated_canonical_refs.get(canonical_ref)
            if cached_token is not None:
                if cached_token != token_str:
                    raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
            else:
                parts = canonical_ref.split(":")
                valid_spot = (
                    len(parts) == 4
                    and parts[0] == "NSE"
                    and parts[2] == "SPOT"
                    and parts[1] == parts[1].upper()
                    and bool(parts[1])
                )
                valid_future = (
                    len(parts) == 5
                    and parts[0] == "NFO"
                    and parts[2] == "FUT"
                    and parts[1] == parts[1].upper()
                    and bool(parts[1])
                )
                valid_option = (
                    len(parts) == 7
                    and parts[0] == "NFO"
                    and parts[1] == parts[1].upper()
                    and bool(parts[1])
                    and parts[2] == "OPT"
                    and parts[5] in {"CE", "PE"}
                )
                if not (valid_spot or valid_future or valid_option) or parts[-1] != token_str:
                    raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
                if valid_future:
                    try:
                        date.fromisoformat(parts[3])
                    except ValueError as exc:
                        raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID") from exc
                if valid_option:
                    try:
                        date.fromisoformat(parts[3])
                        strike = float(parts[4])
                    except ValueError as exc:
                        raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID") from exc
                    if not math.isfinite(strike) or strike <= 0:
                        raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
                validated_canonical_refs[canonical_ref] = token_str
        elif instrument_ref != token_str:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_MISSING")
        receipt = _aware(received)
        if receipt is None:
            raise ValueError("MEDALLION_MARKET_SILVER_RECEIPT_CLOCK_INVALID")
        event_clock = _aware(tick.get("exchange_timestamp")) or _aware(exchange)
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
        if volume is not None and (type(volume) is not int or volume < 0):
            raise ValueError("MEDALLION_MARKET_SILVER_VOLUME_INVALID")
        if oi is not None and (type(oi) is not int or oi < 0):
            raise ValueError("MEDALLION_MARKET_SILVER_OI_INVALID")
        event_id_b = event_id.encode("ascii")
        envelope_hash_b = envelope_hash.encode("ascii")
        payload_hash_b = payload_hash.encode("ascii")
        profile_started = time.perf_counter() if profile_row else 0.0
        if canonical_ref is None:
            revision = _sha(
                _V2_REVISION_PREFIX + event_id_b + b'","' + envelope_hash_b + b'","' + payload_hash_b + b'"]'
            )
        elif _is_plain_ascii_json(canonical_ref):
            revision = _sha(
                _V3_REVISION_PREFIX
                + event_id_b
                + b'","'
                + envelope_hash_b
                + b'","'
                + payload_hash_b
                + b'","'
                + canonical_ref.encode("ascii")
                + b'"]'
            )
        else:
            revision = _sha(_canonical([VERSION, event_id, envelope_hash, payload_hash, canonical_ref]))
        if profile_row:
            profile_seconds["revision_hash"] += time.perf_counter() - profile_started
        lineage_hasher.update(
            (b',["' if lineage_count else b'["')
            + event_id_b
            + b'","'
            + envelope_hash_b
            + b'","'
            + payload_hash_b
            + b'"]'
        )
        lineage_count += 1
        rows.append(
            (
                event_id,
                envelope_hash,
                payload_hash,
                capture_session_id,
                record_id,
                token,
                canonical_ref,
                event_clock,
                receipt,
                last,
                open_price,
                high_price,
                low_price,
                close_price,
                volume,
                oi,
                payload,
                revision,
            )
        )
        progress_now = time.perf_counter()
        if processed_count == total_selected or progress_now >= next_validation_progress:
            logger.info(
                "Silver normalization progress stage=python_validation session=%s processed=%d total=%d "
                "segment=%s record=%s python_workers=1",
                capture_session_id,
                processed_count,
                total_selected,
                _segment_for_record(record_id, segment_record_ends) or "unknown",
                record_id,
            )
            next_validation_progress = progress_now + 10.0
        if profile_row:
            profile_seconds["row_total"] += time.perf_counter() - profile_row_started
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
        scope_ref="sha256:" + _sha(capture_session_id.encode()),
        code_revision=code_revision,
        parent_job_id=parent_job_id,
        config_hash=lineage_hash,
    )
    staged_rows = len(rows)
    del bronze
    inserted_count = 0
    existing_count = 0
    try:
        with ledger.execution(job):
            conn.execute(
                f"""
                CREATE TEMP TABLE "{_SILVER_WRITE_TEMP_TABLE}" (
                    capture_event_id VARCHAR,
                    envelope_hash VARCHAR,
                    payload_hash VARCHAR,
                    capture_session_id VARCHAR,
                    source_record_id VARCHAR,
                    instrument_token BIGINT,
                    instrument_ref VARCHAR,
                    exchange_ts TIMESTAMPTZ,
                    received_at TIMESTAMPTZ,
                    last_price DOUBLE,
                    open_price DOUBLE,
                    high_price DOUBLE,
                    low_price DOUBLE,
                    close_price DOUBLE,
                    volume BIGINT,
                    oi BIGINT,
                    source_payload BLOB,
                    source_revision VARCHAR
                )
                """
            )
            stage_load_started = time.perf_counter()
            next_stage_progress = stage_load_started + 10.0
            logger.info(
                "Silver normalization stage started stage=silver_stage_load session=%s rows=%d "
                "batch_rows=%d python_workers=1",
                capture_session_id,
                staged_rows,
                _SILVER_WRITE_BATCH_ROWS,
            )
            staged_count = 0
            while rows:
                chunk_size = min(_SILVER_WRITE_BATCH_ROWS, len(rows))
                chunk = [rows.popleft() for _ in range(chunk_size)]
                arrow_batch = _silver_write_batch(chunk)
                registered = False
                try:
                    conn.register(_SILVER_WRITE_STAGE, arrow_batch)
                    registered = True
                    conn.execute(f'INSERT INTO "{_SILVER_WRITE_TEMP_TABLE}" SELECT * FROM "{_SILVER_WRITE_STAGE}"')
                finally:
                    if registered:
                        conn.unregister(_SILVER_WRITE_STAGE)
                staged_count += len(chunk)
                progress_now = time.perf_counter()
                if staged_count == staged_rows or progress_now >= next_stage_progress:
                    last_record_id = str(chunk[-1][4])
                    logger.info(
                        "Silver normalization progress stage=silver_stage_load session=%s processed=%d "
                        "total=%d segment=%s record=%s batch_rows=%d python_workers=1",
                        capture_session_id,
                        staged_count,
                        staged_rows,
                        _segment_for_record(last_record_id, segment_record_ends) or "unknown",
                        last_record_id,
                        len(chunk),
                    )
                    next_stage_progress = progress_now + 10.0
                del arrow_batch, chunk
            logger.info(
                "Silver normalization stage completed stage=silver_stage_load session=%s rows=%d duration_ms=%.2f",
                capture_session_id,
                staged_count,
                (time.perf_counter() - stage_load_started) * 1000,
            )

            write_started = time.perf_counter()
            logger.info(
                "Silver normalization stage started stage=silver_write session=%s rows=%d python_workers=1",
                capture_session_id,
                staged_rows,
            )
            conn.execute("BEGIN TRANSACTION")
            try:
                conflict_row = conn.execute(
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
                        count(target.capture_event_id)
                    FROM "{_SILVER_WRITE_TEMP_TABLE}" AS stage
                    LEFT JOIN "silver"."market_observations" AS target
                        ON target.capture_event_id = stage.capture_event_id
                    """
                ).fetchone()
                if conflict_row is None:
                    raise RuntimeError("MEDALLION_MARKET_SILVER_CONFLICT_CHECK_FAILED")
                conflict_count, existing_count = map(int, conflict_row)
                if conflict_count:
                    raise ValueError("MEDALLION_MARKET_SILVER_IMMUTABLE_CONFLICT")
                inserted_count = staged_rows - existing_count
                inserted_at = datetime.now(UTC)
                logger.info(
                    "Silver normalization stage started stage=silver_bulk_insert session=%s rows=%d "
                    "inserted=%d existing=%d",
                    capture_session_id,
                    staged_rows,
                    inserted_count,
                    existing_count,
                )
                conn.execute(
                    f"""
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
                    FROM "{_SILVER_WRITE_TEMP_TABLE}" AS stage
                    WHERE NOT EXISTS (
                        SELECT 1 FROM "silver"."market_observations" AS target
                        WHERE target.capture_event_id = stage.capture_event_id
                    )
                    """,
                    [inserted_at, inserted_at, job],
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            logger.info(
                "Silver normalization stage completed stage=silver_bulk_insert session=%s rows=%d "
                "inserted=%d existing=%d",
                capture_session_id,
                staged_rows,
                inserted_count,
                existing_count,
            )
            logger.info(
                "Silver normalization stage completed stage=silver_write session=%s rows=%d inserted=%d "
                "existing=%d duration_ms=%.2f",
                capture_session_id,
                staged_rows,
                inserted_count,
                existing_count,
                (time.perf_counter() - write_started) * 1000,
            )
    finally:
        conn.execute(f'DROP TABLE IF EXISTS "{_SILVER_WRITE_TEMP_TABLE}"')
    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "source_observations": staged_rows,
        "lineage_sha256": lineage_hash,
        "job_id": job,
        "decision_eligible": False,
    }

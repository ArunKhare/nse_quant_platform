"""Medallion-native, audited normalization of live Kite tick observations.

This is a Silver source-observation layer, not candle construction, Gold
publication, or decision eligibility. The Medallion store owner is the only
writer and invokes this after the sealed session has been committed to Bronze.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import time
from bisect import bisect_left
from datetime import UTC, date, datetime
from typing import Any

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy

VERSION = "medallion-market-silver@3"
COMMAND = "medallion.normalize_market_ticks@1"
PAYLOAD_FORMAT = "kite_decoded_tick_json@1"
MAX_ROWS = 2_000_000
MAX_PAYLOAD = 1_048_576
logger = logging.getLogger(__name__)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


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
    selected = [row for row in bronze if row[7] == PAYLOAD_FORMAT]
    if len(selected) > MAX_ROWS:
        raise ValueError("MEDALLION_MARKET_SILVER_SESSION_ROW_BOUND")
    rows: list[tuple[object, ...]] = []
    lineage: list[tuple[str, str, str]] = []
    next_validation_progress = validation_started + 10.0
    for processed_count, (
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
    ) in enumerate(selected, start=1):
        payload = bytes(payload_value)
        if len(payload) > MAX_PAYLOAD or _sha(payload) != payload_hash or fmt != PAYLOAD_FORMAT:
            raise ValueError("MEDALLION_MARKET_SILVER_BRONZE_INTEGRITY_FAILURE")
        if source != "kite_websocket" or origin_kind != "live_provider":
            raise ValueError("MEDALLION_MARKET_SILVER_SOURCE_ORIGIN_INVALID")
        if _sha(envelope_json.encode()) != envelope_hash:
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_HASH_MISMATCH")
        try:
            envelope = json.loads(envelope_json)
        except (TypeError, json.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID") from None
        if not isinstance(envelope, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_INVALID")
        instrument_ref = envelope.get("instrument_ref")
        if instrument_ref is not None and not isinstance(instrument_ref, str):
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_INVALID")
        expected_event_id = _sha(_canonical([source, capture_session_id, record_id]).encode())
        if (
            not isinstance(envelope, dict)
            or envelope.get("capture_session_id") != capture_session_id
            or envelope.get("source_record_id") != record_id
            or envelope.get("source") != source
            or envelope.get("payload_hash") != payload_hash
            or envelope.get("payload_format") != fmt
            or envelope.get("origin_kind") != origin_kind
            or envelope.get("instrument_ref") != instrument_ref
            or event_id != expected_event_id
        ):
            raise ValueError("MEDALLION_MARKET_SILVER_ENVELOPE_IDENTITY_MISMATCH")
        try:
            tick = json.loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_JSON_INVALID") from None
        if not isinstance(tick, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_TICK_OBJECT_REQUIRED")
        token = tick.get("instrument_token")
        if type(token) is not int or token <= 0:
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_TOKEN_INVALID")
        canonical_ref = None if instrument_ref == str(token) else instrument_ref
        if canonical_ref is not None:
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
            if not (valid_spot or valid_future or valid_option) or parts[-1] != str(token):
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
        elif instrument_ref != str(token):
            raise ValueError("MEDALLION_MARKET_SILVER_INSTRUMENT_REFERENCE_MISSING")
        receipt = _aware(received)
        if receipt is None:
            raise ValueError("MEDALLION_MARKET_SILVER_RECEIPT_CLOCK_INVALID")
        event_clock = _aware(tick.get("exchange_timestamp")) or _aware(exchange)
        last = _price(tick.get("last_price"))
        values: dict[str, float | None] = {}
        ohlc = tick.get("ohlc")
        if ohlc is not None and not isinstance(ohlc, dict):
            raise ValueError("MEDALLION_MARKET_SILVER_OHLC_OBJECT_INVALID")
        for source_name, target_name in (
            ("open", "open"),
            ("high", "high"),
            ("low", "low"),
            ("close", "close"),
        ):
            value = ohlc.get(source_name) if isinstance(ohlc, dict) else None
            values[target_name] = _price(value)
        volume = tick.get("volume")
        oi = tick.get("oi")
        if volume is not None and (type(volume) is not int or volume < 0):
            raise ValueError("MEDALLION_MARKET_SILVER_VOLUME_INVALID")
        if oi is not None and (type(oi) is not int or oi < 0):
            raise ValueError("MEDALLION_MARKET_SILVER_OI_INVALID")
        revision = (
            _sha(_canonical(["medallion-market-silver@2", event_id, envelope_hash, payload_hash]).encode())
            if canonical_ref is None
            else _sha(_canonical([VERSION, event_id, envelope_hash, payload_hash, canonical_ref]).encode())
        )
        lineage.append((event_id, envelope_hash, payload_hash))
        rows.append(
            (
                event_id,
                envelope_hash,
                payload_hash,
                capture_session_id,
                record_id,
                token,
                canonical_ref if canonical_ref != str(token) else None,
                event_clock,
                receipt,
                last,
                values["open"],
                values["high"],
                values["low"],
                values["close"],
                volume,
                oi,
                payload,
                revision,
            )
        )
        progress_now = time.perf_counter()
        if processed_count == len(selected) or progress_now >= next_validation_progress:
            logger.info(
                "Silver normalization progress stage=python_validation session=%s processed=%d total=%d "
                "segment=%s record=%s python_workers=1",
                capture_session_id,
                processed_count,
                len(selected),
                _segment_for_record(record_id, segment_record_ends) or "unknown",
                record_id,
            )
            next_validation_progress = progress_now + 10.0
    logger.info(
        "Silver normalization stage completed stage=python_validation session=%s selected_rows=%d duration_ms=%.2f",
        capture_session_id,
        len(selected),
        (time.perf_counter() - validation_started) * 1000,
    )
    lineage_started = time.perf_counter()
    logger.info("Silver normalization stage started stage=lineage_hash session=%s", capture_session_id)
    lineage_hash = _sha(_canonical(lineage).encode())
    logger.info(
        "Silver normalization stage completed stage=lineage_hash session=%s rows=%d duration_ms=%.2f",
        capture_session_id,
        len(lineage),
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
    inserted_count = 0
    existing_count = 0
    with ledger.execution(job):
        write_started = time.perf_counter()
        next_write_progress = write_started + 10.0
        logger.info(
            "Silver normalization stage started stage=silver_write session=%s rows=%d",
            capture_session_id,
            len(rows),
        )
        conn.execute("BEGIN TRANSACTION")
        try:
            for processed_count, row in enumerate(rows, start=1):
                existing = conn.execute(
                    "SELECT envelope_hash, payload_hash, source_revision, instrument_ref "
                    'FROM "silver"."market_observations" WHERE capture_event_id=?',
                    [row[0]],
                ).fetchone()
                expected = (row[1], row[2], row[17], row[6])
                if existing is not None:
                    if existing != expected:
                        raise ValueError("MEDALLION_MARKET_SILVER_IMMUTABLE_CONFLICT")
                    existing_count += 1
                else:
                    conn.execute(
                        'INSERT INTO "silver"."market_observations" ('
                        "capture_event_id, envelope_hash, payload_hash, capture_session_id, "
                        "source_record_id, instrument_token, instrument_ref, exchange_ts, received_at, "
                        "last_price, open_price, high_price, low_price, close_price, volume, oi, "
                        "source_payload, source_revision, normalized_at, source_observation_id, "
                        "revision_id, recorded_at, job_id, publication_asserted, "
                        "decision_eligibility_asserted) VALUES "
                        "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        [
                            *row,
                            datetime.now(UTC),
                            row[0],
                            row[17],
                            datetime.now(UTC),
                            job,
                            False,
                            False,
                        ],
                    )
                    inserted_count += 1
                progress_now = time.perf_counter()
                if processed_count == len(rows) or progress_now >= next_write_progress:
                    logger.info(
                        "Silver normalization progress stage=silver_write session=%s processed=%d total=%d "
                        "inserted=%d existing=%d segment=%s record=%s python_workers=1",
                        capture_session_id,
                        processed_count,
                        len(rows),
                        inserted_count,
                        existing_count,
                        _segment_for_record(str(row[4]), segment_record_ends) or "unknown",
                        row[4],
                    )
                    next_write_progress = progress_now + 10.0
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        logger.info(
            "Silver normalization stage completed stage=silver_write session=%s rows=%d inserted=%d "
            "existing=%d duration_ms=%.2f",
            capture_session_id,
            len(rows),
            inserted_count,
            existing_count,
            (time.perf_counter() - write_started) * 1000,
        )
    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "source_observations": len(rows),
        "lineage_sha256": lineage_hash,
        "job_id": job,
        "decision_eligible": False,
    }

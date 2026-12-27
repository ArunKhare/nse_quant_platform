"""Audited historical India VIX CSV ingestion into Medallion Bronze and Silver."""

from __future__ import annotations

import csv
import io
import math
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.json_codec import canonical_hash_bytes
from nse_quant.data_platform.json_codec import sha256_hex as _sha

VERSION = "india-vix-historical-csv@1"
SOURCE = "india_vix_historical_csv"
FORMAT = "india_vix_historical_row@1"
CAPTURE_COMMAND = "capture.india_vix_history_csv@1"
NORMALIZE_COMMAND = "normalize.india_vix_history_silver@1"
SILVER = "silver.india_vix_eod_history"
IMPORTS = "silver.india_vix_history_imports"
IST = ZoneInfo("Asia/Kolkata")
COLUMNS = ("Date", "Open", "High", "Low", "Close", "Prev. Close", "Change", "% Change")


class IndiaVixHistoryRejected(ValueError):
    """Historical India VIX input failed its governed source contract."""


def _json(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _number(value: str, name: str, optional: bool = False) -> float | None:
    if optional and not value.strip():
        return None
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise IndiaVixHistoryRejected(f"VIX_{name.upper()}_INVALID") from exc
    if not math.isfinite(result):
        raise IndiaVixHistoryRejected(f"VIX_{name.upper()}_NONFINITE")
    return result


def parse_csv(raw: bytes) -> tuple[dict[str, Any], ...]:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= 16_777_216:
        raise IndiaVixHistoryRejected("VIX_FILE_BOUND")
    try:
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    except UnicodeDecodeError as exc:
        raise IndiaVixHistoryRejected("VIX_FILE_ENCODING") from exc
    if tuple(reader.fieldnames or ()) != COLUMNS:
        raise IndiaVixHistoryRejected("VIX_HEADER_MISMATCH")
    result: list[dict[str, Any]] = []
    prior: date | None = None
    for line, source in enumerate(reader, 2):
        try:
            day = datetime.strptime(source["Date"], "%d-%b-%Y").date()
        except (TypeError, ValueError) as exc:
            raise IndiaVixHistoryRejected(f"VIX_DATE_INVALID_LINE_{line}") from exc
        if prior is not None and day <= prior:
            raise IndiaVixHistoryRejected("VIX_DATES_NOT_UNIQUE_AND_ORDERED")
        prior = day
        values = {
            "open": _number(source["Open"], "open"),
            "high": _number(source["High"], "high"),
            "low": _number(source["Low"], "low"),
            "close": _number(source["Close"], "close"),
            "previous_close": _number(source["Prev. Close"], "previous_close"),
            "change_value": _number(source["Change"], "change"),
            "percent_change": _number(source["% Change"], "percent_change", True),
        }
        if values["close"] is None or values["close"] <= 0:
            raise IndiaVixHistoryRejected(f"VIX_CLOSE_INVALID_LINE_{line}")
        o, h, low, prev = (values[k] for k in ("open", "high", "low", "previous_close"))
        if (o, h, low, prev) == (0.0, 0.0, 0.0, 0.0):
            quality = "partial_ohlc_close_valid"
        elif any(v is None or v <= 0 for v in (o, h, low, prev)):
            raise IndiaVixHistoryRejected(f"VIX_OHLC_PARTIAL_PATTERN_LINE_{line}")
        else:
            assert o is not None and h is not None and low is not None
            close_value = values["close"]
            assert close_value is not None
            if h < max(o, close_value, low) or low > min(o, close_value, h):
                raise IndiaVixHistoryRejected(f"VIX_OHLC_RELATIONSHIP_LINE_{line}")
            quality = "complete_ohlc"
        result.append(
            {
                "trade_date": day.isoformat(),
                **values,
                "quality_state": quality,
                "source_row_number": line,
                "source_date_text": source["Date"],
            }
        )
        if len(result) > 10_000:
            raise IndiaVixHistoryRejected("VIX_ROW_BOUND")
    if not result:
        raise IndiaVixHistoryRejected("VIX_EMPTY_FILE")
    return tuple(result)


def initialize(conn: Any) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS silver")
    conn.execute(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
        trade_date DATE NOT NULL, close DOUBLE NOT NULL, open DOUBLE, high DOUBLE, low DOUBLE,
        previous_close DOUBLE, change_value DOUBLE, percent_change DOUBLE,
        quality_state VARCHAR NOT NULL, source_row_number INTEGER NOT NULL,
        source_date_text VARCHAR NOT NULL, source_file_sha256 VARCHAR NOT NULL,
        capture_event_id VARCHAR NOT NULL, envelope_hash VARCHAR NOT NULL,
        payload_hash VARCHAR NOT NULL, recorded_at TIMESTAMPTZ NOT NULL,
        normalize_job_id VARCHAR NOT NULL, publication_asserted BOOLEAN NOT NULL DEFAULT FALSE,
        decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE,
        PRIMARY KEY(trade_date, source_file_sha256))""")
    conn.execute(f"""CREATE TABLE IF NOT EXISTS {IMPORTS} (
        source_file_sha256 VARCHAR PRIMARY KEY, source_file_name VARCHAR NOT NULL,
        source_byte_count BIGINT NOT NULL, source_row_count BIGINT NOT NULL,
        first_trade_date DATE NOT NULL, last_trade_date DATE NOT NULL,
        bronze_batch_key VARCHAR NOT NULL, bronze_batch_fingerprint VARCHAR NOT NULL,
        bronze_job_id VARCHAR NOT NULL, silver_job_id VARCHAR NOT NULL,
        imported_at TIMESTAMPTZ NOT NULL, decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)""")


def import_csv(
    conn: Any, *, path: Path, actor_id: str, code_revision: str, imported_at: datetime | None = None
) -> dict[str, Any]:
    if not isinstance(path, Path) or path.is_symlink() or not path.is_file():
        raise IndiaVixHistoryRejected("VIX_SOURCE_NOT_REGULAR_FILE")
    if not actor_id.strip() or not code_revision.strip():
        raise IndiaVixHistoryRejected("VIX_AUDIT_IDENTITY_REQUIRED")
    clock = imported_at or datetime.now(UTC)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise IndiaVixHistoryRejected("VIX_IMPORT_CLOCK_NAIVE")
    raw = path.read_bytes()
    rows = parse_csv(raw)
    file_sha = _sha(raw)
    initialize(conn)
    old = conn.execute(
        f"SELECT source_row_count,bronze_batch_key,silver_job_id FROM {IMPORTS} WHERE source_file_sha256=?",
        [file_sha],
    ).fetchone()
    if old:
        return {
            "status": "EXACT_RETRY",
            "source_file_sha256": file_sha,
            "row_count": old[0],
            "bronze_batch_key": old[1],
            "silver_job_id": old[2],
            "decision_eligibility_asserted": False,
        }
    session = "india-vix-csv:" + file_sha
    events = tuple(
        BronzeEvent(
            source=SOURCE,
            capture_session_id=session,
            source_record_id=row["trade_date"],
            received_at=clock,
            payload=_json({"version": VERSION, "source_file_sha256": file_sha, "row": row}),
            payload_format=FORMAT,
            origin_kind="historical_import",
            exchange_ts=datetime.combine(date.fromisoformat(row["trade_date"]), time(15, 30), tzinfo=IST),
            instrument_ref="NSE:INDIA VIX",
        )
        for row in rows
    )
    store = BronzeEventStore(conn)
    store.verify_target()
    batch_key = "india-vix-history:" + file_sha
    ledger = AuditLedger(conn)
    bronze_job = ledger.plan_job(
        command_name=CAPTURE_COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + file_sha,
        code_revision=code_revision,
        config_hash=file_sha,
    )
    with ledger.execution(bronze_job):
        receipt = store.append_batch(
            events, batch_key=batch_key, input_artifact=raw, job_id=bronze_job, max_events=10_000
        )
    if receipt.conflict_variants:
        raise IndiaVixHistoryRejected("VIX_BRONZE_CONFLICT")
    table = store.object_name("event_variants")
    pins = conn.execute(
        f"""SELECT capture_event_id,envelope_hash,payload_hash,payload
        FROM {table} WHERE source=? AND capture_session_id=? ORDER BY source_record_id""",
        [SOURCE, session],
    ).fetchall()
    if len(pins) != len(rows):
        raise IndiaVixHistoryRejected("VIX_BRONZE_COUNT_MISMATCH")
    for pin, event, row in zip(pins, events, rows, strict=True):
        if (pin[0], pin[1], pin[2], bytes(pin[3])) != (
            event.capture_event_id,
            event.envelope_hash,
            event.payload_hash,
            event.payload,
        ) or event.source_record_id != row["trade_date"]:
            raise IndiaVixHistoryRejected("VIX_BRONZE_REPLAY_MISMATCH")
    silver_job = ledger.plan_job(
        command_name=NORMALIZE_COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + file_sha,
        code_revision=code_revision,
        config_hash=file_sha,
    )
    recorded = clock.astimezone(UTC)
    with ledger.execution(silver_job):
        conn.execute("BEGIN TRANSACTION")
        try:
            for pin, row in zip(pins, rows, strict=True):
                values = [
                    date.fromisoformat(row["trade_date"]),
                    row["close"],
                    row["open"],
                    row["high"],
                    row["low"],
                    row["previous_close"],
                    row["change_value"],
                    row["percent_change"],
                    row["quality_state"],
                    row["source_row_number"],
                    row["source_date_text"],
                    file_sha,
                    pin[0],
                    pin[1],
                    pin[2],
                    recorded,
                    silver_job,
                    False,
                    False,
                ]
                conn.execute(f"INSERT INTO {SILVER} VALUES ({','.join(['?'] * 19)}) ON CONFLICT DO NOTHING", values)
                check = conn.execute(
                    f"SELECT close,quality_state,capture_event_id,envelope_hash,payload_hash,"
                    f"normalize_job_id,publication_asserted,decision_eligibility_asserted "
                    f"FROM {SILVER} WHERE trade_date=? AND source_file_sha256=?",
                    [date.fromisoformat(row["trade_date"]), file_sha],
                ).fetchone()
                if check != (row["close"], row["quality_state"], pin[0], pin[1], pin[2], silver_job, False, False):
                    raise IndiaVixHistoryRejected("VIX_SILVER_RETRY_MISMATCH")
            conn.execute(
                f"INSERT INTO {IMPORTS} VALUES ({','.join(['?'] * 12)})",
                [
                    file_sha,
                    path.name,
                    len(raw),
                    len(rows),
                    date.fromisoformat(rows[0]["trade_date"]),
                    date.fromisoformat(rows[-1]["trade_date"]),
                    batch_key,
                    receipt.batch_fingerprint,
                    bronze_job,
                    silver_job,
                    recorded,
                    False,
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "IMPORTED",
        "source_file_sha256": file_sha,
        "source_file_name": path.name,
        "source_byte_count": len(raw),
        "row_count": len(rows),
        "first_trade_date": rows[0]["trade_date"],
        "last_trade_date": rows[-1]["trade_date"],
        "quality_counts": {
            q: sum(row["quality_state"] == q for row in rows) for q in ("complete_ohlc", "partial_ohlc_close_valid")
        },
        "bronze_batch_key": batch_key,
        "bronze_batch_fingerprint": receipt.batch_fingerprint,
        "bronze_job_id": bronze_job,
        "silver_job_id": silver_job,
        "decision_eligibility_asserted": False,
    }


def read_eod_history(
    conn: Any, *, as_of: datetime, source_file_sha256: str | None = None
) -> tuple[dict[str, Any], ...]:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise IndiaVixHistoryRejected("VIX_AS_OF_MUST_BE_AWARE")
    query = f"""SELECT trade_date,close,open,high,low,previous_close,change_value,percent_change,
        quality_state,source_file_sha256,capture_event_id,envelope_hash,payload_hash,recorded_at
        FROM {SILVER} WHERE trade_date < ? AND recorded_at <= ?"""
    args: list[Any] = [as_of.astimezone(IST).date(), as_of]
    if source_file_sha256 is not None:
        query += " AND source_file_sha256=?"
        args.append(source_file_sha256)
    query += " ORDER BY trade_date,recorded_at,source_file_sha256"
    rows = conn.execute(query, args).fetchall()
    result: list[dict[str, Any]] = []
    by_session: dict[date, list[tuple[Any, ...]]] = {}
    for row in rows:
        by_session.setdefault(row[0], []).append(row)
    for session, variants in sorted(by_session.items()):
        # Updated full-history CSVs legitimately repeat unchanged observations.
        # Conflicting values remain ambiguous and fail closed; identical values
        # resolve to the latest knowledge-time revision with deterministic ties.
        canonical_values = tuple(variants[0][1:9])
        if any(tuple(row[1:9]) != canonical_values for row in variants[1:]):
            raise IndiaVixHistoryRejected("VIX_MULTIPLE_SOURCE_VARIANTS_FOR_SESSION")
        selected = max(variants, key=lambda row: (row[13], row[9]))
        result.append(
            {
                "trade_date": session,
                "close": float(selected[1]),
                "source": "india_vix_eod",
                "source_file_sha256": selected[9],
                "capture_event_id": selected[10],
                "envelope_hash": selected[11],
                "payload_hash": selected[12],
                "quality_state": selected[8],
                "recorded_at": selected[13],
                "source_variant_count": len(variants),
                "decision_eligibility_asserted": False,
            }
        )
    return tuple(result)

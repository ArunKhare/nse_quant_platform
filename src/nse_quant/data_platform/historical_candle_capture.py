"""Durable capture of provider-returned historical one-minute candles.

Kite REST returns decoded candle records rather than raw response bytes. This
module preserves a deterministic JSON representation of each returned record
inside the existing durable capture journal; it does not synthesize candles
from WebSocket ticks.
"""
from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp

PAYLOAD_FORMAT = "kite_historical_candle_json@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"


def _json_default(value: object) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Unsupported historical candle value: {type(value).__name__}")


def encode_historical_candle(
    candle: dict[str, Any],
    *,
    expected_symbol: str,
    expected_instrument_token: int,
) -> tuple[bytes, datetime, str]:
    """Encode one decoded Kite candle and return bytes, exchange time, instrument ref."""
    if not isinstance(candle, dict):
        raise TypeError("Historical candle must be a mapping")
    symbol = candle.get("symbol")
    token = candle.get("instrument_token")
    interval = candle.get("interval")
    if symbol != expected_symbol or token != expected_instrument_token or interval != "1m":
        raise ValueError("HISTORICAL_CANDLE_SOURCE_IDENTITY_MISMATCH")
    candle_ts = normalize_kite_rest_timestamp(candle.get("date"), field="date")
    if candle_ts is None:
        raise ValueError("HISTORICAL_CANDLE_TIMESTAMP_REQUIRED")
    payload = json.dumps(
        candle,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        default=_json_default,
    ).encode("utf-8")
    if not 0 < len(payload) <= 1_048_576:
        raise ValueError("HISTORICAL_CANDLE_PAYLOAD_SIZE_INVALID")
    instrument_ref = f"NSE:{expected_symbol}:{expected_instrument_token}:1m"
    return payload, candle_ts, instrument_ref


def capture_provider_candles(
    *,
    journal_root: Path,
    session_id: str,
    candles: list[dict[str, Any]],
    symbol: str,
    instrument_token: int,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    """Journal provider-captured 1m candles under a separately audited session."""
    if not candles:
        return {"status": "EMPTY", "session_id": None, "record_count": 0}
    if not all(isinstance(value, str) and value.strip() for value in (session_id, symbol, actor_id, code_revision)):
        raise ValueError("HISTORICAL_CANDLE_CAPTURE_IDENTITY_REQUIRED")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise ValueError("HISTORICAL_CANDLE_INSTRUMENT_TOKEN_INVALID")

    journal_root.mkdir(parents=True, exist_ok=True)
    journal = RawFrameJournal(
        journal_root / session_id,
        session_id,
        source=SOURCE,
        origin_kind=ORIGIN_KIND,
    )
    audit_conn = duckdb.connect(str(journal.directory / "audit.duckdb"))
    worker: RawFrameJournalWorker | None = None
    ledger: AuditLedger | None = None
    job_id: str | None = None
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        config = hashlib.sha256(
            (PAYLOAD_FORMAT + ";provider=kite;interval=1m;origin=historical_import").encode()
        ).hexdigest()
        job_id = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id=actor_id,
            scope_ref="sha256:" + hashlib.sha256(session_id.encode()).hexdigest(),
            code_revision=code_revision,
            config_hash=config,
        )
        ledger.transition(job_id, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=job_id)
        received_at = datetime.now(UTC)
        submitted = 0
        for candle in candles:
            payload, exchange_ts, instrument_ref = encode_historical_candle(
                candle,
                expected_symbol=symbol,
                expected_instrument_token=instrument_token,
            )
            if not worker.submit_observation(
                payload,
                payload_format=PAYLOAD_FORMAT,
                received_at=received_at,
                exchange_ts=exchange_ts,
                instrument_ref=instrument_ref,
            ):
                raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_INTAKE_REJECTED")
            submitted += 1
        if not worker.close(clean=True):
            raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_NOT_DURABLE")
        ledger.transition(job_id, JobState.SUCCEEDED)
        return {
            "status": "CLOSED",
            "session_id": session_id,
            "record_count": submitted,
            "audit_job_id": job_id,
            "decision_eligible": False,
        }
    except BaseException:
        if worker is not None:
            try:
                worker.close(clean=False)
            except Exception:
                pass
        else:
            try:
                journal.close(clean=False, audit_job_id=job_id or "capture-initialization-failed")
            except Exception:
                pass
        if ledger is not None and job_id is not None:
            try:
                ledger.transition(job_id, JobState.FAILED, "CAPTURE_FAILED")
            except Exception:
                pass
        raise
    finally:
        audit_conn.close()

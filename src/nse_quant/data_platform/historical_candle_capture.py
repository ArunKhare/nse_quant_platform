"""Durable capture of provider-returned historical 1m and daily candles.

Kite REST returns decoded candle records rather than raw response bytes. This
module preserves a deterministic JSON representation of each returned record
inside the existing durable capture journal; it does not synthesize candles
from WebSocket ticks.
"""
from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Iterator
from contextlib import suppress
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp

PAYLOAD_FORMAT = "kite_historical_candle_json@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"


def iter_historical_candle_ranges(
    start: datetime,
    end: datetime,
    *,
    max_days: int,
) -> Iterator[tuple[datetime, datetime]]:
    """Yield contiguous request windows within the provider limit; APIs may repeat endpoints."""
    if (
        start.tzinfo is None
        or start.utcoffset() is None
        or end.tzinfo is None
        or end.utcoffset() is None
        or end <= start
        or type(max_days) is not int
        or max_days <= 0
    ):
        raise ValueError("HISTORICAL_CANDLE_RANGE_INVALID")
    cursor = start
    while cursor < end:
        chunk_end = min(cursor + timedelta(days=max_days), end)
        yield cursor, chunk_end
        cursor = chunk_end


def _capture_config_hash(
    *,
    interval: str,
    acquisition_config: dict[str, object] | None,
) -> str:
    """Fingerprint effective, non-secret acquisition settings in the audit job."""
    settings = get_settings()
    chunk_setting = (
        "historical_day_chunk_days" if interval == "day" else "historical_1m_chunk_days"
    )
    effective_config: dict[str, object] = {
        "historical_request_min_interval_seconds": (
            settings.market_data.kite.historical_request_min_interval_seconds
        ),
        chunk_setting: getattr(settings.market_data.kite, chunk_setting),
        "max_in_flight_requests": settings.market_data.acquisition.max_in_flight_requests,
    }
    if acquisition_config is not None:
        effective_config.update(acquisition_config)
    allowed_keys = {
        "historical_request_min_interval_seconds",
        "historical_1m_chunk_days",
        "historical_day_chunk_days",
        "max_in_flight_requests",
    }
    if set(effective_config) - allowed_keys:
        raise ValueError("HISTORICAL_CANDLE_ACQUISITION_CONFIG_UNSUPPORTED_KEYS")
    document = {
        "payload_format": PAYLOAD_FORMAT,
        "provider": "kite",
        "interval": interval,
        "origin_kind": ORIGIN_KIND,
        "acquisition": effective_config,
    }
    canonical = json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _json_default(value: object) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Unsupported historical candle value: {type(value).__name__}")


def encode_historical_candle(
    candle: dict[str, Any],
    *,
    expected_symbol: str,
    expected_instrument_token: int,
    expected_interval: str = "1m",
) -> tuple[bytes, datetime, str]:
    """Encode one decoded Kite candle and return bytes, exchange time, instrument ref."""
    if not isinstance(candle, dict):
        raise TypeError("Historical candle must be a mapping")
    symbol = candle.get("symbol")
    token = candle.get("instrument_token")
    interval = candle.get("interval")
    if (
        symbol != expected_symbol
        or token != expected_instrument_token
        or interval != expected_interval
        or expected_interval not in {"1m", "day"}
    ):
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
    instrument_ref = f"NSE:{expected_symbol}:{expected_instrument_token}:{expected_interval}"
    return payload, candle_ts, instrument_ref


class ProviderCandleCaptureSession:
    """One audited, single-interval historical-candle journal session owned by kite_stream."""

    def __init__(
        self,
        *,
        journal_root: Path,
        session_id: str,
        actor_id: str,
        code_revision: str,
        interval: str = "1m",
        acquisition_config: dict[str, object] | None = None,
    ) -> None:
        if interval not in {"1m", "day"}:
            raise ValueError("HISTORICAL_CANDLE_INTERVAL_UNSUPPORTED")
        if not all(
            isinstance(value, str) and value.strip()
            for value in (session_id, actor_id, code_revision)
        ):
            raise ValueError("HISTORICAL_CANDLE_CAPTURE_IDENTITY_REQUIRED")
        journal_root.mkdir(parents=True, exist_ok=True)
        journal = RawFrameJournal(
            journal_root / session_id,
            session_id,
            source=SOURCE,
            origin_kind=ORIGIN_KIND,
        )
        self._audit_conn = duckdb.connect(str(journal.directory / "audit.duckdb"))
        self._ledger = AuditLedger(self._audit_conn)
        self._ledger.initialize()
        config = _capture_config_hash(interval=interval, acquisition_config=acquisition_config)
        self.job_id = self._ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id=actor_id,
            scope_ref="sha256:" + hashlib.sha256(session_id.encode()).hexdigest(),
            code_revision=code_revision,
            config_hash=config,
        )
        self._ledger.transition(self.job_id, JobState.RUNNING)
        self.session_id = session_id
        self.interval = interval
        self.directory = journal.directory
        self._worker = RawFrameJournalWorker(journal, audit_job_id=self.job_id)
        self._closed = False
        self._submitted = 0

    @property
    def submitted_count(self) -> int:
        return self._submitted

    @property
    def durable_count(self) -> int:
        return self._worker.durable_count

    @property
    def last_error(self) -> str | None:
        return self._worker.last_error

    def submit_candles(
        self,
        candles: list[dict[str, Any]],
        *,
        symbol: str,
        instrument_token: int,
    ) -> int:
        if self._closed:
            raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_SESSION_CLOSED")
        received_at = datetime.now(UTC)
        submitted = 0
        for candle in candles:
            # REST backfills run on the owner thread, so apply backpressure rather
            # than turning a large warm-up range into a failed bounded queue.
            backpressure_deadline = time.monotonic() + 30.0
            while self._worker.pending_count >= 4096:
                if self._worker.failed:
                    raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_WORKER_FAILED")
                if time.monotonic() >= backpressure_deadline:
                    self._worker.mark_failed("HISTORICAL_CANDLE_BACKPRESSURE_TIMEOUT")
                    raise RuntimeError("HISTORICAL_CANDLE_BACKPRESSURE_TIMEOUT")
                time.sleep(0.005)
            payload, exchange_ts, instrument_ref = encode_historical_candle(
                candle,
                expected_symbol=symbol,
                expected_instrument_token=instrument_token,
                expected_interval=self.interval,
            )
            if not self._worker.submit_observation(
                payload,
                payload_format=PAYLOAD_FORMAT,
                received_at=received_at,
                exchange_ts=exchange_ts,
                instrument_ref=instrument_ref,
            ):
                raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_INTAKE_REJECTED")
            submitted += 1
        self._submitted += submitted
        return submitted

    def close(self, *, clean: bool) -> bool:
        if self._closed:
            return False
        self._closed = True
        succeeded = False
        try:
            durable = self._worker.close(clean=clean)
            succeeded = clean and durable
            self._ledger.transition(
                self.job_id,
                JobState.SUCCEEDED if succeeded else JobState.FAILED,
                None if succeeded else "CAPTURE_FAILED",
            )
            return succeeded
        except BaseException:
            with suppress(Exception):
                self._ledger.transition(self.job_id, JobState.FAILED, "CAPTURE_FAILED")
            raise
        finally:
            self._audit_conn.close()


def capture_provider_candles(
    *,
    journal_root: Path,
    session_id: str,
    candles: list[dict[str, Any]],
    symbol: str,
    instrument_token: int,
    actor_id: str,
    code_revision: str,
    interval: str = "1m",
    acquisition_config: dict[str, object] | None = None,
) -> dict[str, object]:
    """One-shot wrapper for importing a finite historical candle batch."""
    if not candles:
        return {"status": "EMPTY", "session_id": None, "record_count": 0}
    session = ProviderCandleCaptureSession(
        journal_root=journal_root,
        session_id=session_id,
        actor_id=actor_id,
        code_revision=code_revision,
        interval=interval,
        acquisition_config=acquisition_config,
    )
    try:
        submitted = session.submit_candles(
            candles,
            symbol=symbol,
            instrument_token=instrument_token,
        )
        clean = session.close(clean=True)
        if not clean:
            raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_NOT_DURABLE")
        return {
            "status": "CLOSED",
            "session_id": session_id,
            "record_count": submitted,
            "audit_job_id": session.job_id,
            "decision_eligible": False,
        }
    except BaseException:
        if not session._closed:
            session.close(clean=False)
        raise

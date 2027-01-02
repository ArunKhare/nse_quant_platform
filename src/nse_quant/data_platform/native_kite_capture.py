"""Source-preserving Kite capture journal and bounded asynchronous intake writer.

RawFrameJournal provides synchronous append/fsync semantics. RawFrameJournalWorker
keeps tick serialization, disk writes and fsync off the existing WebSocket callback
using a bounded volatile queue; only fsynced records with persisted acknowledgement
checkpoints are counted durable.
Sealed JSONL segments are compatible with the Bronze envelope importer.
"""

from __future__ import annotations

import base64
import hashlib
import os
import queue
import re
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any, BinaryIO

from nse_quant.data_platform.json_codec import (
    canonical_hash_bytes,
    dumps_bytes,
    loads,
    sha256_hex,
)

_HEX64_RE = re.compile(r"^[a-f0-9]{64}\Z")
_SEGMENT_FILENAME_RE = re.compile(r"^segment-[0-9]{6}\.jsonl\Z")


def file_hash(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as handle:
        # Sealed capture segments are capped at 8 MiB. A larger buffered read
        # keeps verification streaming while avoiding multiple small reads per
        # segment during full-session checksum passes.
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def _write_new_bytes(path: Path, raw: bytes) -> None:
    with path.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())


def _new_json(path: Path, value: object) -> None:
    _write_new_bytes(path, canonical_hash_bytes(value))


def _new_canonical_json(path: Path, value: object) -> None:
    _write_new_bytes(path, canonical_hash_bytes(value))


def _write_all(handle: BinaryIO, data: bytes) -> None:
    pending = memoryview(data)
    while pending:
        written = handle.write(pending)
        if written is None or written <= 0:
            raise OSError("Short journal write")
        pending = pending[written:]


class CaptureFailure(RuntimeError):
    """Capture is no longer eligible to report a clean session."""


class RawFrameJournal:
    def __init__(
        self,
        session_dir: Path,
        session_id: str,
        *,
        max_segment_bytes: int = 8_388_608,
        max_segment_records: int = 1000,
        max_session_bytes: int = 1_073_741_824,
        source: str = "kite_websocket",
        origin_kind: str = "live_provider",
    ) -> None:
        if not session_id.strip():
            raise ValueError("Session identity is required")
        if not 2048 <= max_segment_bytes <= 8_388_608:
            raise ValueError("Segment limit must be 2 KiB to 8 MiB")
        if not 1 <= max_segment_records <= 1000:
            raise ValueError("Segment record limit must be 1 to 1000")
        if max_session_bytes < max_segment_bytes:
            raise ValueError("Session capacity must cover at least one full segment")
        if source not in {"kite_websocket", "kite_rest_historical"}:
            raise ValueError("Unsupported Kite capture source")
        allowed_origins = {"live_provider", "historical_import"}
        if origin_kind not in allowed_origins:
            raise ValueError("Unsupported capture origin kind")
        if (source == "kite_websocket") != (origin_kind == "live_provider"):
            raise ValueError("Capture source and origin kind are incompatible")
        self.source = source
        self.origin_kind = origin_kind
        self.max_session_bytes = max_session_bytes
        self._total_bytes = 0
        self.directory = session_dir
        self.directory.mkdir(parents=True, exist_ok=False)
        self.session_id = session_id
        self.max_segment_bytes = max_segment_bytes
        self.max_segment_records = max_segment_records
        self._lock = Lock()
        self._handle: BinaryIO | None = None
        self._path: Path | None = None
        self._segment_hasher: Any = None
        self._segment_records = 0
        self._segment_bytes = 0
        self._segment_index = 0
        self._total_records = 0
        self._seals: list[str] = []
        self._ack_sequence = 0
        self._instrument_manifest_sha256: str | None = None
        self._failed = False
        self._closed = False
        _new_json(
            self.directory / "session_start.json",
            {
                "journal_version": 1,
                "acknowledgement_version": 1,
                "capture_session_id": session_id,
                "source": self.source,
                "origin_kind": self.origin_kind,
                "started_at": datetime.now(UTC).isoformat(),
                "max_segment_bytes": max_segment_bytes,
                "max_segment_records": max_segment_records,
                "max_session_bytes": max_session_bytes,
            },
        )

    def set_instrument_manifest(self, instrument_refs_by_token: dict[int, str]) -> str:
        """Persist the immutable token-to-canonical-instrument subscription inventory."""
        if self.source != "kite_websocket":
            raise CaptureFailure("Instrument manifests are supported only for live Kite WebSocket sessions")
        if not isinstance(instrument_refs_by_token, dict) or not instrument_refs_by_token:
            raise ValueError("A nonempty instrument subscription manifest is required")
        normalized: dict[str, str] = {}
        for token, instrument_ref in instrument_refs_by_token.items():
            if type(token) is not int or token <= 0:
                raise ValueError("Subscription manifest tokens must be positive integers")
            if (
                not isinstance(instrument_ref, str)
                or not instrument_ref.strip()
                or instrument_ref.split(":")[-1] != str(token)
            ):
                raise ValueError("Subscription manifest instrument identity is invalid")
            normalized[str(token)] = instrument_ref
        if len(set(normalized.values())) != len(normalized):
            raise ValueError("Subscription manifest contains duplicate canonical identities")
        with self._lock:
            if self._closed or self._failed or self._total_records or self._instrument_manifest_sha256 is not None:
                raise CaptureFailure("Instrument manifest must be pinned once before capture begins")
            payload = canonical_hash_bytes(
                {
                    "manifest_version": 1,
                    "capture_session_id": self.session_id,
                    "instruments": normalized,
                }
            )
            _write_new_bytes(self.directory / "instrument_manifest.json", payload)
            self._instrument_manifest_sha256 = sha256_hex(payload)
            return self._instrument_manifest_sha256

    def _open_segment(self) -> None:
        self._segment_index += 1
        if self._segment_index > 999999:
            raise CaptureFailure("Segment sequence exhausted")
        self._path = self.directory / f"segment-{self._segment_index:06d}.jsonl"
        self._handle = self._path.open("xb", buffering=0)
        self._segment_hasher = hashlib.sha256()
        self._segment_records = 0
        self._segment_bytes = 0

    def _seal_segment(self) -> None:
        if self._handle is None or self._path is None:
            return
        self._handle.flush()
        os.fsync(self._handle.fileno())
        self._handle.close()
        self._handle = None
        segment_sha256 = self._segment_hasher.hexdigest() if self._segment_hasher is not None else file_hash(self._path)
        self._segment_hasher = None
        seal_name = self._path.name + ".seal.json"
        _new_json(
            self.directory / seal_name,
            {
                "journal_version": 1,
                "capture_session_id": self.session_id,
                "file": self._path.name,
                "sha256": segment_sha256,
                "bytes": self._segment_bytes,
                "records": self._segment_records,
            },
        )
        self._seals.append(seal_name)

    def _flush_segment_buffer(self, segment_buffer: list[bytes]) -> None:
        if not segment_buffer:
            return
        if self._handle is None:
            raise CaptureFailure("Journal handle unavailable")
        chunk = segment_buffer[0] if len(segment_buffer) == 1 else b"".join(segment_buffer)
        _write_all(self._handle, chunk)
        if self._segment_hasher is not None:
            self._segment_hasher.update(chunk)
        segment_buffer.clear()

    def append(
        self,
        payload: bytes,
        *,
        received_at: datetime,
        payload_format: str,
        exchange_ts: datetime | None = None,
        provider_event_id: str | None = None,
        instrument_ref: str | None = None,
    ) -> str:
        """Append one observation using the same durable batch contract."""
        return self.append_batch(
            (
                (
                    payload,
                    received_at,
                    payload_format,
                    exchange_ts,
                    provider_event_id,
                    instrument_ref,
                ),
            )
        )[0]

    def append_batch(
        self,
        records: tuple[tuple[bytes, datetime, str, datetime | None, str | None, str | None], ...],
    ) -> tuple[str, ...]:
        """Append a bounded ordered batch and fsync each touched segment."""
        if not isinstance(records, tuple) or not records or len(records) > 256:
            raise ValueError("Use a nonempty capture batch of at most 256 records")
        for (
            payload,
            received_at,
            payload_format,
            exchange_ts,
            provider_event_id,
            instrument_ref,
        ) in records:
            if not isinstance(payload, bytes) or len(payload) > 1_048_576:
                raise ValueError("Raw payload must be bytes and at most 1 MiB")
            if received_at.tzinfo is None or received_at.utcoffset() is None:
                raise ValueError("Receipt timestamp must be timezone-aware")
            if exchange_ts is not None and (
                not isinstance(exchange_ts, datetime) or exchange_ts.tzinfo is None or exchange_ts.utcoffset() is None
            ):
                raise ValueError("Exchange timestamp must be timezone-aware")
            if provider_event_id is not None and not isinstance(provider_event_id, str):
                raise ValueError("Provider event identity must be a string")
            if instrument_ref is not None and not isinstance(instrument_ref, str):
                raise ValueError("Provider instrument reference must be a string")
            if not isinstance(payload_format, str) or not payload_format.strip():
                raise ValueError("Payload format is required")
        with self._lock:
            if self._closed or self._failed:
                raise CaptureFailure("Journal is closed or failed")
            record_ids: list[str] = []
            payload_hashes: list[str] = []
            touched_segments: list[str] = []
            segment_buffer: list[bytes] = []
            try:
                for (
                    payload,
                    received_at,
                    payload_format,
                    exchange_ts,
                    provider_event_id,
                    instrument_ref,
                ) in records:
                    record_id = f"frame-{self._total_records + 1:012d}"
                    payload_hash = sha256_hex(payload)
                    line = dumps_bytes(
                        {
                            "envelope_version": 1,
                            "source": self.source,
                            "capture_session_id": self.session_id,
                            "source_record_id": record_id,
                            "received_at": received_at.astimezone(UTC).isoformat(),
                            "payload_base64": base64.b64encode(payload).decode("ascii"),
                            "payload_sha256": payload_hash,
                            "payload_format": payload_format,
                            "origin_kind": self.origin_kind,
                            "exchange_ts": (
                                exchange_ts.astimezone(UTC).isoformat() if exchange_ts is not None else None
                            ),
                            "provider_event_id": provider_event_id,
                            "instrument_ref": instrument_ref,
                        },
                        sort_keys=True,
                        allow_nan=False,
                        append_newline=True,
                    )

                    line_len = len(line)
                    if self._total_bytes + line_len > self.max_session_bytes:
                        raise CaptureFailure("Session byte budget exhausted")
                    if line_len > self.max_segment_bytes:
                        raise CaptureFailure("Frame envelope exceeds segment capacity")
                    if self._handle is not None and (
                        self._segment_bytes + line_len > self.max_segment_bytes
                        or self._segment_records >= self.max_segment_records
                    ):
                        self._flush_segment_buffer(segment_buffer)
                        self._seal_segment()
                    if self._handle is None:
                        self._open_segment()
                    if self._path is not None and (not touched_segments or touched_segments[-1] != self._path.name):
                        touched_segments.append(self._path.name)
                    segment_buffer.append(line)
                    self._segment_records += 1
                    self._segment_bytes += line_len
                    self._total_records += 1
                    self._total_bytes += line_len
                    record_ids.append(record_id)
                    payload_hashes.append(payload_hash)
                self._flush_segment_buffer(segment_buffer)
                if self._handle is not None:
                    self._handle.flush()
                    os.fsync(self._handle.fileno())
                self._ack_sequence += 1
                _new_json(
                    self.directory / f"ack-{self._ack_sequence:012d}.json",
                    {
                        "journal_version": 1,
                        "acknowledgement_version": 1,
                        "capture_session_id": self.session_id,
                        "ack_sequence": self._ack_sequence,
                        "first_record_id": record_ids[0],
                        "last_record_id": record_ids[-1],
                        "record_count": len(record_ids),
                        "payload_sha256": payload_hashes,
                        "segments": touched_segments,
                        "data_durable_at": datetime.now(UTC).isoformat(),
                    },
                )
                return tuple(record_ids)
            except BaseException:
                self._failed = True
                raise

    def close(self, *, clean: bool, audit_job_id: str, interrupted: bool = False) -> None:
        with self._lock:
            if self._closed:
                raise CaptureFailure("Session already closed")
            can_seal = not self._failed and (clean or (interrupted and self._total_records > 0))
            if can_seal:
                try:
                    self._seal_segment()
                except BaseException:
                    self._failed = True
                    raise
            elif self._handle is not None:
                self._handle.close()
                self._handle = None
                self._segment_hasher = None

            if clean and not self._failed:
                status = "CLOSED"
            elif interrupted and not self._failed and self._total_records > 0:
                status = "INTERRUPTED"
            else:
                status = "FAILED"

            _new_json(
                self.directory / "session_final.json",
                {
                    "journal_version": 1,
                    "capture_session_id": self.session_id,
                    "status": status,
                    "records": self._total_records,
                    "acknowledgement_count": self._ack_sequence,
                    "seals": self._seals,
                    "instrument_manifest_sha256": self._instrument_manifest_sha256,
                    "audit_job_id": audit_job_id,
                    "closed_at": datetime.now(UTC).isoformat(),
                },
            )
            self._closed = True


class KiteRawCallbacks:
    def __init__(self, journal: RawFrameJournal, tokens: tuple[int, ...]) -> None:
        if not tokens or any(type(token) is not int or token <= 0 for token in tokens):
            raise ValueError("Positive instrument tokens are required")
        if len(set(tokens)) != len(tokens):
            raise ValueError("Duplicate subscription tokens")
        self.journal = journal
        self.tokens = tokens
        self.connected = Event()
        self.closed = Event()
        self.stopping = Event()
        self.failed = Event()
        self.failure_code: str | None = None

    def _fail(self, client: Any, code: str) -> None:
        if self.failure_code is None:
            self.failure_code = code
        first_failure = not self.failed.is_set()
        self.failed.set()
        if first_failure:
            with suppress(Exception):
                client.close()

    def on_connect(self, client: Any, response: Any) -> None:
        try:
            client.subscribe(list(self.tokens))
            client.set_mode(client.MODE_FULL, list(self.tokens))
            self.connected.set()
        except Exception:
            self._fail(client, "SUBSCRIPTION_FAILED")
            raise

    def on_message(self, client: Any, payload: Any, is_binary: bool) -> None:
        received_at = datetime.now(UTC)
        if self.failed.is_set():
            raise CaptureFailure("Capture has failed")
        try:
            if isinstance(payload, bytes):
                raw = payload
                representation = "kite_ws_binary_payload" if is_binary else "kite_ws_text_bytes"
            elif isinstance(payload, str) and not is_binary:
                raw = payload.encode("utf-8")
                representation = "kite_ws_text_reencoded_utf8"
            else:
                raise TypeError("Unsupported SDK payload representation")
            self.journal.append(raw, received_at=received_at, payload_format=representation)
        except Exception:
            self._fail(client, "RAW_CAPTURE_FAILED")
            raise

    def on_error(self, client: Any, code: Any, reason: Any) -> None:
        self._fail(client, "SDK_ERROR")

    def on_close(self, client: Any, code: Any, reason: Any) -> None:
        self.closed.set()
        self.connected.clear()
        if not self.stopping.is_set():
            self._fail(client, "UNEXPECTED_DISCONNECT")


class RawFrameJournalWorker:
    """Bounded asynchronous writer for decoded ticks from the existing capture owner.

    The WebSocket callback only serializes and enqueues. File writes and fsync
    run on this worker thread. Queue overflow or a persistence error is visible
    as an incomplete capture session; observations are never silently accepted
    as durable.
    """

    def __init__(
        self,
        journal: RawFrameJournal,
        *,
        audit_job_id: str,
        queue_capacity: int = 8192,
        close_timeout_seconds: float = 10.0,
    ) -> None:
        if not audit_job_id.strip():
            raise ValueError("Capture audit job identity is required")
        if queue_capacity < 1:
            raise ValueError("Capture queue capacity must be positive")
        if close_timeout_seconds <= 0:
            raise ValueError("Capture close timeout must be positive")
        self.journal = journal
        self.audit_job_id = audit_job_id
        self._queue: queue.Queue[tuple[dict[str, Any] | bytes, datetime, str | None, datetime | None, str | None]] = (
            queue.Queue(maxsize=queue_capacity)
        )
        self._stop = Event()
        self._failed = Event()
        self._writer_failed = Event()
        self._closed = Event()
        self._lock = Lock()
        self._accepting = True
        self._closing = False
        self._dropped_during_shutdown = 0
        self._session_clean = True
        self._submitted = 0
        self._durable = 0
        self._rejected = 0
        self._last_error: str | None = None
        self._close_timeout_seconds = close_timeout_seconds
        self._thread = Thread(
            target=self._run,
            name=f"kite-capture-journal-{journal.session_id}",
            daemon=True,
        )
        self._thread.start()

    @staticmethod
    def _json_default(value: object) -> str:
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        raise TypeError(f"Unsupported decoded tick value: {type(value).__name__}")

    @classmethod
    def _encode_tick(
        cls,
        tick: dict[str, Any],
        received_at: datetime,
        instrument_ref: str | None = None,
    ) -> tuple[bytes, datetime, str, datetime | None, str | None, str | None]:
        raw = dumps_bytes(
            tick,
            sort_keys=True,
            allow_nan=False,
            default=cls._json_default,
        )
        exchange_ts = tick.get("exchange_timestamp")
        if exchange_ts is not None and (
            not isinstance(exchange_ts, datetime) or exchange_ts.tzinfo is None or exchange_ts.utcoffset() is None
        ):
            exchange_ts = None
        instrument_token = tick.get("instrument_token")
        resolved_instrument_ref = instrument_ref or (
            str(instrument_token)
            if isinstance(instrument_token, (str, int)) and not isinstance(instrument_token, bool)
            else None
        )
        return (
            raw,
            received_at.astimezone(UTC),
            "kite_decoded_tick_json@1",
            exchange_ts,
            None,
            resolved_instrument_ref,
        )

    def set_instrument_manifest(self, instrument_refs_by_token: dict[int, str]) -> str:
        """Pin the subscription inventory before any decoded tick is accepted."""
        with self._lock:
            if self._submitted or self._closed.is_set() or self._failed.is_set():
                raise CaptureFailure("Instrument manifest must be pinned before tick intake")
            return self.journal.set_instrument_manifest(instrument_refs_by_token)

    def submit_tick(
        self,
        tick: dict[str, Any],
        *,
        received_at: datetime,
        instrument_ref: str | None = None,
    ) -> bool:
        """Enqueue a decoded provider tick without serialization or disk I/O."""
        if self.journal.source != "kite_websocket":
            raise CaptureFailure("Decoded WebSocket ticks require a kite_websocket journal")
        if not isinstance(tick, dict):
            raise TypeError("Decoded provider tick must be a mapping")
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            raise ValueError("Receipt timestamp must be timezone-aware")
        if instrument_ref is not None and (not isinstance(instrument_ref, str) or not instrument_ref.strip()):
            raise ValueError("Canonical instrument reference must be a nonempty string")
        with self._lock:
            if not self._accepting or self._failed.is_set():
                if self._closing and not self._failed.is_set():
                    self._dropped_during_shutdown += 1
                    return False
                self._rejected += 1
                if not self._closed.is_set():
                    self._last_error = self._last_error or "INTAKE_NOT_ACCEPTING"
                    self._failed.set()
                return False
            try:
                self._queue.put_nowait((tick, received_at.astimezone(UTC), None, None, instrument_ref))
            except queue.Full:
                self._rejected += 1
                self._last_error = "CAPTURE_INTAKE_QUEUE_FULL"
                self._failed.set()
                self._accepting = False
                self._stop.set()
                return False
            self._submitted += 1
            return True

    def submit_observation(
        self,
        payload: bytes,
        *,
        payload_format: str,
        received_at: datetime,
        exchange_ts: datetime | None = None,
        instrument_ref: str | None = None,
    ) -> bool:
        """Enqueue an already encoded source observation without journal I/O.

        Payload bytes are retained unchanged. Segment writes and fsync remain
        owned by the background journal worker.
        """
        if not isinstance(payload, bytes) or not 0 < len(payload) <= 1_048_576:
            raise ValueError("Source observation must be 1 byte to 1 MiB")
        if not isinstance(payload_format, str) or not payload_format.strip():
            raise ValueError("Source observation payload format is required")
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            raise ValueError("Receipt timestamp must be timezone-aware")
        if exchange_ts is not None and (exchange_ts.tzinfo is None or exchange_ts.utcoffset() is None):
            raise ValueError("Exchange timestamp must be timezone-aware")
        if instrument_ref is not None and not isinstance(instrument_ref, str):
            raise ValueError("Instrument reference must be a string")
        with self._lock:
            if not self._accepting or self._failed.is_set():
                if self._closing and not self._failed.is_set():
                    self._dropped_during_shutdown += 1
                    return False
                self._rejected += 1
                if not self._closed.is_set():
                    self._last_error = self._last_error or "INTAKE_NOT_ACCEPTING"
                    self._failed.set()
                return False
            try:
                self._queue.put_nowait(
                    (
                        payload,
                        received_at.astimezone(UTC),
                        payload_format,
                        exchange_ts.astimezone(UTC) if exchange_ts is not None else None,
                        instrument_ref,
                    )
                )
            except queue.Full:
                self._rejected += 1
                self._last_error = "CAPTURE_INTAKE_QUEUE_FULL"
                self._failed.set()
                self._accepting = False
                self._stop.set()
                return False
            self._submitted += 1
            return True

    def mark_failed(self, reason: str) -> None:
        """Fail the session closed while allowing already accepted work to drain."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Capture failure reason is required")
        with self._lock:
            self._last_error = reason.strip()
            self._accepting = False
            self._failed.set()
            self._stop.set()

    @property
    def failed(self) -> bool:
        return self._failed.is_set()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    @property
    def submitted_count(self) -> int:
        with self._lock:
            return self._submitted

    @property
    def durable_count(self) -> int:
        with self._lock:
            return self._durable

    @property
    def rejected_count(self) -> int:
        with self._lock:
            return self._rejected

    @property
    def dropped_during_shutdown_count(self) -> int:
        with self._lock:
            return self._dropped_during_shutdown

    @property
    def pending_count(self) -> int:
        return self._queue.qsize()

    @property
    def last_error(self) -> str | None:
        with self._lock:
            return self._last_error

    def close(self, *, clean: bool) -> bool:
        """Drain queued observations and close the session within a fixed bound."""
        with self._lock:
            self._closing = True
            self._accepting = False
            self._session_clean = clean
            self._stop.set()
        self._thread.join(timeout=self._close_timeout_seconds)
        if self._thread.is_alive():
            with self._lock:
                self._last_error = "WORKER_SHUTDOWN_TIMEOUT"
            self._failed.set()
            return False
        return self._closed.is_set() and self._session_clean and not self.failed

    def _run(self) -> None:
        try:
            while not self._stop.is_set() or not self._queue.empty():
                try:
                    batch = [self._queue.get(timeout=0.1)]
                except queue.Empty:
                    continue
                while len(batch) < 256:
                    try:
                        batch.append(self._queue.get_nowait())
                    except queue.Empty:
                        break
                try:
                    encoded_batch = []
                    for observation, received_at, payload_format, exchange_ts, instrument_ref in batch:
                        try:
                            if payload_format is None:
                                if not isinstance(observation, dict):
                                    raise TypeError("Decoded tick mapping required")
                                encoded_batch.append(self._encode_tick(observation, received_at, instrument_ref))
                            else:
                                if not isinstance(observation, bytes):
                                    raise TypeError("Source observation bytes required")
                                encoded_batch.append(
                                    (
                                        observation,
                                        received_at,
                                        payload_format,
                                        exchange_ts,
                                        None,
                                        instrument_ref,
                                    )
                                )
                        except (TypeError, ValueError) as exc:
                            with self._lock:
                                self._rejected += 1
                                self._last_error = type(exc).__name__
                                self._accepting = False
                            self._failed.set()
                            self._stop.set()
                    if encoded_batch and not self._writer_failed.is_set():
                        self.journal.append_batch(tuple(encoded_batch))
                        with self._lock:
                            self._durable += len(encoded_batch)
                except Exception as exc:  # noqa: BLE001
                    with self._lock:
                        self._last_error = type(exc).__name__
                        self._accepting = False
                    self._failed.set()
                    self._writer_failed.set()
                    self._stop.set()
                finally:
                    for _ in batch:
                        self._queue.task_done()
            self.journal.close(
                clean=self._session_clean and not self._failed.is_set(),
                audit_job_id=self.audit_job_id,
            )
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self._last_error = type(exc).__name__
                self._accepting = False
            self._failed.set()
        finally:
            self._closed.set()


@dataclass(frozen=True)
class VerifiedSegment:
    path: Path
    sha256: str
    records: int
    raw_bytes: bytes | None = field(default=None, compare=False, repr=False)
    parsed_events: tuple[Any, ...] | None = field(default=None, compare=False, repr=False)


def verify_sealed_session(
    session_dir: Path,
    *,
    trusted_segment_receipt: Callable[[VerifiedSegment], bool] | None = None,
    acknowledgement_manifest_root: Path | None = None,
    include_parsed_events: bool = False,
    allow_failed_status: bool = False,
) -> tuple[VerifiedSegment, ...]:
    """Verify sealed source data; recovery mode widens only the final-status gate.

    The ingestion owner leaves allow_failed_status disabled. Recovery callers
    must still satisfy every segment, envelope, checksum, sequence and
    acknowledgement invariant before using the returned segment identities.
    """
    if session_dir.is_symlink() or any(
        (session_dir / name).is_symlink() for name in ("session_start.json", "session_final.json")
    ):
        raise CaptureFailure("Symlinked session metadata is not accepted")
    final = loads((session_dir / "session_final.json").read_bytes())
    start = loads((session_dir / "session_start.json").read_bytes())
    allowed_statuses = ("CLOSED", "INTERRUPTED", "FAILED") if allow_failed_status else ("CLOSED", "INTERRUPTED")
    if final.get("status") not in allowed_statuses or final.get("journal_version") != 1:
        raise CaptureFailure("Session status/version is not accepted for sealed verification")
    if final["capture_session_id"] != start["capture_session_id"]:
        raise CaptureFailure("Session identities disagree")
    if start.get("acknowledgement_version") not in (None, 1):
        raise CaptureFailure("Unsupported capture acknowledgement version")
    session_source = start.get("source", "kite_websocket")
    session_origin = start.get("origin_kind", "live_provider")
    manifest_hash = final.get("instrument_manifest_sha256")
    instrument_manifest: dict[str, str] | None = None
    manifest_path = session_dir / "instrument_manifest.json"
    if manifest_hash is None:
        if manifest_path.is_symlink() or manifest_path.exists():
            raise CaptureFailure("Unpinned instrument manifest is not accepted")
    else:
        if (
            not isinstance(manifest_hash, str)
            or _HEX64_RE.match(manifest_hash) is None
            or manifest_path.is_symlink()
            or not manifest_path.is_file()
        ):
            raise CaptureFailure("Instrument subscription manifest hash mismatch")
        manifest_bytes = manifest_path.read_bytes()
        if sha256_hex(manifest_bytes) != manifest_hash:
            raise CaptureFailure("Instrument subscription manifest hash mismatch")
        manifest_document = loads(manifest_bytes)
        if not isinstance(manifest_document, dict):
            raise CaptureFailure("Instrument subscription manifest document invalid")
        instruments = manifest_document.get("instruments")
        if (
            manifest_document.get("manifest_version") != 1
            or manifest_document.get("capture_session_id") != final["capture_session_id"]
            or not isinstance(instruments, dict)
            or not instruments
        ):
            raise CaptureFailure("Instrument subscription manifest identity invalid")
        instrument_manifest = {}
        for token_text, instrument_ref in instruments.items():
            if (
                not isinstance(token_text, str)
                or not token_text.isdigit()
                or int(token_text) <= 0
                or not isinstance(instrument_ref, str)
                or instrument_ref.split(":")[-1] != token_text
            ):
                raise CaptureFailure("Instrument subscription manifest mapping invalid")
            instrument_manifest[token_text] = instrument_ref
        if len(set(instrument_manifest.values())) != len(instrument_manifest):
            raise CaptureFailure("Instrument subscription manifest has duplicate canonical identities")
    if (
        session_source not in {"kite_websocket", "kite_rest_historical"}
        or session_origin not in {"live_provider", "historical_import"}
        or (session_source == "kite_websocket") != (session_origin == "live_provider")
        or (instrument_manifest is not None and session_source != "kite_websocket")
    ):
        raise CaptureFailure("Unsupported capture session source/origin")
    paths: list[VerifiedSegment] = []
    observed_payload_hashes: list[str | None] = []
    observed_record_segments: list[str] = []
    # A segment receipt can bypass repeated JSONL decoding only when the
    # acknowledgement bytes were preserved by an earlier verified attempt.
    acknowledgement_files = sorted(session_dir.glob("ack-*.json"))
    ack_bytes_cache: dict[Path, bytes] = {}
    if start.get("acknowledgement_version") == 1:
        acknowledgements_preserved = (
            acknowledgement_manifest_root is not None
            and not acknowledgement_manifest_root.is_symlink()
            and type(final.get("acknowledgement_count")) is int
            and len(acknowledgement_files) == final.get("acknowledgement_count")
        )
        if acknowledgements_preserved:
            for ack_path in acknowledgement_files:
                if ack_path.is_symlink():
                    acknowledgements_preserved = False
                    break
                ack_bytes = ack_path.read_bytes()
                ack_bytes_cache[ack_path] = ack_bytes
                ack_digest = sha256_hex(ack_bytes)
                if acknowledgement_manifest_root is None:
                    acknowledgements_preserved = False
                    break
                preserved_path = acknowledgement_manifest_root / f"{ack_digest}.json"
                if (
                    preserved_path.is_symlink()
                    or not preserved_path.is_file()
                    or preserved_path.read_bytes() != ack_bytes
                ):
                    acknowledgements_preserved = False
                    break
    else:
        acknowledgements_preserved = not acknowledgement_files
    total = 0
    expected = 1
    session_id = final["capture_session_id"]
    ack_v1 = start.get("acknowledgement_version") == 1
    for seal_name in final["seals"]:
        wanted = f"segment-{expected:06d}.jsonl.seal.json"
        if seal_name != wanted:
            raise CaptureFailure("Missing, repeated or reordered segment seal")
        seal_path = session_dir / seal_name
        if seal_path.is_symlink():
            raise CaptureFailure("Symlinked seal is not accepted")
        seal = loads(seal_path.read_bytes())
        if seal["capture_session_id"] != session_id:
            raise CaptureFailure("Seal belongs to another capture session")
        filename = seal["file"]
        if _SEGMENT_FILENAME_RE.match(filename) is None:
            raise CaptureFailure("Invalid segment path")
        if filename + ".seal.json" != seal_name:
            raise CaptureFailure("Segment name mismatch")
        path = session_dir / filename
        if path.is_symlink():
            raise CaptureFailure("Segment file/size mismatch")
        segment_size = path.stat().st_size
        if segment_size != seal["bytes"]:
            raise CaptureFailure("Segment file/size mismatch")
        if segment_size > 8_388_608:
            raise CaptureFailure("Segment capacity/checksum mismatch")
        # Single disk read (bounded to 8 MiB) covers both checksum and JSONL decoding.
        segment_bytes = path.read_bytes()
        if sha256_hex(segment_bytes) != seal["sha256"]:
            raise CaptureFailure("Segment capacity/checksum mismatch")
        records = seal["records"]
        if type(records) is not int or not 1 <= records <= 1000:
            raise CaptureFailure("Segment record count mismatch")
        verified_segment = VerifiedSegment(path, seal["sha256"], records)
        reuse_receipt = (
            acknowledgements_preserved
            and trusted_segment_receipt is not None
            and trusted_segment_receipt(verified_segment)
        )
        if reuse_receipt:
            # The exact sealed bytes have already passed full source-envelope,
            # payload and acknowledgement validation before their Bronze
            # receipt was committed. The current file hash and preserved
            # acknowledgement bytes were checked above; do not decode rows again.
            observed_payload_hashes.extend([None] * records)
            observed_record_segments.extend([filename] * records)
        else:
            from nse_quant.data_platform.bronze_import import build_bronze_event

            observed_records = 0
            segment_events: list[Any] | None = [] if include_parsed_events else None
            for line in segment_bytes.splitlines(keepends=True):
                envelope = loads(line)
                observed_records += 1
                wanted_record = f"frame-{total + observed_records:012d}"
                if (
                    envelope["source_record_id"] != wanted_record
                    or envelope["capture_session_id"] != session_id
                    or envelope["source"] != session_source
                    or envelope["origin_kind"] != session_origin
                ):
                    raise CaptureFailure("Envelope identity/order mismatch")
                payload = base64.b64decode(envelope["payload_base64"], validate=True)
                if instrument_manifest is not None and envelope.get("payload_format") == "kite_decoded_tick_json@1":
                    try:
                        decoded_tick = loads(payload)
                    except (TypeError, ValueError) as exc:
                        raise CaptureFailure("Manifest-bound decoded tick payload invalid") from exc
                    token = decoded_tick.get("instrument_token") if isinstance(decoded_tick, dict) else None
                    expected_ref = instrument_manifest.get(str(token)) if type(token) is int else None
                    if expected_ref is None or envelope.get("instrument_ref") != expected_ref:
                        raise CaptureFailure("Decoded tick does not match pinned instrument manifest")
                payload_hash = sha256_hex(payload)
                declared_payload_hash = envelope.get("payload_sha256")
                if ack_v1:
                    if declared_payload_hash != payload_hash:
                        raise CaptureFailure("Envelope payload checksum missing or mismatched")
                elif declared_payload_hash not in (None, payload_hash):
                    raise CaptureFailure("Envelope payload checksum mismatch")
                observed_payload_hashes.append(payload_hash)
                observed_record_segments.append(filename)
                if segment_events is not None:
                    segment_events.append(build_bronze_event(envelope, payload=payload))
            if observed_records != records:
                raise CaptureFailure("Segment record count mismatch")
            if segment_events is not None:
                verified_segment = VerifiedSegment(
                    path,
                    seal["sha256"],
                    records,
                    raw_bytes=segment_bytes,
                    parsed_events=tuple(segment_events),
                )
        total += records
        paths.append(verified_segment)
        expected += 1
    if total != final["records"]:
        raise CaptureFailure("Session record total mismatch")
    declared = {segment.path.name for segment in paths}
    actual = {path.name for path in session_dir.glob("segment-*.jsonl")}
    if actual != declared:
        raise CaptureFailure("Unsealed or unlisted segment remains")

    if ack_v1:
        ack_files = acknowledgement_files
        ack_count = final.get("acknowledgement_count")
        if type(ack_count) is not int or len(ack_files) != ack_count:
            raise CaptureFailure("Capture acknowledgement count mismatch")
        acknowledged_hashes: list[str] = []
        next_record = 1
        for sequence, ack_path in enumerate(ack_files, start=1):
            if ack_path.is_symlink() or ack_path.name != f"ack-{sequence:012d}.json":
                raise CaptureFailure("Missing, reordered or symlinked acknowledgement")
            cached_bytes = ack_bytes_cache.get(ack_path)
            ack = loads(cached_bytes if cached_bytes is not None else ack_path.read_bytes())
            record_count = ack.get("record_count")
            hashes = ack.get("payload_sha256")
            ack_segments = ack.get("segments")
            first_record = f"frame-{next_record:012d}"
            last_record = None
            if type(record_count) is int and record_count > 0:
                last_record = f"frame-{next_record + record_count - 1:012d}"
            durable_at = ack.get("data_durable_at")
            expected_segments = (
                list(dict.fromkeys(observed_record_segments[next_record - 1 : next_record - 1 + record_count]))
                if type(record_count) is int and 1 <= record_count <= 256
                else []
            )
            try:
                parsed_durable_at = datetime.fromisoformat(durable_at)
            except (TypeError, ValueError):
                raise CaptureFailure("Invalid acknowledgement durability clock") from None
            if (
                ack.get("journal_version") != 1
                or ack.get("acknowledgement_version") != 1
                or ack.get("capture_session_id") != session_id
                or ack.get("ack_sequence") != sequence
                or ack.get("first_record_id") != first_record
                or ack.get("last_record_id") != last_record
                or type(record_count) is not int
                or not 1 <= record_count <= 256
                or not isinstance(hashes, list)
                or len(hashes) != record_count
                or not isinstance(ack_segments, list)
                or not ack_segments
                or ack_segments != expected_segments
                or any(not isinstance(name, str) or name not in declared for name in ack_segments)
                or any(not isinstance(value, str) or _HEX64_RE.match(value) is None for value in hashes)
                or parsed_durable_at.tzinfo is None
                or parsed_durable_at.utcoffset() is None
            ):
                raise CaptureFailure("Capture acknowledgement contract mismatch")
            acknowledged_hashes.extend(hashes)
            next_record += record_count
        if (
            next_record - 1 != total
            or len(acknowledged_hashes) != len(observed_payload_hashes)
            or any(
                expected_hash is not None and expected_hash != actual_hash
                for expected_hash, actual_hash in zip(
                    observed_payload_hashes,
                    acknowledged_hashes,
                    strict=True,
                )
            )
        ):
            raise CaptureFailure("Capture acknowledgement does not cover durable observations")
        actual_ack_files = {path.name for path in session_dir.glob("ack-*.json")}
        declared_ack_files = {path.name for path in ack_files}
        if actual_ack_files != declared_ack_files:
            raise CaptureFailure("Unexpected acknowledgement file")

    return tuple(paths)

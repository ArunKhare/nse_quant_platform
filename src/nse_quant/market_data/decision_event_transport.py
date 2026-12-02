"""Bounded, fail-visible transport primitives for normalized market events.

This process-local queue is decision-runtime ingress, not a durable journal.
It must not replace native Kite capture.
"""
from __future__ import annotations

import json
import queue
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class MarketEventEnvelope:
    """Immutable normalized tick with session-scoped monotonic identity."""

    session_id: str
    sequence: int
    instrument_token: int
    received_at: datetime
    exchange_ts: datetime | None
    payload_json: str

    def __post_init__(self) -> None:
        if not self.session_id or self.session_id.strip() != self.session_id:
            raise ValueError("market_event_session_id_required")
        if self.sequence < 1 or self.instrument_token < 1:
            raise ValueError("market_event_identity_invalid")
        if self.received_at.tzinfo is None or self.received_at.utcoffset() is None:
            raise ValueError("market_event_received_at_must_be_aware")
        if self.exchange_ts is not None and (
            self.exchange_ts.tzinfo is None or self.exchange_ts.utcoffset() is None
        ):
            raise ValueError("market_event_exchange_ts_must_be_aware")
        if not isinstance(json.loads(self.payload_json), dict):
            raise ValueError("market_event_payload_must_be_object")

    @property
    def event_id(self) -> str:
        return f"{self.session_id}:{self.sequence}"

    def payload(self) -> dict[str, Any]:
        """Return a fresh decoded object; callers cannot mutate the envelope."""
        return json.loads(self.payload_json)

    @classmethod
    def build(
        cls,
        *,
        session_id: str,
        sequence: int,
        instrument_token: int,
        received_at: datetime,
        normalized_tick: dict[str, Any],
    ) -> MarketEventEnvelope:
        exchange_value = normalized_tick.get("exchange_ts") or normalized_tick.get("trade_ts")
        exchange_ts = exchange_value
        if isinstance(exchange_value, str):
            exchange_ts = datetime.fromisoformat(exchange_value)
        if exchange_ts is not None and not isinstance(exchange_ts, datetime):
            raise ValueError("market_event_exchange_ts_invalid")
        payload_json = json.dumps(
            normalized_tick,
            sort_keys=True,
            separators=(",", ":"),
            default=lambda value: value.isoformat() if isinstance(value, datetime) else str(value),
            allow_nan=False,
        )
        return cls(
            session_id=session_id,
            sequence=sequence,
            instrument_token=instrument_token,
            received_at=received_at.astimezone(UTC),
            exchange_ts=exchange_ts.astimezone(UTC) if exchange_ts is not None else None,
            payload_json=payload_json,
        )


class MarketEventQueue:
    """Non-blocking bounded queue with a latched overflow fault."""

    def __init__(self, *, session_id: str, maxsize: int = 8192) -> None:
        if not session_id or session_id.strip() != session_id:
            raise ValueError("market_event_session_id_required")
        if maxsize < 1:
            raise ValueError("market_event_queue_capacity_must_be_positive")
        self.session_id = session_id
        self._queue: queue.Queue[MarketEventEnvelope] = queue.Queue(maxsize=maxsize)
        self._lock = threading.Lock()
        self._sequence = 0
        self._dropped = 0
        self._fault: str | None = None

    def publish(
        self,
        instrument_token: int,
        normalized_tick: dict[str, Any],
        *,
        received_at: datetime,
    ) -> MarketEventEnvelope | None:
        """Assign sequence and enqueue without blocking the provider callback."""
        with self._lock:
            if self._fault is not None:
                self._dropped += 1
                return None
            next_sequence = self._sequence + 1
            event = MarketEventEnvelope.build(
                session_id=self.session_id,
                sequence=next_sequence,
                instrument_token=instrument_token,
                received_at=received_at,
                normalized_tick=normalized_tick,
            )
            try:
                self._queue.put_nowait(event)
            except queue.Full:
                self._dropped += 1
                self._fault = "DECISION_EVENT_QUEUE_OVERFLOW"
                return None
            self._sequence = next_sequence
            return event

    def get_nowait(self) -> MarketEventEnvelope | None:
        try:
            return self._queue.get_nowait()
        except queue.Empty:
            return None

    def task_done(self) -> None:
        self._queue.task_done()

    @property
    def queue_depth(self) -> int:
        return self._queue.qsize()

    @property
    def last_sequence(self) -> int:
        with self._lock:
            return self._sequence

    @property
    def dropped_count(self) -> int:
        with self._lock:
            return self._dropped

    @property
    def fault(self) -> str | None:
        with self._lock:
            return self._fault


class MarketEventContinuity:
    """Reject duplicate, out-of-order and gapped events until resynchronized."""

    def __init__(self, *, session_id: str) -> None:
        if not session_id or session_id.strip() != session_id:
            raise ValueError("market_event_session_id_required")
        self.session_id = session_id
        self._last_sequence = 0
        self._fault: str | None = None

    def accept(self, event: MarketEventEnvelope) -> bool:
        if event.session_id != self.session_id:
            self._fault = "DECISION_EVENT_SESSION_MISMATCH"
            return False
        if self._fault is not None:
            return False
        if event.sequence <= self._last_sequence:
            self._fault = "DECISION_EVENT_DUPLICATE_OR_OUT_OF_ORDER"
            return False
        if event.sequence != self._last_sequence + 1:
            self._fault = "DECISION_EVENT_SEQUENCE_GAP"
            return False
        self._last_sequence = event.sequence
        return True

    def resynchronize(self, *, session_id: str, snapshot_sequence: int) -> None:
        if session_id != self.session_id or snapshot_sequence < 0:
            raise ValueError("market_event_resynchronization_identity_invalid")
        self._last_sequence = snapshot_sequence
        self._fault = None

    @property
    def last_sequence(self) -> int:
        return self._last_sequence

    @property
    def fault(self) -> str | None:
        return self._fault

"""Bounded, fail-visible transport primitives for normalized market events.

This process-local queue is decision-runtime ingress, not a durable journal.
It must not replace native Kite capture.
"""

from __future__ import annotations

import queue
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import structlog

from nse_quant.data_platform.json_codec import JSONDecodeError, dumps_bytes, dumps_str, loads

logger = structlog.get_logger(__name__)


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
        if self.exchange_ts is not None and (self.exchange_ts.tzinfo is None or self.exchange_ts.utcoffset() is None):
            raise ValueError("market_event_exchange_ts_must_be_aware")
        if not isinstance(loads(self.payload_json), dict):
            raise ValueError("market_event_payload_must_be_object")

    @property
    def event_id(self) -> str:
        return f"{self.session_id}:{self.sequence}"

    def payload(self) -> dict[str, Any]:
        """Return a fresh decoded object; callers cannot mutate the envelope."""
        return loads(self.payload_json)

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
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            raise ValueError("market_event_received_at_must_be_aware")
        exchange_value = normalized_tick.get("exchange_ts") or normalized_tick.get("trade_ts")
        exchange_ts = exchange_value
        if isinstance(exchange_value, str):
            exchange_ts = datetime.fromisoformat(exchange_value)
        if exchange_ts is not None and not isinstance(exchange_ts, datetime):
            raise ValueError("market_event_exchange_ts_invalid")
        if exchange_ts is not None and (exchange_ts.tzinfo is None or exchange_ts.utcoffset() is None):
            raise ValueError("market_event_exchange_ts_must_be_aware")
        payload_json = dumps_str(
            normalized_tick,
            sort_keys=True,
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
                logger.error(
                    "decision_event_queue_overflow",
                    session_id=self.session_id,
                    sequence=next_sequence,
                    dropped=self._dropped,
                )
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
            logger.error(
                "decision_event_session_mismatch",
                expected_session=self.session_id,
                actual_session=event.session_id,
            )
            return False
        if self._fault is not None:
            return False
        if event.sequence <= self._last_sequence:
            self._fault = "DECISION_EVENT_DUPLICATE_OR_OUT_OF_ORDER"
            logger.error(
                "decision_event_out_of_order",
                session_id=self.session_id,
                sequence=event.sequence,
                last_sequence=self._last_sequence,
            )
            return False
        if event.sequence != self._last_sequence + 1:
            self._fault = "DECISION_EVENT_SEQUENCE_GAP"
            logger.error(
                "decision_event_sequence_gap",
                session_id=self.session_id,
                sequence=event.sequence,
                expected_sequence=self._last_sequence + 1,
            )
            return False
        self._last_sequence = event.sequence
        return True

    def resynchronize(self, *, session_id: str, snapshot_sequence: int) -> None:
        if session_id != self.session_id or snapshot_sequence < 0:
            raise ValueError("market_event_resynchronization_identity_invalid")
        self._last_sequence = snapshot_sequence
        self._fault = None
        logger.info(
            "decision_event_continuity_resynchronized",
            session_id=self.session_id,
            snapshot_sequence=snapshot_sequence,
        )

    @property
    def last_sequence(self) -> int:
        return self._last_sequence

    @property
    def fault(self) -> str | None:
        return self._fault


class DecisionEventTransportError(RuntimeError):
    """Authenticated event-channel continuity failure."""


class DecisionEventInbox:
    """Bounded paper-runtime inbox with incremental per-instrument hot state.

    The socket handler only enqueues immutable events. The paper-loop thread
    drains batches and applies them to hot state before invoking DecisionLoop.
    Queue overflow or a transport fault is terminal for this runtime session.
    """

    def __init__(self, *, maxsize: int = 8192, max_instruments: int = 10_000) -> None:
        if maxsize < 1 or max_instruments < 1:
            raise ValueError("decision_event_inbox_bounds_must_be_positive")
        self._queue: queue.Queue[MarketEventEnvelope] = queue.Queue(maxsize=maxsize)
        self._max_instruments = max_instruments
        self._lock = threading.RLock()
        self._latest_by_token: dict[int, MarketEventEnvelope] = {}
        self._fault: str | None = None
        self._received = 0
        self._applied = 0
        self._session_id: str | None = None
        self._last_enqueued_sequence = 0
        self._last_sequence = 0

    def enqueue(self, event: MarketEventEnvelope) -> None:
        """Non-blocking socket callback; enforce session continuity before enqueue."""
        with self._lock:
            if self._fault is not None:
                raise DecisionEventTransportError(self._fault)
            if self._session_id is None:
                if event.sequence != 1:
                    self._fault = "DECISION_EVENT_INITIAL_SEQUENCE_INVALID"
                    logger.error(
                        "decision_event_inbox_fault",
                        fault=self._fault,
                        session_id=event.session_id,
                        sequence=event.sequence,
                    )
                    raise DecisionEventTransportError(self._fault)
                self._session_id = event.session_id
            elif event.session_id != self._session_id:
                self._fault = "DECISION_EVENT_SESSION_MISMATCH"
                logger.error(
                    "decision_event_inbox_fault",
                    fault=self._fault,
                    expected_session=self._session_id,
                    actual_session=event.session_id,
                )
                raise DecisionEventTransportError(self._fault)
            elif event.sequence <= self._last_enqueued_sequence:
                self._fault = "DECISION_EVENT_DUPLICATE_OR_OUT_OF_ORDER"
                logger.error(
                    "decision_event_inbox_fault",
                    fault=self._fault,
                    session_id=self._session_id,
                    sequence=event.sequence,
                    last_enqueued_sequence=self._last_enqueued_sequence,
                )
                raise DecisionEventTransportError(self._fault)
            elif event.sequence != self._last_enqueued_sequence + 1:
                self._fault = "DECISION_EVENT_SEQUENCE_GAP"
                logger.error(
                    "decision_event_inbox_fault",
                    fault=self._fault,
                    session_id=self._session_id,
                    sequence=event.sequence,
                    expected_sequence=self._last_enqueued_sequence + 1,
                )
                raise DecisionEventTransportError(self._fault)
            try:
                self._queue.put_nowait(event)
            except queue.Full as exc:
                self._fault = "DECISION_EVENT_INBOX_OVERFLOW"
                logger.error(
                    "decision_event_inbox_fault",
                    fault=self._fault,
                    session_id=self._session_id,
                    sequence=event.sequence,
                )
                raise DecisionEventTransportError(self._fault) from exc
            self._last_enqueued_sequence = event.sequence
            self._received += 1

    def latch_fault(self, reason: str) -> None:
        with self._lock:
            if self._fault is None:
                self._fault = reason
                logger.error("decision_event_inbox_fault_latched", fault=reason, session_id=self._session_id)

    def wait_and_drain(
        self,
        *,
        max_events: int = 256,
        timeout_seconds: float = 1.0,
    ) -> list[MarketEventEnvelope]:
        """Wait for one event, then drain a bounded ordered batch."""
        if max_events < 1 or timeout_seconds < 0:
            raise ValueError("decision_event_drain_bounds_invalid")
        with self._lock:
            if self._fault is not None:
                raise DecisionEventTransportError(self._fault)
        try:
            first = self._queue.get(timeout=timeout_seconds)
        except queue.Empty:
            return []
        batch = [first]
        while len(batch) < max_events:
            try:
                batch.append(self._queue.get_nowait())
            except queue.Empty:
                break
        try:
            with self._lock:
                for event in batch:
                    self._latest_by_token[event.instrument_token] = event
                    if len(self._latest_by_token) > self._max_instruments:
                        self._fault = "DECISION_EVENT_HOT_STATE_CAPACITY_EXCEEDED"
                        logger.error(
                            "decision_event_inbox_fault",
                            fault=self._fault,
                            max_instruments=self._max_instruments,
                        )
                        raise DecisionEventTransportError(self._fault)
                    self._last_sequence = event.sequence
                    self._applied += 1
        finally:
            for _event in batch:
                self._queue.task_done()
        return batch

    def latest_state(self) -> dict[int, MarketEventEnvelope]:
        """Return an immutable-envelope snapshot of the bounded hot state."""
        with self._lock:
            return dict(self._latest_by_token)

    def diagnostics(self) -> dict[str, int | str | None]:
        with self._lock:
            return {
                "received_events": self._received,
                "applied_events": self._applied,
                "queue_depth": self._queue.qsize(),
                "instrument_count": len(self._latest_by_token),
                "session_id": self._session_id,
                "last_enqueued_sequence": self._last_enqueued_sequence,
                "last_sequence": self._last_sequence,
                "fault": self._fault,
            }

    @property
    def fault(self) -> str | None:
        with self._lock:
            return self._fault


def _event_to_wire(event: MarketEventEnvelope) -> bytes:
    value = {
        "session_id": event.session_id,
        "sequence": event.sequence,
        "instrument_token": event.instrument_token,
        "received_at": event.received_at.isoformat(),
        "exchange_ts": event.exchange_ts.isoformat() if event.exchange_ts else None,
        "payload_json": event.payload_json,
    }
    return dumps_bytes(value) + b"\n"


def _socket_readline(sock: Any, *, limit: int) -> bytes:
    """Read one bounded newline-terminated control frame from a TCP socket."""
    frame = bytearray()
    while len(frame) <= limit:
        chunk = sock.recv(1)
        if not chunk:
            raise OSError("decision_event_socket_closed_during_handshake")
        frame.extend(chunk)
        if chunk == b"\n":
            return bytes(frame)
    raise OSError("decision_event_handshake_frame_too_large")


def _event_from_wire(raw: bytes) -> MarketEventEnvelope:
    value = loads(raw)
    received_at = datetime.fromisoformat(str(value["received_at"]))
    exchange_value = value.get("exchange_ts")
    exchange_ts = datetime.fromisoformat(str(exchange_value)) if exchange_value else None
    return MarketEventEnvelope(
        session_id=str(value["session_id"]),
        sequence=int(value["sequence"]),
        instrument_token=int(value["instrument_token"]),
        received_at=received_at,
        exchange_ts=exchange_ts,
        payload_json=str(value["payload_json"]),
    )


class DecisionEventPublisher:
    """Background TCP publisher; provider callbacks only enqueue bounded events."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        token: str,
        session_id: str,
        maxsize: int = 8192,
        connect_retry_seconds: float = 0.5,
    ) -> None:
        import socket

        if host != "127.0.0.1":
            raise ValueError("decision_event_transport_must_bind_to_loopback")
        if not token or len(token) < 32 or not 1 <= port <= 65535:
            raise ValueError("decision_event_transport_configuration_invalid")
        if connect_retry_seconds <= 0:
            raise ValueError("decision_event_connect_retry_must_be_positive")
        self.host = host
        self.port = port
        self.token = token
        self._socket = socket
        self._retry = connect_retry_seconds
        self.events = MarketEventQueue(session_id=session_id, maxsize=maxsize)
        self._stop = threading.Event()
        self._connected = threading.Event()
        self._fault_lock = threading.Lock()
        self._fault: str | None = None
        self._thread = threading.Thread(target=self._run, name="decision-event-publisher", daemon=True)
        self._thread.start()

    def publish(
        self,
        instrument_token: int,
        normalized_tick: dict[str, Any],
        *,
        received_at: datetime,
    ) -> MarketEventEnvelope | None:
        if self.fault is not None:
            return None
        try:
            event = self.events.publish(instrument_token, normalized_tick, received_at=received_at)
        except Exception as exc:  # noqa: BLE001
            self.latch_fault(f"DECISION_EVENT_ENCODE_FAILED:{type(exc).__name__}")
            return None
        if event is None and self.events.fault is not None:
            self.latch_fault(self.events.fault)
        return event

    def latch_fault(self, reason: str) -> None:
        with self._fault_lock:
            if self._fault is None:
                self._fault = reason
                logger.error(
                    "decision_event_publisher_fault",
                    fault=reason,
                    session_id=self.events.session_id,
                    port=self.port,
                )
        self._stop.set()

    def _run(self) -> None:
        sock: Any | None = None
        try:
            while not self._stop.is_set():
                if sock is None:
                    try:
                        sock = self._socket.create_connection((self.host, self.port), timeout=1.0)
                        sock.settimeout(2.0)
                        sock.sendall(dumps_bytes({"token": self.token}) + b"\n")
                        if _socket_readline(sock, limit=128) != b'{"status":"ok"}\n':
                            raise OSError("decision_event_authentication_rejected")
                        self._connected.set()
                        logger.info(
                            "decision_event_publisher_connected",
                            session_id=self.events.session_id,
                            port=self.port,
                        )
                    except OSError as exc:
                        logger.debug(
                            "decision_event_publisher_connect_retry",
                            session_id=self.events.session_id,
                            port=self.port,
                            error=str(exc)[:160],
                        )
                        if sock is not None:
                            sock.close()
                        sock = None
                        self._stop.wait(self._retry)
                        continue
                if self.events.fault is not None:
                    self.latch_fault(self.events.fault)
                    break
                event = self.events.get_nowait()
                if event is None:
                    self._stop.wait(0.01)
                    continue
                try:
                    sock.sendall(_event_to_wire(event))
                    self.events.task_done()
                except OSError:
                    self.events.task_done()
                    self.latch_fault("DECISION_EVENT_SOCKET_SEND_FAILED")
                    break
        except Exception as exc:  # noqa: BLE001
            self.latch_fault(f"DECISION_EVENT_PUBLISHER_FAILED:{type(exc).__name__}")
        finally:
            self._connected.clear()
            if sock is not None:
                sock.close()

    def close(self, *, timeout: float = 2.0) -> None:
        self._stop.set()
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            self.latch_fault("DECISION_EVENT_PUBLISHER_SHUTDOWN_TIMEOUT")

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    @property
    def fault(self) -> str | None:
        with self._fault_lock:
            return self._fault


class DecisionEventServer:
    """Authenticated loopback receiver with session sequence continuity checks."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        token: str,
        on_event: Any,
        on_fault: Any | None = None,
    ) -> None:
        import hmac
        import socketserver

        if host != "127.0.0.1":
            raise ValueError("decision_event_transport_must_bind_to_loopback")
        if not token or len(token) < 32 or not 0 <= port <= 65535:
            raise ValueError("decision_event_transport_configuration_invalid")
        self.token = token
        self.on_event = on_event
        self.on_fault = on_fault
        self._hmac = hmac
        self._lock = threading.Lock()
        self._fault: str | None = None
        self._connected = threading.Event()
        self._continuity: MarketEventContinuity | None = None
        self._last_event: MarketEventEnvelope | None = None
        self._stopping = False
        owner = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                auth_line = self.rfile.readline(4097)
                if len(auth_line) > 4096 or not auth_line.endswith(b"\n"):
                    owner._set_fault("DECISION_EVENT_AUTH_FRAME_INVALID")
                    return
                try:
                    auth = loads(auth_line)
                except (JSONDecodeError, UnicodeDecodeError):
                    owner._set_fault("DECISION_EVENT_AUTH_FRAME_INVALID")
                    return
                supplied = auth.get("token") if isinstance(auth, dict) else None
                if not isinstance(supplied, str) or not owner._hmac.compare_digest(supplied, owner.token):
                    owner._set_fault("DECISION_EVENT_AUTH_REJECTED")
                    return
                owner._connected.set()
                logger.info("decision_event_server_client_authenticated", port=owner.port)
                self.wfile.write(b'{"status":"ok"}\n')
                self.wfile.flush()
                while True:
                    raw = self.rfile.readline(1_048_577)
                    if not raw:
                        if not owner._stopping:
                            owner._set_fault("DECISION_EVENT_CLIENT_DISCONNECTED")
                        return
                    if len(raw) > 1_048_576 or not raw.endswith(b"\n"):
                        owner._set_fault("DECISION_EVENT_FRAME_INVALID")
                        return
                    try:
                        owner._accept(_event_from_wire(raw))
                    except Exception as exc:  # noqa: BLE001
                        reason = str(exc) if isinstance(exc, DecisionEventTransportError) else type(exc).__name__
                        owner._set_fault(reason)
                        return

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True
            request_queue_size = 1

        self._server = Server((host, port), Handler)
        self.port = int(self._server.server_address[1])
        self._thread: threading.Thread | None = None

    def _set_fault(self, reason: str) -> None:
        notify = False
        with self._lock:
            self._connected.clear()
            if self._fault is None and not self._stopping:
                self._fault = reason
                notify = True
        if notify:
            logger.error("decision_event_server_fault", fault=reason, port=self.port)
            if self.on_fault is not None:
                self.on_fault(reason)

    def _accept(self, event: MarketEventEnvelope) -> None:
        with self._lock:
            if self._fault is not None:
                raise DecisionEventTransportError(self._fault)
            if self._continuity is None:
                if event.sequence != 1:
                    raise DecisionEventTransportError("DECISION_EVENT_INITIAL_SEQUENCE_INVALID")
                self._continuity = MarketEventContinuity(session_id=event.session_id)
            if not self._continuity.accept(event):
                raise DecisionEventTransportError(self._continuity.fault or "DECISION_EVENT_CONTINUITY_REJECTED")
            self._last_event = event
        self.on_event(event)

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("decision_event_server_already_started")
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.1},
            name="decision-event-server",
            daemon=True,
        )
        self._thread.start()
        logger.info("decision_event_server_started", port=self.port)

    def close(self) -> None:
        self._stopping = True
        self._connected.clear()
        if self._thread is not None:
            self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        logger.info("decision_event_server_stopped", port=self.port)

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    @property
    def fault(self) -> str | None:
        with self._lock:
            return self._fault

    @property
    def last_event(self) -> MarketEventEnvelope | None:
        with self._lock:
            return self._last_event

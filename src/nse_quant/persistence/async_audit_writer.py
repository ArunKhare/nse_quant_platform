"""Non-blocking background writer for operational decisions, fills, and MTM marks.

The hot decision path enqueues immutable write commands into a bounded queue.
A single dedicated worker thread owns all DuckDB writes to `decisions` and
`paper_orders`, batching commits to avoid per-tick fsync stalls.
"""

from __future__ import annotations

import logging
import queue
from collections.abc import Callable
from dataclasses import dataclass
from threading import Event, Lock, Thread
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _WriteOp:
    kind: str  # "decision" | "system_event" | "fill" | "mtm_mark" | "close"
    critical: bool
    handler: Callable[[], None]


class AsyncOperationalWriter:
    """Bounded single-thread background writer for operational DuckDB stores."""

    def __init__(
        self,
        *,
        queue_capacity: int = 4096,
        max_batch_size: int = 128,
        poll_timeout_seconds: float = 0.1,
        close_timeout_seconds: float = 10.0,
    ) -> None:
        if queue_capacity < 1 or max_batch_size < 1:
            raise ValueError("queue_capacity and max_batch_size must be positive")
        self._queue: queue.Queue[_WriteOp] = queue.Queue(maxsize=queue_capacity)
        self._max_batch_size = max_batch_size
        self._poll_timeout = poll_timeout_seconds
        self._close_timeout = close_timeout_seconds

        self._stop = Event()
        self._failed = Event()
        self._closed = Event()
        self._lock = Lock()

        self._submitted = 0
        self._persisted = 0
        self._dropped = 0
        self._errors = 0
        self._last_error: str | None = None

        self._thread = Thread(
            target=self._run,
            name="nse-quant-async-audit-writer",
            daemon=True,
        )
        self._thread.start()

    def enqueue(
        self,
        *,
        kind: str,
        handler: Callable[[], None],
        critical: bool = False,
        critical_timeout_seconds: float = 0.5,
    ) -> bool:
        """Enqueue a persistence callback off the hot path.

        - Non-critical items (HOLD decisions, MTM marks): dropped immediately if
          the queue is full so the hot path never stalls.
        - Critical items (fills, position opens/closes): wait briefly for space;
          if still full, mark writer failed so the loop can fail closed.
        """
        if self._stop.is_set() or self._closed.is_set():
            return False

        op = _WriteOp(kind=kind, critical=critical, handler=handler)
        try:
            if critical:
                self._queue.put(op, timeout=critical_timeout_seconds)
            else:
                self._queue.put_nowait(op)
        except queue.Full:
            with self._lock:
                self._dropped += 1
                if critical:
                    self._last_error = f"CRITICAL_WRITE_QUEUE_FULL:{kind}"
                    self._failed.set()
            if critical:
                logger.error("AsyncOperationalWriter queue full for critical op=%s", kind)
            return False

        with self._lock:
            self._submitted += 1
        return True

    def enqueue_decision(self, decisions_repo: Any, run_id: str, decision: Any) -> bool:
        """Non-blocking persistence of a FastDecision payload."""
        is_critical = decision.action in {"ENTER", "EXIT"}
        return self.enqueue(
            kind=f"decision:{decision.action}",
            critical=is_critical,
            handler=lambda: decisions_repo.save_system_event(
                run_id=run_id,
                event_type=f"fast_decision_{decision.action.lower()}",
                payload={
                    "action": decision.action,
                    "reason": decision.reason,
                    "symbol": decision.symbol,
                    "ts": decision.ts.isoformat(),
                    "position_id": decision.position_id,
                    "net_credit": decision.net_credit,
                    "unrealized_pnl": decision.unrealized_pnl,
                    "legs": list(decision.legs),
                    "details": decision.details,
                },
            ),
        )

    def enqueue_mtm_mark(self, handler: Callable[[], None]) -> bool:
        """Non-blocking persistence of periodic MTM leg/position marks."""
        return self.enqueue(kind="mtm_mark", handler=handler, critical=False)

    def enqueue_fill(self, handler: Callable[[], None]) -> bool:
        """Critical persistence of paper/live fills and position state changes."""
        return self.enqueue(kind="fill", handler=handler, critical=True)

    @property
    def failed(self) -> bool:
        return self._failed.is_set()

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "submitted": self._submitted,
                "persisted": self._persisted,
                "dropped": self._dropped,
                "errors": self._errors,
                "pending": self._queue.qsize(),
                "failed": self._failed.is_set(),
                "last_error": self._last_error,
            }

    def close(self) -> bool:
        """Drain all queued writes and stop the background thread cleanly."""
        self._stop.set()
        self._thread.join(timeout=self._close_timeout)
        if self._thread.is_alive():
            with self._lock:
                self._last_error = "WRITER_SHUTDOWN_TIMEOUT"
                self._failed.set()
            return False
        return self._closed.is_set() and not self._failed.is_set()

    def _run(self) -> None:
        try:
            while not self._stop.is_set() or not self._queue.empty():
                try:
                    batch = [self._queue.get(timeout=self._poll_timeout)]
                except queue.Empty:
                    continue

                while len(batch) < self._max_batch_size:
                    try:
                        batch.append(self._queue.get_nowait())
                    except queue.Empty:
                        break

                for op in batch:
                    try:
                        op.handler()
                        with self._lock:
                            self._persisted += 1
                    except Exception as exc:  # noqa: BLE001
                        with self._lock:
                            self._errors += 1
                            self._last_error = f"{op.kind}:{type(exc).__name__}:{str(exc)[:200]}"
                            if op.critical:
                                self._failed.set()
                        logger.error(
                            "AsyncOperationalWriter failed op=%s critical=%s error=%s: %s",
                            op.kind,
                            op.critical,
                            type(exc).__name__,
                            str(exc)[:240],
                        )
                    finally:
                        self._queue.task_done()
        finally:
            self._closed.set()

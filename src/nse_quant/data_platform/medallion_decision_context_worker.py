"""Background receipt consumer for the paper-loop decision-context cache."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import structlog

from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.data_platform.medallion_decision_context_cache import MedallionDecisionContextCache

logger = structlog.get_logger(__name__)


class MedallionDecisionContextRelayWorker:
    """Own relay I/O and inbox receipts outside the decision-critical thread.

    Filesystem notifications reduce delivery latency across processes. The
    bounded poll remains mandatory: it recovers missed notifications, watcher
    startup failures, and events created while the receiver was unavailable.
    """

    def __init__(
        self,
        *,
        decisions_db_path: Path,
        relay_root: Path,
        cache: MedallionDecisionContextCache,
        poll_seconds: float = 0.25,
        batch_limit: int = 100,
        event_wakeup_enabled: bool = False,
    ) -> None:
        if poll_seconds <= 0 or not 1 <= batch_limit <= 1000 or type(event_wakeup_enabled) is not bool:
            raise ValueError("DECISION_CONTEXT_RELAY_WORKER_BOUNDS_INVALID")
        database_path = decisions_db_path.expanduser()
        relay_path = relay_root.expanduser()
        if database_path.is_symlink() or relay_path.is_symlink():
            raise ValueError("DECISION_CONTEXT_RELAY_WORKER_PATH_MUST_NOT_BE_SYMLINK")
        self.decisions_db_path = database_path
        self.relay_root = relay_path
        self.cache = cache
        self.poll_seconds = poll_seconds
        self.batch_limit = batch_limit
        self.event_wakeup_enabled = event_wakeup_enabled
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._observer: Any | None = None
        self._last_outcome_count = 0
        self._last_wakeup_source = "startup"
        self._event_watcher_active = False
        self._fallback_poll_count = 0
        self._watcher_error: str | None = None

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("DECISION_CONTEXT_RELAY_WORKER_ALREADY_STARTED")
        self._thread = threading.Thread(
            target=self._run,
            name="medallion-decision-context-relay",
            daemon=False,
        )
        self._thread.start()
        logger.info(
            "decision_context_relay_worker_started",
            relay_root=str(self.relay_root),
            poll_seconds=self.poll_seconds,
            event_wakeup_enabled=self.event_wakeup_enabled,
        )

    def wake(self) -> None:
        """Request an immediate bounded receive pass from an in-process publisher."""
        self._last_wakeup_source = "explicit"
        self._wake.set()

    def _record_wakeup(self, source: str) -> None:
        self._last_wakeup_source = source

    def _start_event_watcher(self) -> None:
        self.relay_root.mkdir(parents=True, exist_ok=True)
        if self.relay_root.is_symlink():
            raise RuntimeError("DECISION_CONTEXT_RELAY_ROOT_MUST_NOT_BE_SYMLINK")
        events_dir = self.relay_root / "events"
        events_dir.mkdir(parents=True, exist_ok=True)
        if events_dir.is_symlink():
            raise RuntimeError("DECISION_CONTEXT_RELAY_EVENTS_MUST_NOT_BE_SYMLINK")
        from watchdog.events import FileSystemEventHandler
        from watchdog.observers import Observer

        wake = self._wake
        record_wakeup = self._record_wakeup

        class RelayEventHandler(FileSystemEventHandler):
            """Wake the receiver when an immutable event file is atomically published."""

            def on_created(self, event: Any) -> None:
                self._handle(event)

            def on_moved(self, event: Any) -> None:
                self._handle(event)

            def _handle(self, event: Any) -> None:
                if event.is_directory:
                    return
                destination = getattr(event, "dest_path", None)
                path = destination or event.src_path
                if str(path).lower().endswith(".json"):
                    record_wakeup("filesystem_event")
                    wake.set()

        observer = Observer()
        observer.schedule(RelayEventHandler(), str(events_dir), recursive=False)
        observer.start()
        self._observer = observer
        self._event_watcher_active = True

    def _run(self) -> None:
        conn: duckdb.DuckDBPyConnection | None = None
        try:
            conn = duckdb.connect(str(self.decisions_db_path))
            if self.event_wakeup_enabled:
                try:
                    self._start_event_watcher()
                except Exception as exc:  # noqa: BLE001
                    self._watcher_error = f"{type(exc).__name__}: {str(exc)[:256]}"
                    self.cache.note_refresh_error(exc)
                    logger.warning(
                        "decision_context_relay_watcher_failed",
                        error_type=type(exc).__name__,
                        error=str(exc)[:256],
                    )
            try:
                self.cache.refresh(as_of=datetime.now(UTC))
            except Exception as exc:  # noqa: BLE001
                self.cache.note_refresh_error(exc)
                logger.warning(
                    "decision_context_cache_initial_refresh_failed",
                    error_type=type(exc).__name__,
                    error=str(exc)[:256],
                )
            while not self._stop.is_set():
                self._wake.clear()
                try:
                    outcomes = medallion_decision_context_relay.consume_pending(
                        conn,
                        relay_root=self.relay_root,
                        limit=self.batch_limit,
                    )
                    self._last_outcome_count = len(outcomes)
                    written = sum(1 for item in outcomes if item.get("receipt_status") == "WRITTEN")
                    if written > 0 or self.cache.has_refresh_error:
                        refreshed = self.cache.refresh(as_of=datetime.now(UTC))
                        logger.info(
                            "decision_context_relay_batch_processed",
                            outcomes=len(outcomes),
                            written_receipts=written,
                            cached_symbols=refreshed,
                            wakeup_source=self._last_wakeup_source,
                        )
                except Exception as exc:  # noqa: BLE001
                    self.cache.note_refresh_error(exc)
                    logger.error(
                        "decision_context_relay_cycle_failed",
                        error_type=type(exc).__name__,
                        error=str(exc)[:256],
                    )
                if not self._wake.wait(self.poll_seconds):
                    self._fallback_poll_count += 1
                    self._last_wakeup_source = "poll_fallback"
        except Exception as exc:  # noqa: BLE001
            self.cache.note_refresh_error(exc)
            logger.exception(
                "decision_context_relay_worker_fatal",
                error_type=type(exc).__name__,
                error=str(exc)[:256],
            )
        finally:
            observer = self._observer
            if observer is not None:
                observer.stop()
                observer.join()
                self._observer = None
                self._event_watcher_active = False
            if conn is not None:
                conn.close()
            logger.info("decision_context_relay_worker_stopped")

    def stop(self) -> None:
        """Stop and join after the current bounded relay batch completes."""
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join()

    @property
    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def diagnostics(self) -> dict[str, Any]:
        return {
            "worker_alive": self.is_alive,
            "last_outcome_count": self._last_outcome_count,
            "event_wakeup_enabled": self.event_wakeup_enabled,
            "event_watcher_active": self._event_watcher_active,
            "last_wakeup_source": self._last_wakeup_source,
            "fallback_poll_count": self._fallback_poll_count,
            "watcher_error": self._watcher_error,
            "decision_eligibility_granted": False,
        }

"""Background receipt consumer for the paper-loop decision-context cache."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.data_platform.medallion_decision_context_cache import MedallionDecisionContextCache


class MedallionDecisionContextRelayWorker:
    """Own relay I/O and inbox receipts outside the decision-critical thread."""

    def __init__(
        self,
        *,
        decisions_db_path: Path,
        relay_root: Path,
        cache: MedallionDecisionContextCache,
        poll_seconds: float = 0.25,
        batch_limit: int = 100,
    ) -> None:
        if poll_seconds <= 0 or not 1 <= batch_limit <= 1000:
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
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_outcome_count = 0

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("DECISION_CONTEXT_RELAY_WORKER_ALREADY_STARTED")
        self._thread = threading.Thread(
            target=self._run,
            name="medallion-decision-context-relay",
            daemon=False,
        )
        self._thread.start()

    def _run(self) -> None:
        conn: duckdb.DuckDBPyConnection | None = None
        try:
            conn = duckdb.connect(str(self.decisions_db_path))
            try:
                self.cache.refresh(as_of=datetime.now(UTC))
            except Exception as exc:  # noqa: BLE001
                self.cache.note_refresh_error(exc)
            while not self._stop.is_set():
                try:
                    outcomes = medallion_decision_context_relay.consume_pending(
                        conn,
                        relay_root=self.relay_root,
                        limit=self.batch_limit,
                    )
                    self._last_outcome_count = len(outcomes)
                    if (
                        any(item.get("receipt_status") == "WRITTEN" for item in outcomes)
                        or self.cache.has_refresh_error
                    ):
                        self.cache.refresh(as_of=datetime.now(UTC))
                except Exception as exc:  # noqa: BLE001
                    self.cache.note_refresh_error(exc)
                self._stop.wait(self.poll_seconds)
        except Exception as exc:  # noqa: BLE001
            self.cache.note_refresh_error(exc)
        finally:
            if conn is not None:
                conn.close()

    def stop(self) -> None:
        """Stop and join after the current bounded relay batch completes."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None

    @property
    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def diagnostics(self) -> dict[str, Any]:
        return {
            "worker_alive": self.is_alive,
            "last_outcome_count": self._last_outcome_count,
            "decision_eligibility_granted": False,
        }

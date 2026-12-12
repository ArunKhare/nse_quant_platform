"""Optional, non-authoritative Redis process heartbeat for operations."""

from __future__ import annotations

import json
import logging
import os
import queue
import socket
import threading
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import uuid4


class RedisClient(Protocol):
    def ping(self) -> Any: ...

    def set(self, name: str, value: str, *, ex: int) -> Any: ...

    def close(self) -> Any: ...


class RedisProcessHeartbeat:
    """Publish expiring process liveness; never store canonical trading state."""

    def __init__(
        self,
        client: RedisClient,
        *,
        role: str,
        run_id: str,
        ttl_seconds: int = 90,
    ) -> None:
        if not role or not run_id:
            raise ValueError("heartbeat_role_and_run_id_required")
        if type(ttl_seconds) is not int or ttl_seconds < 15:
            raise ValueError("heartbeat_ttl_must_be_at_least_15_seconds")
        self._client = client
        self.role = role
        self.run_id = run_id
        self.ttl_seconds = ttl_seconds
        self.owner_id = uuid4().hex
        self._pid = os.getpid()
        self.key = f"nse_quant:runtime:{role}:{socket.gethostname()}:{os.getpid()}:{run_id}"
        self._closed = False

    @classmethod
    def from_url(
        cls,
        url: str | None,
        *,
        role: str,
        run_id: str,
        ttl_seconds: int = 90,
        connect_timeout_seconds: float = 1.0,
        socket_timeout_seconds: float = 1.0,
        health_check_interval_seconds: int = 15,
    ) -> RedisProcessHeartbeat | None:
        """Connect only when a Redis URL is configured; otherwise remain disabled."""
        url = url.strip() if isinstance(url, str) else ""
        if not url:
            return None
        try:
            import redis
        except ImportError as exc:
            raise RuntimeError("REDIS_URL_configured_but_redis_extra_not_installed") from exc
        client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=connect_timeout_seconds,
            socket_timeout=socket_timeout_seconds,
            health_check_interval=health_check_interval_seconds,
        )
        try:
            client.ping()
            return cls(client, role=role, run_id=run_id, ttl_seconds=ttl_seconds)
        except BaseException:
            client.close()
            raise

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("heartbeat_process_mismatch")

    def publish(self, status: str) -> None:
        self._owned()
        if self._closed:
            raise RuntimeError("heartbeat_client_closed")
        if status not in {"starting", "running", "stopped", "failed"}:
            raise ValueError("invalid_heartbeat_status")
        payload = {
            "schema_version": "process_heartbeat_v1",
            "role": self.role,
            "run_id": self.run_id,
            "owner_id": self.owner_id,
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "status": status,
            "updated_at": datetime.now(UTC).isoformat(),
        }
        self._client.set(self.key, json.dumps(payload, sort_keys=True), ex=self.ttl_seconds)

    def close(self) -> None:
        self._owned()
        if self._closed:
            return
        self._closed = True
        self._client.close()


class RedisProcessHeartbeatWorker:
    """Keep optional Redis connection and heartbeat I/O off application hot paths.

    The worker owns its Redis client on one background thread. A one-item
    latest-status queue bounds memory and coalesces stale heartbeat updates.
    Connection and publish failures are retried only by this worker with
    bounded exponential backoff; application threads never wait for Redis.
    """

    _JOIN_TIMEOUT_SECONDS = 3.0
    _INITIAL_RETRY_SECONDS = 1.0
    _MAX_RETRY_SECONDS = 30.0

    def __init__(
        self,
        url: str,
        *,
        role: str,
        run_id: str,
        ttl_seconds: int = 90,
        connect_timeout_seconds: float = 1.0,
        socket_timeout_seconds: float = 1.0,
        health_check_interval_seconds: int = 15,
        retry_initial_seconds: float = 1.0,
        retry_max_seconds: float = 30.0,
        worker_join_timeout_seconds: float = 3.0,
    ) -> None:
        if not role or not run_id:
            raise ValueError("heartbeat_role_and_run_id_required")
        if type(ttl_seconds) is not int or ttl_seconds < 15:
            raise ValueError("heartbeat_ttl_must_be_at_least_15_seconds")
        self._url = url.strip()
        self._role = role
        self._run_id = run_id
        self._ttl_seconds = ttl_seconds
        self._connect_timeout_seconds = connect_timeout_seconds
        self._socket_timeout_seconds = socket_timeout_seconds
        self._health_check_interval_seconds = health_check_interval_seconds
        self._retry_initial_seconds = retry_initial_seconds
        self._retry_max_seconds = retry_max_seconds
        self._worker_join_timeout_seconds = worker_join_timeout_seconds
        self._pid = os.getpid()
        self.key = (
            f"nse_quant:runtime:{role}:{socket.gethostname()}:{self._pid}:{run_id}"
        )
        self._queue: queue.Queue[str] = queue.Queue(maxsize=1)
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._closed = False
        self._latest_status = "starting"
        self._state = "CONNECTING"
        self._last_error: str | None = None
        self._reconnect_attempts = 0
        self._consecutive_failures = 0
        self._thread = threading.Thread(
            target=self._run,
            name=f"redis-heartbeat-{role}",
            daemon=True,
        )
        self._thread.start()

    @classmethod
    def from_url(
        cls,
        url: str | None,
        *,
        role: str,
        run_id: str,
        ttl_seconds: int = 90,
        connect_timeout_seconds: float = 1.0,
        socket_timeout_seconds: float = 1.0,
        health_check_interval_seconds: int = 15,
        retry_initial_seconds: float = 1.0,
        retry_max_seconds: float = 30.0,
        worker_join_timeout_seconds: float = 3.0,
    ) -> RedisProcessHeartbeatWorker | None:
        """Start a worker only when Redis is explicitly configured."""
        normalized_url = url.strip() if isinstance(url, str) else ""
        if not normalized_url:
            return None
        return cls(
            normalized_url,
            role=role,
            run_id=run_id,
            ttl_seconds=ttl_seconds,
            connect_timeout_seconds=connect_timeout_seconds,
            socket_timeout_seconds=socket_timeout_seconds,
            health_check_interval_seconds=health_check_interval_seconds,
            retry_initial_seconds=retry_initial_seconds,
            retry_max_seconds=retry_max_seconds,
            worker_join_timeout_seconds=worker_join_timeout_seconds,
        )

    @staticmethod
    def _validate_status(status: str) -> None:
        if status not in {"starting", "running", "stopped", "failed"}:
            raise ValueError("invalid_heartbeat_status")

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("heartbeat_process_mismatch")

    def _enqueue_latest(self, status: str) -> None:
        try:
            self._queue.put_nowait(status)
        except queue.Full:
            try:
                self._queue.get_nowait()
                self._queue.task_done()
            except queue.Empty:
                pass
            self._queue.put_nowait(status)

    def _set_state(self, state: str, *, error: str | None = None) -> None:
        with self._lock:
            self._state = state
            if error is not None:
                self._last_error = error
            elif state == "CONNECTED":
                self._last_error = None

    @property
    def state(self) -> str:
        """Current local telemetry-worker state; never a trading authority."""
        with self._lock:
            return self._state

    @property
    def last_error(self) -> str | None:
        with self._lock:
            return self._last_error

    @property
    def reconnect_attempts(self) -> int:
        with self._lock:
            return self._reconnect_attempts

    def publish(self, status: str) -> None:
        """Queue a status without waiting for Redis network I/O."""
        self._owned()
        self._validate_status(status)
        with self._lock:
            if self._closed:
                raise RuntimeError("heartbeat_worker_closed")
            self._latest_status = status
            self._enqueue_latest(status)

    def close(self, final_status: str | None = None) -> None:
        """Request a terminal status and boundedly join the owner thread."""
        self._owned()
        if final_status is not None:
            self._validate_status(final_status)
        with self._lock:
            if self._closed:
                return
            if final_status is not None:
                self._latest_status = final_status
                self._enqueue_latest(final_status)
            self._closed = True
            self._stop.set()
        self._thread.join(timeout=self._worker_join_timeout_seconds)
        if self._thread.is_alive():
            logging.getLogger(__name__).warning(
                "Redis heartbeat worker did not stop within %.1f seconds",
                self._worker_join_timeout_seconds,
            )

    def _close_client(self, heartbeat: RedisProcessHeartbeat | None) -> None:
        if heartbeat is None:
            return
        try:
            heartbeat.close()
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Redis heartbeat worker close failed for role %s (%s)",
                self._role,
                type(exc).__name__,
            )

    def _record_failure(self, exc: Exception) -> int:
        with self._lock:
            self._reconnect_attempts += 1
            self._consecutive_failures += 1
            attempts = self._consecutive_failures
            self._last_error = type(exc).__name__
            self._state = "RECONNECTING"
        logging.getLogger(__name__).warning(
            "Optional Redis heartbeat unavailable for role %s; retry %d (%s)",
            self._role,
            attempts,
            type(exc).__name__,
        )
        return attempts

    def _retry_delay(self, attempts: int) -> float:
        exponent = min(max(attempts - 1, 0), 5)
        return min(self._retry_initial_seconds * (2**exponent), self._retry_max_seconds)

    def _run(self) -> None:
        heartbeat: RedisProcessHeartbeat | None = None
        connected_once = False
        try:
            while True:
                if heartbeat is None:
                    if self._stop.is_set() and self._queue.empty():
                        break
                    self._set_state(
                        "RECONNECTING" if self.reconnect_attempts else "CONNECTING"
                    )
                    try:
                        heartbeat = RedisProcessHeartbeat.from_url(
                            self._url,
                            role=self._role,
                            run_id=self._run_id,
                            ttl_seconds=self._ttl_seconds,
                            connect_timeout_seconds=self._connect_timeout_seconds,
                            socket_timeout_seconds=self._socket_timeout_seconds,
                            health_check_interval_seconds=self._health_check_interval_seconds,
                        )
                        if heartbeat is None:
                            self._set_state("DISABLED")
                            break
                        with self._lock:
                            latest_status = self._latest_status
                        heartbeat.publish(latest_status if connected_once else "starting")
                        recovered = connected_once
                        connected_once = True
                        self._set_state("CONNECTED")
                        with self._lock:
                            self._consecutive_failures = 0
                        if recovered:
                            logging.getLogger(__name__).info(
                                "Optional Redis heartbeat recovered for role %s",
                                self._role,
                            )
                    except Exception as exc:  # noqa: BLE001
                        self._close_client(heartbeat)
                        heartbeat = None
                        attempts = self._record_failure(exc)
                        if self._stop.is_set():
                            break
                        self._stop.wait(self._retry_delay(attempts))
                        continue

                while not self._stop.is_set() or not self._queue.empty():
                    try:
                        status = self._queue.get(timeout=0.1)
                    except queue.Empty:
                        continue
                    try:
                        if heartbeat is None:
                            continue
                        heartbeat.publish(status)
                    except Exception as exc:  # noqa: BLE001
                        self._close_client(heartbeat)
                        heartbeat = None
                        attempts = self._record_failure(exc)
                        if not self._stop.is_set():
                            self._stop.wait(self._retry_delay(attempts))
                        break
                    finally:
                        self._queue.task_done()
                if heartbeat is not None and self._stop.is_set() and self._queue.empty():
                    break
        finally:
            self._close_client(heartbeat)
            if self._stop.is_set():
                self._set_state("STOPPED")

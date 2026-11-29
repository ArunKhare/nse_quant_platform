"""Optional, non-authoritative Redis process heartbeat for operations."""

from __future__ import annotations

import json
import os
import socket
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
            socket_connect_timeout=1.0,
            socket_timeout=1.0,
            health_check_interval=15,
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

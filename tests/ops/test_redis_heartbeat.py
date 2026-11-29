from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from nse_quant.core.settings import Settings
from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeat


class FakeRedisClient:
    def __init__(self) -> None:
        self.values: list[tuple[str, str, int]] = []
        self.closed = False
        self.ping_count = 0

    def ping(self) -> bool:
        self.ping_count += 1
        return True

    def set(self, name: str, value: str, *, ex: int) -> bool:
        self.values.append((name, value, ex))
        return True

    def close(self) -> None:
        self.closed = True


def test_redis_heartbeat_is_optional_when_url_is_not_configured() -> None:
    assert RedisProcessHeartbeat.from_url(None, role="paper_loop", run_id="run-1") is None


def test_redis_heartbeat_publishes_expiring_non_authoritative_status() -> None:
    client = FakeRedisClient()
    heartbeat = RedisProcessHeartbeat(client, role="paper_loop", run_id="run-1", ttl_seconds=120)

    heartbeat.publish("running")

    assert len(client.values) == 1
    key, raw, ttl = client.values[0]
    payload = json.loads(raw)
    assert key == heartbeat.key
    assert key.startswith("nse_quant:runtime:paper_loop:")
    assert ttl == 120
    assert payload["schema_version"] == "process_heartbeat_v1"
    assert payload["run_id"] == "run-1"
    assert payload["status"] == "running"
    assert payload["owner_id"] == heartbeat.owner_id
    assert payload["pid"] > 0
    assert payload["updated_at"].endswith("+00:00")
    heartbeat.close()
    assert client.closed


def test_redis_heartbeat_rejects_invalid_status_and_ttl() -> None:
    client = FakeRedisClient()
    with pytest.raises(ValueError, match="heartbeat_ttl_must_be_at_least_15_seconds"):
        RedisProcessHeartbeat(client, role="paper_loop", run_id="run-1", ttl_seconds=0)
    heartbeat = RedisProcessHeartbeat(client, role="paper_loop", run_id="run-1")
    with pytest.raises(ValueError, match="invalid_heartbeat_status"):
        heartbeat.publish("healthy")
    heartbeat.close()
    with pytest.raises(RuntimeError, match="heartbeat_client_closed"):
        heartbeat.publish("running")


def test_redis_heartbeat_closes_client_when_initial_ping_fails(monkeypatch) -> None:
    class FailingClient(FakeRedisClient):
        def ping(self) -> bool:
            raise ConnectionError("redis_unavailable")

    client = FailingClient()

    class FakeRedisModule:
        class Redis:
            @staticmethod
            def from_url(*_args, **_kwargs):
                return client

    monkeypatch.setitem(__import__("sys").modules, "redis", FakeRedisModule)
    with pytest.raises(ConnectionError, match="redis_unavailable"):
        RedisProcessHeartbeat.from_url("redis://localhost:6379/0", role="paper_loop", run_id="run-1")
    assert client.closed


def test_redis_heartbeat_rejects_use_after_process_fork() -> None:
    client = FakeRedisClient()
    heartbeat = RedisProcessHeartbeat(client, role="paper_loop", run_id="run-1")
    with (
        patch("nse_quant.ops.redis_heartbeat.os.getpid", return_value=heartbeat._pid + 1),
        pytest.raises(RuntimeError, match="heartbeat_process_mismatch"),
    ):
        heartbeat.publish("running")


def test_settings_loads_redis_url_from_environment(monkeypatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    settings = Settings(_env_file=None)
    assert settings.redis_url == "redis://localhost:6379/0"

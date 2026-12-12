from __future__ import annotations

import json
import threading
from unittest.mock import patch

import pytest

from nse_quant.core.settings import Settings
from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeat, RedisProcessHeartbeatWorker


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


def test_kite_stream_heartbeat_is_optional_and_publishes_lifecycle(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    class FakeHeartbeat:
        def __init__(self) -> None:
            self.statuses: list[str] = []
            self.closed = False

        def publish(self, status: str) -> None:
            self.statuses.append(status)

        def close(self, final_status: str | None = None) -> None:
            self.closed = True

    client = FakeHeartbeat()
    calls: list[dict[str, object]] = []

    def from_url(
        _cls,
        url,
        *,
        role,
        run_id,
        ttl_seconds,
        connect_timeout_seconds,
        socket_timeout_seconds,
        health_check_interval_seconds,
        retry_initial_seconds,
        retry_max_seconds,
        worker_join_timeout_seconds,
    ):
        calls.append(
            {
                "url": url,
                "role": role,
                "run_id": run_id,
                "ttl_seconds": ttl_seconds,
                "connect_timeout_seconds": connect_timeout_seconds,
                "socket_timeout_seconds": socket_timeout_seconds,
                "health_check_interval_seconds": health_check_interval_seconds,
                "retry_initial_seconds": retry_initial_seconds,
                "retry_max_seconds": retry_max_seconds,
                "worker_join_timeout_seconds": worker_join_timeout_seconds,
            }
        )
        return client

    monkeypatch.setattr(kite_stream.RedisProcessHeartbeatWorker, "from_url", classmethod(from_url))
    heartbeat = kite_stream._start_optional_redis_heartbeat(
        "redis://localhost:6379/0",
        run_id="capture-1",
        ttl_seconds=90,
    )
    assert heartbeat is client
    assert calls == [
        {
            "url": "redis://localhost:6379/0",
            "role": "kite_stream",
            "run_id": "capture-1",
            "ttl_seconds": 90,
            "connect_timeout_seconds": 1.0,
            "socket_timeout_seconds": 1.0,
            "health_check_interval_seconds": 15,
            "retry_initial_seconds": 1.0,
            "retry_max_seconds": 30.0,
            "worker_join_timeout_seconds": 3.0,
        }
    ]
    assert client.statuses == []

    heartbeat = kite_stream._publish_optional_redis_heartbeat(heartbeat, "running")
    assert heartbeat is client
    assert client.statuses == ["running"]

    kite_stream._close_optional_redis_heartbeat(heartbeat, "stopped")
    assert client.statuses == ["running"]
    assert client.closed


def test_kite_stream_heartbeat_start_failure_does_not_raise(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    def fail_from_url(_cls, *_args, **_kwargs):
        raise ConnectionError("redis_unavailable")

    monkeypatch.setattr(kite_stream.RedisProcessHeartbeatWorker, "from_url", classmethod(fail_from_url))
    assert kite_stream._start_optional_redis_heartbeat(
        "redis://localhost:6379/0",
        run_id="capture-2",
    ) is None


def test_kite_stream_heartbeat_publish_failure_disables_telemetry(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    class FailingHeartbeat:
        closed = False

        def publish(self, _status: str) -> None:
            raise ConnectionError("redis_disconnected")

        def close(self) -> None:
            self.closed = True

    heartbeat = FailingHeartbeat()
    assert kite_stream._publish_optional_redis_heartbeat(heartbeat, "running") is None
    assert heartbeat.closed



def test_redis_heartbeat_worker_owns_connection_and_publishes_terminal_status(monkeypatch) -> None:
    client = FakeRedisClient()
    published: list[str] = []
    thread_ids: list[int] = []
    published_event = threading.Event()
    caller_thread_id = threading.get_ident()

    class FakeHeartbeat:
        def publish(self, status: str) -> None:
            thread_ids.append(threading.get_ident())
            published.append(status)
            if status == "stopped":
                published_event.set()

        def close(self) -> None:
            thread_ids.append(threading.get_ident())
            client.close()

    def from_url(_cls, *_args, **_kwargs):
        thread_ids.append(threading.get_ident())
        return FakeHeartbeat()

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="kite_stream",
        run_id="worker-run",
    )
    assert worker is not None
    worker.publish("running")
    worker.close(final_status="stopped")

    assert published[0] == "starting"
    assert published[-1] == "stopped"
    assert published_event.is_set()
    assert client.closed
    assert len(set(thread_ids)) == 1
    assert thread_ids[0] != caller_thread_id


def test_redis_heartbeat_worker_submission_does_not_wait_for_connection(monkeypatch) -> None:
    connection_started = threading.Event()
    release_connection = threading.Event()
    client = FakeRedisClient()

    class FakeHeartbeat:
        def publish(self, _status: str) -> None:
            return None

        def close(self) -> None:
            client.close()

    def from_url(_cls, *_args, **_kwargs):
        connection_started.set()
        release_connection.wait(timeout=2)
        return FakeHeartbeat()

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="kite_stream",
        run_id="nonblocking-run",
    )
    assert worker is not None
    assert connection_started.wait(timeout=1)

    # This call must return while the worker is still blocked in connection setup.
    worker.publish("running")
    release_connection.set()
    worker.close(final_status="stopped")
    assert client.closed


def test_redis_heartbeat_worker_coalesces_pending_statuses(monkeypatch) -> None:
    release_publish = threading.Event()
    publish_started = threading.Event()
    published: list[str] = []

    class FakeHeartbeat:
        def publish(self, status: str) -> None:
            published.append(status)
            if status == "starting":
                publish_started.set()
                release_publish.wait(timeout=2)

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        RedisProcessHeartbeat,
        "from_url",
        classmethod(lambda _cls, *_args, **_kwargs: FakeHeartbeat()),
    )
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="paper_loop",
        run_id="coalesce-run",
    )
    assert worker is not None
    assert publish_started.wait(timeout=1)
    worker.publish("running")
    worker.publish("failed")
    release_publish.set()
    worker.close()
    assert published[0] == "starting"
    assert published[-1] == "failed"
    assert "running" not in published[1:]



def test_redis_heartbeat_worker_connection_failure_is_nonfatal(monkeypatch) -> None:
    def fail_from_url(_cls, *_args, **_kwargs):
        raise ConnectionError("redis_unavailable")

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(fail_from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="paper_loop",
        run_id="connection-failure-run",
    )
    assert worker is not None
    worker.publish("running")
    worker.close(final_status="failed")
    assert not worker._thread.is_alive()


def test_redis_heartbeat_worker_recovers_without_blocking_application(monkeypatch) -> None:
    first_failure = threading.Event()
    recovered = threading.Event()
    calls = 0
    published: list[str] = []

    class RecoveringHeartbeat:
        def publish(self, status: str) -> None:
            published.append(status)
            if status == "running":
                recovered.set()

        def close(self) -> None:
            return None

    def from_url(_cls, *_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_failure.set()
            raise ConnectionError("redis_temporarily_unavailable")
        return RecoveringHeartbeat()

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="paper_loop",
        run_id="recovering-run",
    )
    assert worker is not None
    assert first_failure.wait(timeout=1)

    # Status submission remains non-blocking while the worker retries.
    worker.publish("running")
    assert recovered.wait(timeout=3)
    assert calls >= 2
    assert worker.state == "CONNECTED"
    assert worker.last_error is None
    assert worker.reconnect_attempts >= 1

    worker.close(final_status="stopped")
    assert published[-1] == "stopped"
    assert not worker._thread.is_alive()


def test_redis_heartbeat_worker_exposes_degraded_state_during_retry(monkeypatch) -> None:
    failure_observed = threading.Event()

    def fail_from_url(_cls, *_args, **_kwargs):
        failure_observed.set()
        raise ConnectionError("redis_down")

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(fail_from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="kite_stream",
        run_id="degraded-run",
    )
    assert worker is not None
    assert failure_observed.wait(timeout=1)
    for _ in range(100):
        if worker.state == "RECONNECTING":
            break
        threading.Event().wait(0.01)

    # The worker is degraded/retrying; this does not make publish wait for Redis.
    worker.publish("running")
    assert worker.state == "RECONNECTING"
    assert worker.last_error == "ConnectionError"
    assert worker.reconnect_attempts >= 1

    worker.close(final_status="stopped")
    assert not worker._thread.is_alive()


def test_redis_heartbeat_worker_recovers_after_heartbeat_write_failure(monkeypatch) -> None:
    write_failed = threading.Event()
    recovered = threading.Event()
    calls = 0
    recovered_statuses: list[str] = []

    class InitiallyFailingHeartbeat:
        def publish(self, status: str) -> None:
            if status == "running":
                write_failed.set()
                raise ConnectionError("redis_write_failed")

        def close(self) -> None:
            return None

    class RecoveredHeartbeat:
        def publish(self, status: str) -> None:
            recovered_statuses.append(status)
            if status == "running":
                recovered.set()

        def close(self) -> None:
            return None

    def from_url(_cls, *_args, **_kwargs):
        nonlocal calls
        calls += 1
        return InitiallyFailingHeartbeat() if calls == 1 else RecoveredHeartbeat()

    monkeypatch.setattr(RedisProcessHeartbeat, "from_url", classmethod(from_url))
    worker = RedisProcessHeartbeatWorker.from_url(
        "redis://localhost:6379/0",
        role="paper_loop",
        run_id="write-recovery-run",
    )
    assert worker is not None
    worker.publish("running")
    assert write_failed.wait(timeout=1)
    assert recovered.wait(timeout=3)
    assert calls >= 2
    assert recovered_statuses[0] == "running"
    assert worker.state == "CONNECTED"

    worker.close(final_status="stopped")
    assert recovered_statuses[-1] == "stopped"
    assert not worker._thread.is_alive()

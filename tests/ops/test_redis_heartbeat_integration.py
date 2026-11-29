"""Opt-in integration test against an explicitly configured Redis instance."""

from __future__ import annotations

import json
import os
import time
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("NSE_RUN_REDIS_INTEGRATION") != "1" or not os.environ.get("REDIS_URL"),
    reason="explicit Redis integration opt-in and REDIS_URL required",
)


def test_real_redis_process_heartbeat_ttl_and_status() -> None:
    import redis

    from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeat

    run_id = uuid4().hex
    heartbeat = RedisProcessHeartbeat.from_url(
        os.environ["REDIS_URL"],
        role="integration_test",
        run_id=run_id,
        ttl_seconds=30,
    )
    assert heartbeat is not None
    observer = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    try:
        heartbeat.publish("running")
        raw = observer.get(heartbeat.key)
        assert raw is not None
        payload = json.loads(raw)
        assert payload["status"] == "running"
        assert payload["run_id"] == run_id
        assert 0 < observer.ttl(heartbeat.key) <= 30
        heartbeat.publish("stopped")
        stopped_raw = observer.get(heartbeat.key)
        assert stopped_raw is not None
        assert json.loads(stopped_raw)["status"] == "stopped"
    finally:
        key = heartbeat.key
        heartbeat.close()
        observer.delete(key)
        observer.close()



def test_real_redis_heartbeat_worker_isolates_connection_and_publishes_terminal_status() -> None:
    import redis

    from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeatWorker

    worker = RedisProcessHeartbeatWorker.from_url(
        os.environ["REDIS_URL"],
        role="integration_worker",
        run_id=uuid4().hex,
        ttl_seconds=30,
    )
    assert worker is not None
    observer = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    try:
        worker.publish("running")
        deadline = time.monotonic() + 5
        raw = None
        while time.monotonic() < deadline:
            raw = observer.get(worker.key)
            if raw is not None and json.loads(raw)["status"] == "running":
                break
            time.sleep(0.05)
        assert raw is not None
        assert json.loads(raw)["status"] == "running"
        assert 0 < observer.ttl(worker.key) <= 30

        worker.close(final_status="stopped")
        stopped_raw = observer.get(worker.key)
        assert stopped_raw is not None
        assert json.loads(stopped_raw)["status"] == "stopped"
    finally:
        worker.close()
        observer.delete(worker.key)
        observer.close()

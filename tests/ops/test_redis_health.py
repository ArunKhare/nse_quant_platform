from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from nse_quant.ops.redis_health import inspect_redis_process_health


class FakeRedis:
    def __init__(self, records: dict[str, tuple[str, int]]) -> None:
        self.records = records
        self.writes = 0
        self.deletes = 0

    def scan_iter(self, *, match: str, count: int):
        assert match == "nse_quant:runtime:*"
        assert count > 0
        return iter(self.records)

    def get(self, name: str):
        item = self.records.get(name)
        return item[0] if item else None

    def ttl(self, name: str) -> int:
        return self.records[name][1]


def heartbeat(
    *,
    role: str = "paper_loop",
    run_id: str = "run-1",
    status: str = "running",
    updated_at: datetime | None = None,
) -> tuple[str, str]:
    host = "test-host"
    pid = 123
    key = f"nse_quant:runtime:{role}:{host}:{pid}:{run_id}"
    payload = {
        "schema_version": "process_heartbeat_v1",
        "role": role,
        "run_id": run_id,
        "owner_id": "owner-1",
        "pid": pid,
        "hostname": host,
        "status": status,
        "updated_at": (updated_at or datetime(2026, 11, 29, 10, tzinfo=UTC)).isoformat(),
    }
    return key, json.dumps(payload)


def test_health_observer_classifies_fresh_running_heartbeat() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    report = inspect_redis_process_health(
        FakeRedis({key: (payload, 80)}), expected_roles=("paper_loop",), now=now
    )
    assert report.redis_available
    assert report.health == "HEALTHY"
    assert report.processes[0].health == "HEALTHY"
    assert report.roles[0].health == "HEALTHY"


def test_health_observer_classifies_stale_heartbeat() -> None:
    now = datetime(2026, 11, 29, 10, 2, tzinfo=UTC)
    key, payload = heartbeat()
    report = inspect_redis_process_health(FakeRedis({key: (payload, 10)}), now=now)
    assert report.health == "DEGRADED"
    assert report.processes[0].health == "STALE"


def test_health_observer_reports_missing_only_for_explicit_expected_roles() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    report = inspect_redis_process_health(
        FakeRedis({}), expected_roles=("kite_stream",), now=now
    )
    assert report.health == "DEGRADED"
    assert report.roles[0].health == "MISSING"
    no_expectations = inspect_redis_process_health(FakeRedis({}), now=now)
    assert no_expectations.health == "NO_EXPECTATIONS"
    assert no_expectations.roles == ()


def test_health_observer_preserves_terminal_process_states() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    stopped_key, stopped = heartbeat(status="stopped")
    failed_key, failed = heartbeat(role="kite_stream", run_id="run-2", status="failed")
    report = inspect_redis_process_health(
        FakeRedis({stopped_key: (stopped, 70), failed_key: (failed, 70)}), now=now
    )
    by_role = {item.role: item.health for item in report.roles}
    assert by_role == {"kite_stream": "FAILED", "paper_loop": "STOPPED"}


def test_health_observer_rejects_invalid_identity_field_types() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    original = json.loads(payload)
    for field in ("role", "run_id", "owner_id", "hostname"):
        for invalid_value in (None, 123, ""):
            decoded = dict(original)
            decoded[field] = invalid_value
            report = inspect_redis_process_health(
                FakeRedis({key: (json.dumps(decoded), 70)}), now=now
            )
            assert report.health == "DEGRADED"
            assert report.processes == ()
            assert report.error == "1_invalid_heartbeat_records"


def test_health_observer_rejects_key_payload_identity_mismatch() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    decoded = json.loads(payload)
    decoded["role"] = "kite_stream"
    report = inspect_redis_process_health(
        FakeRedis({key: (json.dumps(decoded), 70)}), now=now
    )
    assert report.health == "DEGRADED"
    assert report.processes == ()
    assert report.error == "1_invalid_heartbeat_records"


def test_health_observer_reports_redis_unavailable_without_raising() -> None:
    class UnavailableRedis:
        def scan_iter(self, **_kwargs):
            raise ConnectionError("redis_down")

        def get(self, _name):
            return None

        def ttl(self, _name):
            return -2

    report = inspect_redis_process_health(UnavailableRedis(), expected_roles=("paper_loop",))
    assert not report.redis_available
    assert report.health == "REDIS_UNAVAILABLE"
    assert report.error == "ConnectionError"


def test_health_observer_rejects_naive_and_future_timestamps() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    for timestamp in (
        datetime(2026, 11, 29, 10, 0, 0),
        now + timedelta(seconds=10),
    ):
        key, payload = heartbeat(updated_at=timestamp)
        report = inspect_redis_process_health(FakeRedis({key: (payload, 70)}), now=now)
        assert report.health == "DEGRADED"
        assert report.processes == ()


def test_health_observer_never_mutates_redis() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    client = FakeRedis({key: (payload, 70)})
    inspect_redis_process_health(client, now=now)
    assert client.writes == 0
    assert client.deletes == 0


def test_health_observer_classifies_starting_and_expired_ttl() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    starting_key, starting = heartbeat(status="starting")
    stale_key, stale = heartbeat(role="kite_stream", run_id="run-2")
    report = inspect_redis_process_health(
        FakeRedis({starting_key: (starting, 70), stale_key: (stale, -2)}), now=now
    )
    by_role = {item.role: item.health for item in report.roles}
    assert by_role == {"kite_stream": "STALE", "paper_loop": "STARTING"}


def test_health_observer_counts_malformed_and_unsupported_records() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    unsupported = json.loads(payload)
    unsupported["schema_version"] = "process_heartbeat_v2"
    report = inspect_redis_process_health(
        FakeRedis(
            {
                key: (payload[:-1] + "!", 70),
                key + ":other": (json.dumps(unsupported), 70),
            }
        ),
        now=now,
    )
    assert report.health == "DEGRADED"
    assert report.processes == ()
    assert report.error == "2_invalid_heartbeat_records"


def test_health_observer_keeps_process_detail_when_role_has_multiple_instances() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    first_key, first = heartbeat(run_id="run-1")
    second_key, second = heartbeat(run_id="run-2", updated_at=now - timedelta(minutes=2))
    report = inspect_redis_process_health(
        FakeRedis({first_key: (first, 70), second_key: (second, 10)}),
        expected_roles=("paper_loop",),
        now=now,
    )
    assert report.roles[0].health == "DEGRADED"
    assert report.roles[0].process_count == 2
    assert report.roles[0].healthy_process_count == 1
    assert {item.health for item in report.processes} == {"HEALTHY", "STALE"}


def test_health_observer_bounds_scan_results() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    key, payload = heartbeat()
    report = inspect_redis_process_health(
        FakeRedis({key: (payload, 70)}),
        now=now,
        max_records=1,
    )
    assert report.health == "HEALTHY"


def test_health_observer_reports_when_record_scan_limit_is_exceeded() -> None:
    now = datetime(2026, 11, 29, 10, 0, 10, tzinfo=UTC)
    first_key, first = heartbeat(run_id="run-1")
    second_key, second = heartbeat(run_id="run-2")
    report = inspect_redis_process_health(
        FakeRedis({first_key: (first, 70), second_key: (second, 70)}),
        now=now,
        max_records=1,
    )
    assert report.health == "DEGRADED"
    assert len(report.processes) == 1
    assert report.error == "heartbeat_record_limit_exceeded"

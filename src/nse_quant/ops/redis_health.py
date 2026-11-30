"""Read-only health inspection for optional Redis process heartbeats."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import islice
from typing import Any, Protocol


class RedisHealthClient(Protocol):
    def scan_iter(self, *, match: str, count: int) -> Any: ...

    def get(self, name: str) -> Any: ...

    def ttl(self, name: str) -> int: ...


@dataclass(frozen=True)
class ProcessHealth:
    key: str
    role: str
    run_id: str
    owner_id: str
    hostname: str
    pid: int
    heartbeat_status: str
    health: str
    updated_at: str | None
    age_seconds: float | None
    ttl_seconds: int


@dataclass(frozen=True)
class RoleHealth:
    role: str
    health: str
    process_count: int
    healthy_process_count: int


@dataclass(frozen=True)
class RedisHealthReport:
    observed_at: str
    redis_available: bool
    health: str
    processes: tuple[ProcessHealth, ...]
    roles: tuple[RoleHealth, ...]
    expected_roles: tuple[str, ...]
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True, indent=2)


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, str):
        return value
    raise ValueError("redis_heartbeat_value_not_text")


def _required_text(payload: dict[str, Any], field: str) -> str:
    """Return a non-empty string field from an untrusted heartbeat payload."""
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise ValueError("invalid_heartbeat_payload")
    return value


def _process_health(
    *,
    key: str,
    payload: dict[str, Any],
    ttl_seconds: int,
    now: datetime,
    max_age_seconds: float,
) -> ProcessHealth:
    if payload.get("schema_version") != "process_heartbeat_v1":
        raise ValueError("unsupported_heartbeat_schema")
    role = _required_text(payload, "role")
    run_id = _required_text(payload, "run_id")
    owner_id = _required_text(payload, "owner_id")
    hostname = _required_text(payload, "hostname")
    pid = payload.get("pid")
    status = payload.get("status")
    updated_at_raw = payload.get("updated_at")
    if (
        type(pid) is not int
        or pid < 1
        or status not in {"starting", "running", "stopped", "failed"}
        or not isinstance(updated_at_raw, str)
    ):
        raise ValueError("invalid_heartbeat_payload")
    key_suffix = f":{role}:{hostname}:{pid}:{run_id}"
    if not key.endswith(key_suffix):
        raise ValueError("heartbeat_key_payload_mismatch")
    updated_at = datetime.fromisoformat(updated_at_raw)
    if updated_at.tzinfo is None or updated_at.utcoffset() is None:
        raise ValueError("heartbeat_timestamp_must_be_aware")
    age = (now - updated_at.astimezone(UTC)).total_seconds()
    if age < 0:
        raise ValueError("heartbeat_timestamp_in_future")
    if status in {"stopped", "failed"}:
        health = status.upper()
    elif status == "starting":
        health = "STARTING"
    elif ttl_seconds <= 0 or age > max_age_seconds:
        health = "STALE"
    else:
        health = "HEALTHY"
    return ProcessHealth(
        key=key,
        role=role,
        run_id=run_id,
        owner_id=owner_id,
        hostname=hostname,
        pid=pid,
        heartbeat_status=status,
        health=health,
        updated_at=updated_at.astimezone(UTC).isoformat(),
        age_seconds=round(age, 3),
        ttl_seconds=ttl_seconds,
    )


def inspect_redis_process_health(
    client: RedisHealthClient,
    *,
    expected_roles: tuple[str, ...] = (),
    max_age_seconds: float = 45.0,
    now: datetime | None = None,
    scan_count: int = 100,
    max_records: int = 1000,
) -> RedisHealthReport:
    """Inspect heartbeat keys without writing, deleting or extending their TTLs."""
    if max_age_seconds <= 0:
        raise ValueError("max_age_seconds_must_be_positive")
    if type(scan_count) is not int or scan_count < 1:
        raise ValueError("scan_count_must_be_positive")
    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records_must_be_positive")
    if any(not role or not isinstance(role, str) for role in expected_roles):
        raise ValueError("expected_roles_must_be_nonempty_strings")
    observed_at = (now or datetime.now(UTC)).astimezone(UTC)
    try:
        processes: list[ProcessHealth] = []
        invalid_count = 0
        observed_keys = list(
            islice(client.scan_iter(match="nse_quant:runtime:*", count=scan_count), max_records + 1)
        )
        record_limit_exceeded = len(observed_keys) > max_records
        if record_limit_exceeded:
            observed_keys = observed_keys[:max_records]
            invalid_count += 1
        for raw_key in observed_keys:
            key = _text(raw_key)
            raw_payload = client.get(key)
            if raw_payload is None:
                continue
            ttl = int(client.ttl(key))
            try:
                payload = json.loads(_text(raw_payload))
                if not isinstance(payload, dict):
                    raise ValueError("heartbeat_payload_not_object")
                processes.append(
                    _process_health(
                        key=key,
                        payload=payload,
                        ttl_seconds=ttl,
                        now=observed_at,
                        max_age_seconds=max_age_seconds,
                    )
                )
            except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
                invalid_count += 1
        discovered_roles = {item.role for item in processes}
        all_roles = sorted(discovered_roles | set(expected_roles))
        role_reports: list[RoleHealth] = []
        for role in all_roles:
            matching = [item for item in processes if item.role == role]
            healthy_count = sum(item.health == "HEALTHY" for item in matching)
            if not matching:
                health = "MISSING"
            elif healthy_count == len(matching):
                health = "HEALTHY"
            elif healthy_count:
                # A healthy instance must not mask an unhealthy sibling instance.
                health = "DEGRADED"
            elif any(item.health == "FAILED" for item in matching):
                health = "FAILED"
            elif any(item.health == "STALE" for item in matching):
                health = "STALE"
            elif any(item.health == "STARTING" for item in matching):
                health = "STARTING"
            else:
                health = "STOPPED"
            role_reports.append(RoleHealth(role, health, len(matching), healthy_count))
        if invalid_count:
            overall = "DEGRADED"
        elif any(item.health != "HEALTHY" for item in processes):
            overall = "DEGRADED"
        elif any(item.health == "MISSING" for item in role_reports):
            overall = "DEGRADED"
        else:
            overall = "HEALTHY" if processes else "NO_EXPECTATIONS"
        return RedisHealthReport(
            observed_at=observed_at.isoformat(),
            redis_available=True,
            health=overall,
            processes=tuple(sorted(processes, key=lambda item: (item.role, item.key))),
            roles=tuple(role_reports),
            expected_roles=tuple(sorted(set(expected_roles))),
            error=(
                "heartbeat_record_limit_exceeded"
                if record_limit_exceeded
                else f"{invalid_count}_invalid_heartbeat_records" if invalid_count else None
            ),
        )
    except Exception as exc:
        return RedisHealthReport(
            observed_at=observed_at.isoformat(),
            redis_available=False,
            health="REDIS_UNAVAILABLE",
            processes=(),
            roles=(),
            expected_roles=tuple(sorted(set(expected_roles))),
            error=type(exc).__name__,
        )

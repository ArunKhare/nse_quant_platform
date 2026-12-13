"""Versioned, immutable publication contract for live market-state snapshots."""

from __future__ import annotations

import json
import math
import os
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

MARKET_STATE_SCHEMA_VERSION = "market_state_v1"


class MarketStateSnapshotError(ValueError):
    """Published market-state pointer or payload violates its contract."""


def _utc_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise MarketStateSnapshotError(f"invalid_timestamp:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise MarketStateSnapshotError(f"invalid_timestamp:{field}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MarketStateSnapshotError(f"timezone_required:{field}")
    return parsed.astimezone(UTC)


def atomic_write_json(path: Path, payload: dict[str, Any], *, retries: int = 3) -> None:
    """Write JSON through a same-directory temporary file and atomic replace."""
    if retries < 1:
        raise ValueError("retries must be positive")
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(payload, handle, default=str, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        for attempt in range(retries):
            try:
                os.replace(temporary_path, path)
                return
            except PermissionError:
                if attempt == retries - 1:
                    raise
                time.sleep(0.2)
    finally:
        temporary_path.unlink(missing_ok=True)


def publish_market_state_snapshot(
    root: Path,
    payload: dict[str, Any],
    *,
    published_at: datetime | None = None,
) -> Path:
    """Publish an immutable versioned payload, then atomically advance latest.json.

    The payload is observational capture state only. It cannot assert decision
    eligibility; downstream decision gates remain authoritative.
    """
    if payload.get("decision_eligibility_asserted") is not False:
        raise MarketStateSnapshotError("decision_eligibility_must_remain_false")
    if not isinstance(payload.get("run_id"), str) or not payload["run_id"]:
        raise MarketStateSnapshotError("run_id_required")
    if not isinstance(payload.get("complete"), bool):
        raise MarketStateSnapshotError("complete_boolean_required")
    if not isinstance(payload.get("completeness"), dict):
        raise MarketStateSnapshotError("completeness_object_required")
    if not isinstance(payload.get("provenance"), dict):
        raise MarketStateSnapshotError("provenance_object_required")
    source_ts = _utc_timestamp(payload.get("source_ts"), "source_ts")
    timestamp = published_at or datetime.now(UTC)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise MarketStateSnapshotError("timezone_required:published_at")
    timestamp = timestamp.astimezone(UTC)
    if source_ts > timestamp:
        raise MarketStateSnapshotError("future_source_timestamp")

    snapshot_id = uuid4().hex
    snapshot = {
        **payload,
        "schema_version": MARKET_STATE_SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "published_at": timestamp.isoformat(),
    }
    snapshots_dir = root / "snapshots"
    snapshot_path = snapshots_dir / f"{snapshot_id}.json"
    atomic_write_json(snapshot_path, snapshot)

    pointer = {
        "schema_version": MARKET_STATE_SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "snapshot_path": f"snapshots/{snapshot_id}.json",
        "published_at": timestamp.isoformat(),
        "complete": bool(snapshot.get("complete", False)),
    }
    atomic_write_json(root / "latest.json", pointer)
    return snapshot_path


def read_latest_market_state_snapshot(
    root: Path,
    *,
    max_age_seconds: float,
    now: datetime | None = None,
    require_complete: bool = True,
) -> dict[str, Any]:
    """Read and validate the latest published snapshot; never fall back silently."""
    if not math.isfinite(max_age_seconds) or max_age_seconds <= 0:
        raise ValueError("max_age_seconds must be finite and positive")
    pointer_path = root / "latest.json"
    pointer: Any
    for attempt in range(5):
        try:
            pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
            break
        except FileNotFoundError as exc:
            raise MarketStateSnapshotError("latest_snapshot_pointer_missing") from exc
        except (OSError, json.JSONDecodeError) as exc:
            # Windows may briefly deny access while another process replaces the
            # pointer. Retry transient read/parse contention, but never accept an
            # invalid pointer or fall back to an older snapshot.
            if attempt == 4:
                raise MarketStateSnapshotError("latest_snapshot_pointer_invalid") from exc
            time.sleep(0.01 * (attempt + 1))

    if not isinstance(pointer, dict):
        raise MarketStateSnapshotError("latest_snapshot_pointer_invalid")
    if pointer.get("schema_version") != MARKET_STATE_SCHEMA_VERSION:
        raise MarketStateSnapshotError("unsupported_pointer_schema")
    relative_path = pointer.get("snapshot_path")
    if not isinstance(relative_path, str):
        raise MarketStateSnapshotError("snapshot_path_missing")
    snapshot_path = (root / relative_path).resolve()
    resolved_root = root.resolve()
    if resolved_root not in snapshot_path.parents:
        raise MarketStateSnapshotError("snapshot_path_outside_root")

    try:
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise MarketStateSnapshotError("pointed_snapshot_missing") from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise MarketStateSnapshotError("pointed_snapshot_invalid") from exc

    if not isinstance(snapshot, dict):
        raise MarketStateSnapshotError("pointed_snapshot_invalid")
    if snapshot.get("schema_version") != MARKET_STATE_SCHEMA_VERSION:
        raise MarketStateSnapshotError("unsupported_snapshot_schema")
    if snapshot.get("snapshot_id") != pointer.get("snapshot_id"):
        raise MarketStateSnapshotError("snapshot_pointer_identity_mismatch")
    if snapshot.get("published_at") != pointer.get("published_at"):
        raise MarketStateSnapshotError("snapshot_pointer_timestamp_mismatch")
    if snapshot.get("complete") is not pointer.get("complete"):
        raise MarketStateSnapshotError("snapshot_pointer_completeness_mismatch")
    if snapshot.get("decision_eligibility_asserted") is not False:
        raise MarketStateSnapshotError("decision_eligibility_must_remain_false")
    source_ts = _utc_timestamp(snapshot.get("source_ts"), "source_ts")
    published_at = _utc_timestamp(snapshot.get("published_at"), "published_at")
    clock = now or datetime.now(UTC)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    clock = clock.astimezone(UTC)
    if published_at > clock or source_ts > published_at:
        raise MarketStateSnapshotError("future_snapshot_timestamp")
    freshness_limit = timedelta(seconds=max_age_seconds)
    if clock - published_at > freshness_limit or clock - source_ts > freshness_limit:
        raise MarketStateSnapshotError("stale_market_state_snapshot")
    if require_complete and snapshot.get("complete") is not True:
        raise MarketStateSnapshotError("incomplete_market_state_snapshot")
    return snapshot

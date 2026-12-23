"""Versioned, immutable publication contract for live market-state snapshots."""

from __future__ import annotations

import logging
import math
import os
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

from nse_quant.data_platform import json_codec

logger = logging.getLogger(__name__)

MARKET_STATE_SCHEMA_VERSION = "market_state_v1"


class MarketStateSnapshotError(ValueError):
    """Published market-state pointer or payload violates its contract."""


def utc_timestamp(
    value: Any,
    field: str,
    *,
    error_type: type[ValueError] = MarketStateSnapshotError,
) -> datetime:
    """Parse an ISO timestamp string and require explicit timezone awareness."""
    if not isinstance(value, str):
        raise error_type(f"invalid_timestamp:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise error_type(f"invalid_timestamp:{field}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise error_type(f"timezone_required:{field}")
    return parsed.astimezone(UTC)


def atomic_write_json_bytes(
    path: Path,
    payload: dict[str, Any],
    *,
    retries: int = 3,
) -> bytes:
    """Serialize JSON via orjson, write atomically in binary mode, and return bytes."""
    if retries < 1:
        raise ValueError("retries must be positive")
    raw = json_codec.dumps_bytes(payload, default=str, non_str_keys=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        for attempt in range(retries):
            try:
                os.replace(temporary_path, path)
                return raw
            except PermissionError:
                if attempt == retries - 1:
                    raise
                logger.warning(
                    "Transient PermissionError replacing %s (attempt %d/%d); retrying",
                    path,
                    attempt + 1,
                    retries,
                )
                time.sleep(0.05 * (attempt + 1))
    finally:
        temporary_path.unlink(missing_ok=True)
    return raw


def atomic_write_json(path: Path, payload: dict[str, Any], *, retries: int = 3) -> None:
    """Write JSON through a same-directory temporary file and atomic replace."""
    atomic_write_json_bytes(path, payload, retries=retries)


def publish_market_state_snapshot(
    root: Path,
    payload: dict[str, Any],
    *,
    published_at: datetime | None = None,
) -> Path:
    """Publish an immutable versioned payload, then atomically advance latest.json."""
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

    source_ts = utc_timestamp(payload.get("source_ts"), "source_ts")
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
    logger.debug(
        "Published market-state snapshot id=%s complete=%s source_ts=%s",
        snapshot_id,
        pointer["complete"],
        source_ts.isoformat(),
    )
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
    pointer: Any = None
    for attempt in range(5):
        try:
            pointer = json_codec.loads(pointer_path.read_text(encoding="utf-8"))
            break
        except FileNotFoundError as exc:
            raise MarketStateSnapshotError("latest_snapshot_pointer_missing") from exc
        except (OSError, ValueError, json_codec.JSONDecodeError) as exc:
            if attempt == 4:
                logger.warning(
                    "Failed reading market-state pointer %s after %d attempts: %s",
                    pointer_path,
                    attempt + 1,
                    type(exc).__name__,
                )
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
        snapshot = json_codec.loads(snapshot_path.read_bytes())
    except FileNotFoundError as exc:
        raise MarketStateSnapshotError("pointed_snapshot_missing") from exc
    except (OSError, ValueError, json_codec.JSONDecodeError) as exc:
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

    source_ts = utc_timestamp(snapshot.get("source_ts"), "source_ts")
    published_at = utc_timestamp(snapshot.get("published_at"), "published_at")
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

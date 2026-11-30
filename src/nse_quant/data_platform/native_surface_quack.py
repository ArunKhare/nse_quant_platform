"""Quack snapshot transport for replay-verified native Black-76 IV30.

The Medallion owner publishes only after exact Bronze/Silver replay on its
existing writer connection. Paper-loop readers consume a bounded receipt and
never open the Medallion database.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import threading
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime, timedelta
from typing import Any

from nse_quant.data_platform import native_surface_recording as recording
from nse_quant.market_data.quack_snapshot_boundary import (
    NATIVE_SURFACE_IV30_READ_SQL,
    QuackSnapshotSession,
    connect_reader,
    serve,
)

MAX_RECEIPT_BYTES = 2 * 1024 * 1024
RECEIPT_KEYS = frozenset(
    {
        "status",
        "available_at",
        "result",
        "observation_id",
        "surface_sha256",
        "recording_job_id",
        "replayed",
        "decision_eligibility_asserted",
    }
)
_SHA256 = re.compile(r"^[a-f0-9]{64}$")


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _strict_json(raw: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("NATIVE_SURFACE_QUACK_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("NATIVE_SURFACE_QUACK_NONFINITE_JSON")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def _pin(value: object) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _clock(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"NATIVE_SURFACE_QUACK_{field}_CLOCK_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"NATIVE_SURFACE_QUACK_{field}_CLOCK_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"NATIVE_SURFACE_QUACK_{field}_CLOCK_MUST_BE_AWARE")
    return parsed.astimezone(UTC)


def validate_native_surface_receipt(receipt: object) -> tuple[dict[str, Any], bytes]:
    """Validate exact receipt identity, provisional authority and causal clocks."""
    if not isinstance(receipt, dict) or set(receipt) != RECEIPT_KEYS:
        raise ValueError("NATIVE_SURFACE_QUACK_RECEIPT_SCHEMA_MISMATCH")
    if (
        receipt["status"] != "AVAILABLE"
        or receipt["replayed"] is not True
        or receipt["decision_eligibility_asserted"] is not False
        or not _pin(receipt["observation_id"])
        or not _pin(receipt["surface_sha256"])
        or not isinstance(receipt["recording_job_id"], str)
        or not receipt["recording_job_id"].strip()
    ):
        raise ValueError("NATIVE_SURFACE_QUACK_RECEIPT_NOT_SERVABLE")
    result = receipt["result"]
    if (
        not isinstance(result, dict)
        or result.get("iv_source") != "internal_cm"
        or result.get("mode") != "observation"
        or result.get("decision_eligibility_asserted") is not False
        or not isinstance(result.get("underlying"), str)
        or not result["underlying"].strip()
    ):
        raise ValueError("NATIVE_SURFACE_QUACK_RESULT_CONTRACT_MISMATCH")
    iv30 = result.get("iv30")
    if not isinstance(iv30, dict) or iv30.get("days") != 30:
        raise ValueError("NATIVE_SURFACE_QUACK_IV30_TENOR_REQUIRED")
    value = iv30.get("iv")
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or not 0.0 < float(value) < 5.0
    ):
        raise ValueError("NATIVE_SURFACE_QUACK_IV30_VALUE_INVALID")
    as_of = _clock(result.get("as_of"), "AS_OF")
    source_time = _clock(result.get("source_time"), "SOURCE")
    received_at = _clock(result.get("received_at"), "RECEIVED")
    available_at = _clock(receipt["available_at"], "AVAILABLE")
    if not source_time <= received_at <= as_of <= available_at:
        raise ValueError("NATIVE_SURFACE_QUACK_CLOCK_ORDER_INVALID")
    lower = _clock(iv30.get("lower_expiry"), "LOWER_EXPIRY")
    upper = _clock(iv30.get("upper_expiry"), "UPPER_EXPIRY")
    if not as_of < lower <= as_of + timedelta(days=30) <= upper:
        raise ValueError("NATIVE_SURFACE_QUACK_EXPIRY_BRACKET_INVALID")
    raw = _canonical(receipt)
    if len(raw) > MAX_RECEIPT_BYTES:
        raise ValueError("NATIVE_SURFACE_QUACK_RECEIPT_SIZE_LIMIT")
    return result, raw


class NativeSurfaceSnapshotPublisher:
    """One owner thread publishes replay-verified S2 receipts into one Quack slot."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("native_surface_quack_publisher_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError("native_surface_quack_publisher_thread_mismatch")

    def initialize(self) -> None:
        self._owned()
        self._connection.execute(
            "CREATE TABLE IF NOT EXISTS native_surface_iv30_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )
        schema = self._connection.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = 'native_surface_iv30_slot' ORDER BY ordinal_position"
        ).fetchall()
        if schema != [("slot", "INTEGER"), ("payload", "VARCHAR")]:
            raise ValueError("NATIVE_SURFACE_QUACK_SLOT_SCHEMA_MISMATCH")

    def publish_medallion(
        self,
        medallion: Any,
        *,
        observation_id: str,
        expected_sha256: str,
        available_at: datetime | None = None,
    ) -> str:
        """Replay exact unified Medallion evidence before making a receipt servable."""
        self._owned()
        document, job_id = recording.read_recording_metadata_owner(
            medallion,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
        )
        result = recording.replay_medallion_owner(
            medallion,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
        )
        retained = document.get("bundle")
        retained_result = retained.get("result") if isinstance(retained, dict) else None
        if retained_result != result:
            raise ValueError("NATIVE_SURFACE_QUACK_REPLAY_RESULT_MISMATCH")
        publication_clock = available_at or datetime.now(UTC)
        if publication_clock.tzinfo is None or publication_clock.utcoffset() is None:
            raise ValueError("NATIVE_SURFACE_QUACK_AVAILABLE_AT_MUST_BE_AWARE")
        receipt = {
            "status": "AVAILABLE",
            "available_at": publication_clock.astimezone(UTC).isoformat(),
            "result": result,
            "observation_id": observation_id,
            "surface_sha256": expected_sha256,
            "recording_job_id": job_id,
            "replayed": True,
            "decision_eligibility_asserted": False,
        }
        return self.publish(receipt)

    def publish(self, receipt: object) -> str:
        """Publish a validated receipt and verify transactional read-back."""
        self._owned()
        result, raw = validate_native_surface_receipt(receipt)
        payload = raw.decode("utf-8")
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._connection.execute("DELETE FROM native_surface_iv30_slot")
            self._connection.execute(
                "INSERT INTO native_surface_iv30_slot VALUES (1, ?)", [payload]
            )
            rows = self._connection.execute(NATIVE_SURFACE_IV30_READ_SQL).fetchmany(2)
            if len(rows) != 1 or rows[0][0] != payload:
                raise ValueError("NATIVE_SURFACE_QUACK_READBACK_MISMATCH")
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        return hashlib.sha256(_canonical(result)).hexdigest()


def serve_native_surface_snapshot(
    connection: Any,
    *,
    port: int,
    memory_limit: str = "512MB",
    threads: int = 2,
    token: str | None = None,
) -> tuple[str, str]:
    """Serve only the exact native IV30 snapshot query over authenticated loopback Quack."""
    return serve(
        connection,
        port=port,
        memory_limit=memory_limit,
        threads=threads,
        token=token,
        service="native_surface_iv30",
    )


def connect_native_surface_reader(uri: str, token: str) -> QuackSnapshotSession:
    """Open an isolated Quack reader session."""
    return connect_reader(uri, token)


def read_native_surface_snapshot(session: QuackSnapshotSession) -> dict[str, Any]:
    """Read and revalidate the single authorized native IV30 receipt."""
    rows = session.execute(NATIVE_SURFACE_IV30_READ_SQL).fetchmany(2)
    if len(rows) != 1 or not isinstance(rows[0][0], str):
        raise ValueError("NATIVE_SURFACE_QUACK_SNAPSHOT_UNAVAILABLE")
    try:
        receipt = _strict_json(rows[0][0])
    except ValueError as exc:
        if str(exc).startswith("NATIVE_SURFACE_QUACK_"):
            raise
        raise ValueError("NATIVE_SURFACE_QUACK_SNAPSHOT_MALFORMED") from exc
    except (TypeError, RecursionError) as exc:
        raise ValueError("NATIVE_SURFACE_QUACK_SNAPSHOT_MALFORMED") from exc
    validate_native_surface_receipt(receipt)
    if _canonical(receipt).decode("utf-8") != rows[0][0]:
        raise ValueError("NATIVE_SURFACE_QUACK_SNAPSHOT_NOT_CANONICAL")
    return receipt


ReaderFactory = Callable[[], AbstractContextManager[QuackSnapshotSession]]


class QuackNativeSurfaceIV30Provider:
    """Paper-loop provider that reads only the authenticated Quack receipt."""

    def __init__(
        self,
        *,
        reader: ReaderFactory,
        max_age_seconds: float = 300.0,
    ) -> None:
        if (
            isinstance(max_age_seconds, bool)
            or not isinstance(max_age_seconds, (int, float))
            or not math.isfinite(max_age_seconds)
            or max_age_seconds <= 0
        ):
            raise ValueError("NATIVE_SURFACE_QUACK_MAX_AGE_INVALID")
        self._reader = reader
        self._max_age_seconds = float(max_age_seconds)

    def __call__(self, underlying: str, decision_as_of: datetime) -> dict[str, Any]:
        if not isinstance(decision_as_of, datetime) or decision_as_of.tzinfo is None:
            raise ValueError("DECISION_CLOCK_MUST_BE_TIMEZONE_AWARE")
        if not isinstance(underlying, str) or not underlying.strip():
            raise ValueError("SURFACE_UNDERLYING_REQUIRED")
        with self._reader() as session:
            receipt = read_native_surface_snapshot(session)
        result = receipt["result"]
        decision_clock = decision_as_of.astimezone(UTC)
        available_at = _clock(receipt["available_at"], "AVAILABLE")
        surface_as_of = _clock(result["as_of"], "AS_OF")
        if result["underlying"] != underlying:
            raise ValueError("NATIVE_SURFACE_QUACK_UNDERLYING_MISMATCH")
        if available_at > decision_clock:
            raise ValueError("NATIVE_SURFACE_QUACK_NOT_YET_AVAILABLE")
        if (decision_clock - surface_as_of).total_seconds() > self._max_age_seconds:
            raise ValueError("NATIVE_SURFACE_QUACK_OBSERVATION_STALE")
        return {
            "result": result,
            "replayed": True,
            "observation_id": receipt["observation_id"],
            "surface_sha256": receipt["surface_sha256"],
            "recording_job_id": receipt["recording_job_id"],
        }

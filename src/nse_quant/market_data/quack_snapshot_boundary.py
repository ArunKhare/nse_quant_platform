"""Optional authenticated Quack boundaries for market-state and governed snapshots."""

from __future__ import annotations

import json
import logging
import math
import os
import re
import secrets
import threading
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from nse_quant.market_data.market_snapshot_service import MAX_BYTES, READ_SQL, read_snapshot

logger = logging.getLogger(__name__)

GOLD_FEATURE_READ_SQL = "SELECT payload FROM gold_feature_snapshot_slot WHERE slot = 1"
RESEARCH_GOLD_READ_SQL = "SELECT payload FROM research_gold_option_chain_slot WHERE slot = 1"
RESEARCH_BLACK76_READ_SQL = "SELECT payload FROM research_black76_surface_slot WHERE slot = 1"
NATIVE_SURFACE_IV30_READ_SQL = "SELECT payload FROM native_surface_iv30_slot WHERE slot = 1"
MARKET_STATE_READ_SQL = "SELECT payload FROM market_state_snapshot_slot WHERE slot = 1"

# Quack's authorization callback is GLOBAL to the DuckDB instance, not scoped
# to an individual listener. All loopback snapshot listeners hosted by the
# unified owner therefore share one exact-query allowlist.
QUACK_AUTHORIZATION_MACRO = "market_snapshot_authorize_governed_snapshot_reads"
AUTHORIZED_QUACK_READ_SQL = (
    READ_SQL,
    GOLD_FEATURE_READ_SQL,
    RESEARCH_GOLD_READ_SQL,
    RESEARCH_BLACK76_READ_SQL,
    NATIVE_SURFACE_IV30_READ_SQL,
    MARKET_STATE_READ_SQL,
)

_SUPPORTED_SERVICES = frozenset(
    {
        "market_snapshot",
        "gold_feature_snapshot",
        "research_gold_option_chain",
        "research_black76_surface",
        "native_surface_iv30",
        "market_state_snapshot",
    }
)
_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}")
_MEMORY_LIMIT_PATTERN = re.compile(r"[1-9][0-9]*(?:MB|GB)")
_LOOPBACK_URI_PATTERN = re.compile(r"quack:127\.0\.0\.1:([1-9][0-9]{3,4})")


def _authorization_macro_statement() -> str:
    """Build the one instance-wide allowlist for governed snapshot reads."""
    literals = ", ".join("'" + statement.replace("'", "''") + "'" for statement in AUTHORIZED_QUACK_READ_SQL)
    return f"CREATE OR REPLACE MACRO {QUACK_AUTHORIZATION_MACRO}(sid, query) AS (query IN ({literals}))"


def _check_owner(pid: int, thread_id: int, prefix: str) -> None:
    if os.getpid() != pid:
        raise RuntimeError(f"{prefix}_process_mismatch")
    if threading.get_ident() != thread_id:
        raise RuntimeError(f"{prefix}_thread_mismatch")


def _safe_rollback(connection: Any) -> None:
    try:
        connection.execute("ROLLBACK")
    except Exception:
        logger.debug("Ignoring rollback error after failed Quack publish", exc_info=True)


class SnapshotPublisher:
    """One process/thread owns connection and serializes publish/start/stop calls."""

    def __init__(self, connection: Any) -> None:
        self.connection = connection
        self.pid = os.getpid()
        self.thread_id = threading.get_ident()
        self.last_capture: datetime | None = None

    def _owned(self) -> None:
        _check_owner(self.pid, self.thread_id, "publisher")

    def initialize(self) -> None:
        self._owned()
        self.connection.execute(
            "CREATE TABLE market_snapshot_slot (slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )

    def publish(
        self,
        snapshot: dict[str, Any],
        *,
        underlying: str,
        expected_tokens: frozenset[int],
        as_of: datetime,
        max_age: timedelta,
    ) -> None:
        self._owned()
        if not isinstance(snapshot, dict):
            raise ValueError("snapshot_must_be_an_object")
        captured_raw = snapshot.get("captured_at")
        if not isinstance(captured_raw, str):
            raise ValueError("capture_timestamp_required")
        captured = datetime.fromisoformat(captured_raw)
        if captured.utcoffset() is None or (self.last_capture is not None and captured <= self.last_capture):
            raise ValueError("capture_not_strictly_advancing")
        raw = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if len(raw.encode("utf-8")) > MAX_BYTES:
            raise ValueError("snapshot_size")
        tx_started = False
        try:
            self.connection.execute("BEGIN TRANSACTION")
            tx_started = True
            self.connection.execute("DELETE FROM market_snapshot_slot")
            self.connection.execute("INSERT INTO market_snapshot_slot VALUES (1, ?)", [raw])
            read_snapshot(
                self.connection,
                underlying=underlying,
                expected_tokens=expected_tokens,
                as_of=as_of,
                max_age=max_age,
            )
            self.connection.execute("COMMIT")
        except BaseException:
            if tx_started:
                _safe_rollback(self.connection)
            raise
        self.last_capture = captured


def serve(
    connection: Any,
    *,
    port: int,
    memory_limit: str = "512MB",
    threads: int = 2,
    token: str | None = None,
    service: Literal[
        "market_snapshot",
        "gold_feature_snapshot",
        "research_gold_option_chain",
        "research_black76_surface",
        "native_surface_iv30",
        "market_state_snapshot",
    ] = "market_snapshot",
) -> tuple[str, str]:
    """Serve one allowlisted in-memory snapshot slot over loopback Quack."""
    if service not in _SUPPORTED_SERVICES:
        raise ValueError("unsupported_quack_service")
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("invalid_loopback_port")
    if not isinstance(memory_limit, str) or _MEMORY_LIMIT_PATTERN.fullmatch(memory_limit) is None:
        raise ValueError("invalid_memory_limit")
    if type(threads) is not int or not 1 <= threads <= 32:
        raise ValueError("invalid_thread_limit")
    token = token or secrets.token_urlsafe(32)
    if not isinstance(token, str) or _TOKEN_PATTERN.fullmatch(token) is None:
        raise ValueError("invalid_quack_token")
    connection.execute(f"SET memory_limit = '{memory_limit}'")
    connection.execute(f"SET threads = {threads}")
    connection.execute("LOAD httpfs")
    connection.execute("LOAD quack")
    # Quack evaluates one instance-wide callback for every listener. Replacing
    # it with a per-service macro makes the most recently started listener
    # silently revoke the earlier listener's query. Install the complete,
    # exact-query allowlist each time so startup order and retries are safe.
    connection.execute(_authorization_macro_statement())
    connection.execute(f"SET GLOBAL quack_authorization_function='{QUACK_AUTHORIZATION_MACRO}'")
    uri = f"quack:127.0.0.1:{port}"
    connection.execute("CALL quack_serve(?, token => ?)", [uri, token]).fetchall()
    logger.debug("Started Quack listener service=%s uri=%s threads=%d", service, uri, threads)
    return uri, token


class QuackSnapshotSession:
    """Own an isolated client connection; submit SQL through quack_query."""

    def __init__(self, connection: Any, uri: str, token: str) -> None:
        self._connection = connection
        self._uri = uri
        self._token = token
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()
        self._closed = False

    def _owned(self) -> None:
        _check_owner(self._pid, self._thread_id, "quack_reader")
        if self._closed:
            raise RuntimeError("quack_reader_closed")

    def execute(self, sql: str) -> SnapshotRows:
        self._owned()
        rows = self._connection.execute(
            "SELECT * FROM quack_query(?, ?, token => ?)",
            [self._uri, sql, self._token],
        ).fetchall()
        return SnapshotRows(rows)

    def close(self) -> None:
        if self._closed:
            return
        self._owned()
        self._closed = True
        self._connection.close()


def connect_reader(uri: str, token: str) -> QuackSnapshotSession:
    """Create a local session without remote catalog attachment.

    Authentication and authorization occur when a remote query is issued.
    The caller owns and closes the returned session.
    """
    match = _LOOPBACK_URI_PATTERN.fullmatch(uri) if isinstance(uri, str) else None
    if (
        match is None
        or not 1024 <= int(match.group(1)) <= 65535
        or not isinstance(token, str)
        or _TOKEN_PATTERN.fullmatch(token) is None
    ):
        raise ValueError("invalid_endpoint_or_token")

    import duckdb

    connection = duckdb.connect(":memory:")
    try:
        connection.execute("LOAD httpfs")
        connection.execute("LOAD quack")
        return QuackSnapshotSession(connection, uri, token)
    except BaseException:
        connection.close()
        raise


class SnapshotRows:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows
        self._offset = 0

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        rows = self._rows[self._offset : self._offset + size]
        self._offset += len(rows)
        return rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows[self._offset :]
        self._offset = len(self._rows)
        return rows


class MarketStateSnapshotUnavailable(ValueError):
    """The Quack market-state slot is missing, stale, or invalid."""


def _market_state_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise MarketStateSnapshotUnavailable(f"invalid_market_state_timestamp:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise MarketStateSnapshotUnavailable(f"invalid_market_state_timestamp:{field}") from None
    if parsed.utcoffset() is None:
        raise MarketStateSnapshotUnavailable(f"naive_market_state_timestamp:{field}")
    return parsed


def read_market_state_snapshot(
    session: Any,
    *,
    max_age_seconds: float,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read the one authorized market_state_v1 slot; never fall back locally."""
    if (
        isinstance(max_age_seconds, bool)
        or not isinstance(max_age_seconds, (int, float))
        or not math.isfinite(max_age_seconds)
        or max_age_seconds <= 0
    ):
        raise ValueError("market_state_max_age_must_be_positive")
    clock = now or datetime.now(UTC)
    if not isinstance(clock, datetime) or clock.utcoffset() is None:
        raise ValueError("market_state_read_clock_must_be_aware")
    clock = clock.astimezone(UTC)
    try:
        rows = session.execute(MARKET_STATE_READ_SQL).fetchmany(2)
    except Exception:
        logger.debug("Quack market-state read failed", exc_info=True)
        raise MarketStateSnapshotUnavailable("quack_market_state_service_unavailable") from None
    if not rows:
        raise MarketStateSnapshotUnavailable("quack_market_state_slot_empty")
    if len(rows) != 1 or not isinstance(rows[0][0], str):
        raise MarketStateSnapshotUnavailable("quack_market_state_slot_invalid")
    raw = rows[0][0]
    if len(raw.encode("utf-8")) > MAX_BYTES:
        raise MarketStateSnapshotUnavailable("quack_market_state_payload_too_large")
    try:
        payload = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        raise MarketStateSnapshotUnavailable("quack_market_state_payload_invalid_json") from None
    if not isinstance(payload, dict):
        raise MarketStateSnapshotUnavailable("quack_market_state_payload_not_object")
    if (
        payload.get("schema_version") != "market_state_v1"
        or not isinstance(payload.get("snapshot_id"), str)
        or not payload["snapshot_id"]
        or not isinstance(payload.get("run_id"), str)
        or not payload["run_id"]
        or type(payload.get("complete")) is not bool
        or payload.get("decision_eligibility_asserted") is not False
        or not isinstance(payload.get("history_manifest"), dict)
    ):
        raise MarketStateSnapshotUnavailable("quack_market_state_identity_or_contract_invalid")
    source_ts = _market_state_timestamp(payload.get("source_ts"), "source_ts").astimezone(UTC)
    published_at = _market_state_timestamp(payload.get("published_at"), "published_at").astimezone(UTC)
    if source_ts > published_at or published_at > clock:
        raise MarketStateSnapshotUnavailable("quack_market_state_timestamp_order_invalid")
    age = (clock - published_at).total_seconds()
    source_age = (clock - source_ts).total_seconds()
    if age > max_age_seconds or source_age > max_age_seconds:
        raise MarketStateSnapshotUnavailable("quack_market_state_snapshot_stale")
    if payload["complete"] is not True:
        raise MarketStateSnapshotUnavailable("quack_market_state_snapshot_incomplete")
    return payload


def require_exact_market_state_snapshot(
    quack_payload: dict[str, Any],
    file_payload: dict[str, Any],
) -> dict[str, Any]:
    """Require Quack to return the exact payload pinned by the local latest pointer."""
    if quack_payload != file_payload:
        raise MarketStateSnapshotUnavailable("quack_snapshot_payload_mismatch")
    return quack_payload


class MarketStateSnapshotPublisher:
    """Publish the exact immutable market_state_v1 payload to an authorized Quack slot."""

    def __init__(self, connection: Any) -> None:
        self.connection = connection
        self.pid = os.getpid()
        self.thread_id = threading.get_ident()
        self.last_source_ts: datetime | None = None
        self.last_published_at: datetime | None = None

    def _owned(self) -> None:
        _check_owner(self.pid, self.thread_id, "market_state_publisher")

    def initialize(self) -> None:
        self._owned()
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS market_state_snapshot_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )

    def publish(self, payload: dict[str, Any], *, max_age_seconds: float) -> None:
        self._owned()
        if not isinstance(payload, dict):
            raise ValueError("market_state_snapshot_must_be_an_object")
        source_ts = _market_state_timestamp(payload.get("source_ts"), "source_ts").astimezone(UTC)
        published_at = _market_state_timestamp(payload.get("published_at"), "published_at").astimezone(UTC)
        if self.last_source_ts is not None and source_ts <= self.last_source_ts:
            raise ValueError("market_state_source_watermark_not_advancing")
        if self.last_published_at is not None and published_at <= self.last_published_at:
            raise ValueError("market_state_publication_timestamp_not_advancing")
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if len(raw.encode("utf-8")) > MAX_BYTES:
            raise ValueError("market_state_snapshot_size")
        now = datetime.now(UTC)
        tx_started = False
        try:
            self.connection.execute("BEGIN TRANSACTION")
            tx_started = True
            self.connection.execute("DELETE FROM market_state_snapshot_slot")
            self.connection.execute("INSERT INTO market_state_snapshot_slot VALUES (1, ?)", [raw])
            read_market_state_snapshot(
                self.connection,
                max_age_seconds=max_age_seconds,
                now=now,
            )
            self.connection.execute("COMMIT")
        except BaseException:
            if tx_started:
                _safe_rollback(self.connection)
            raise
        self.last_source_ts = source_ts
        self.last_published_at = published_at
        logger.debug(
            "Published Quack market-state snapshot source_ts=%s published_at=%s",
            source_ts.isoformat(),
            published_at.isoformat(),
        )

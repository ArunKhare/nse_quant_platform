"""Opt-in dedicated Quack boundary. Never import from runner entry points yet."""

from __future__ import annotations

import json
import os
import re
import secrets
import threading
from datetime import datetime, timedelta
from typing import Any, Literal

from nse_quant.market_data.market_snapshot_service import MAX_BYTES, READ_SQL, read_snapshot

GOLD_FEATURE_READ_SQL = "SELECT payload FROM gold_feature_snapshot_slot WHERE slot = 1"
RESEARCH_GOLD_READ_SQL = "SELECT payload FROM research_gold_option_chain_slot WHERE slot = 1"
RESEARCH_BLACK76_READ_SQL = "SELECT payload FROM research_black76_surface_slot WHERE slot = 1"


class SnapshotPublisher:
    """One process/thread owns connection and serializes publish/start/stop calls."""

    def __init__(self, connection: Any) -> None:
        self.connection = connection
        self.pid = os.getpid()
        self.thread_id = threading.get_ident()
        self.last_capture: datetime | None = None

    def _owned(self) -> None:
        if os.getpid() != self.pid:
            raise RuntimeError("publisher_process_mismatch")
        if threading.get_ident() != self.thread_id:
            raise RuntimeError("publisher_thread_mismatch")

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
        raw = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if len(raw.encode()) > MAX_BYTES:
            raise ValueError("snapshot_size")
        captured = datetime.fromisoformat(snapshot["captured_at"])
        if captured.utcoffset() is None or (self.last_capture is not None and captured <= self.last_capture):
            raise ValueError("capture_not_strictly_advancing")
        self.connection.execute("BEGIN TRANSACTION")
        try:
            self.connection.execute("DELETE FROM market_snapshot_slot")
            self.connection.execute("INSERT INTO market_snapshot_slot VALUES (1, ?)", [raw])
            read_snapshot(
                self.connection, underlying=underlying, expected_tokens=expected_tokens, as_of=as_of, max_age=max_age
            )
            self.connection.execute("COMMIT")
        except BaseException:
            self.connection.execute("ROLLBACK")
            raise
        self.last_capture = captured


def serve(
    connection: Any,
    *,
    port: int,
    memory_limit: str = "512MB",
    threads: int = 2,
    service: Literal[
        "market_snapshot", "gold_feature_snapshot", "research_gold_option_chain",
        "research_black76_surface"
    ] = "market_snapshot",
) -> tuple[str, str]:
    """Serve one allowlisted in-memory snapshot slot over loopback Quack."""
    if service not in {
        "market_snapshot",
        "gold_feature_snapshot",
        "research_gold_option_chain",
        "research_black76_surface",
    }:
        raise ValueError("unsupported_quack_service")
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("invalid_loopback_port")
    if not isinstance(memory_limit, str) or re.fullmatch(r"[1-9][0-9]*(?:MB|GB)", memory_limit) is None:
        raise ValueError("invalid_memory_limit")
    if type(threads) is not int or not 1 <= threads <= 32:
        raise ValueError("invalid_thread_limit")
    connection.execute(f"SET memory_limit = '{memory_limit}'")
    connection.execute(f"SET threads = {threads}")
    connection.execute("LOAD httpfs")
    connection.execute("LOAD quack")
    authorized_sql = {
        "market_snapshot": READ_SQL,
        "gold_feature_snapshot": GOLD_FEATURE_READ_SQL,
        "research_gold_option_chain": RESEARCH_GOLD_READ_SQL,
        "research_black76_surface": RESEARCH_BLACK76_READ_SQL,
    }[service]
    query = authorized_sql.replace("'", "''")
    connection.execute(f"CREATE MACRO market_snapshot_authorize(sid, query) AS (query = '{query}')")
    connection.execute("SET GLOBAL quack_authorization_function='market_snapshot_authorize'")
    uri, token = f"quack:127.0.0.1:{port}", secrets.token_urlsafe(32)
    connection.execute("CALL quack_serve(?, token => ?)", [uri, token]).fetchall()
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
        if os.getpid() != self._pid:
            raise RuntimeError("quack_reader_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError("quack_reader_thread_mismatch")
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
    if (
        re.fullmatch(r"quack:127\.0\.0\.1:[0-9]{4,5}", uri) is None
        or not 1024 <= int(uri.rsplit(":", 1)[1]) <= 65535
        or re.fullmatch(r"[A-Za-z0-9_-]{43}", token) is None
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

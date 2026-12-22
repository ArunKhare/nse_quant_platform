"""Shared cryptographic, clock, DuckDB catalog, and Quack helpers for Gold modules."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.json_codec import canonical_hash_bytes

logger = logging.getLogger(__name__)
_HEX64_RE = re.compile(r"^[a-f0-9]{64}\Z")
_HEX40_RE = re.compile(r"^[a-f0-9]{40}\Z")


def is_sha256_hex(value: object) -> bool:
    return type(value) is str and _HEX64_RE.fullmatch(value) is not None


def is_git_sha1(value: object) -> bool:
    return type(value) is str and _HEX40_RE.fullmatch(value) is not None


def sha256_hex(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical_bytes(value: object, *, ensure_ascii: bool = False) -> bytes:
    """Exact stdlib canonical JSON bytes; callers must preserve their contract's ensure_ascii."""
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=ensure_ascii)


def strict_json_loads(raw: str, *, error_prefix: str = "") -> Any:
    """Parse JSON while rejecting duplicate keys and non-finite constants."""

    def _pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"{error_prefix}DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def _invalid(_value: str) -> Any:
        raise ValueError(f"{error_prefix}NONFINITE_JSON")

    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_invalid)


def require_aware_utc(value: object, *, error_type: type[Exception], code: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError as exc:
            raise error_type(code) from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise error_type(code)
    return value.astimezone(UTC)


def qualify_table(conn: Any, schema: str, table: str) -> str:
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None or not isinstance(row[0], str) or not row[0]:
        raise RuntimeError("CATALOG_UNAVAILABLE")
    return ".".join('"' + part.replace('"', '""') + '"' for part in (row[0], schema, table))


def require_file_backed_connection(
    conn: Any,
    *,
    readonly: bool | None = None,
    error_type: type[Exception] = ValueError,
    missing_code: str = "FILE_BACKED_DATABASE_REQUIRED",
    role_code: str = "DATABASE_READONLY_ROLE_MISMATCH",
) -> str:
    rows = conn.execute(
        "SELECT path, readonly FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchall()
    if len(rows) != 1 or not rows[0][0]:
        raise error_type(missing_code)
    if readonly is not None and rows[0][1] is not readonly:
        raise error_type(role_code)
    return str(rows[0][0])


class SingleSlotQuackPublisher:
    """Base class for process/thread-owned disposable Quack single-slot publishers."""

    def __init__(self, connection: Any, *, table_name: str, read_sql: str, role: str) -> None:
        self._connection = connection
        self._table_name = table_name
        self._read_sql = read_sql
        self._role = role
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError(f"{self._role}_publisher_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError(f"{self._role}_publisher_thread_mismatch")

    def initialize(self) -> None:
        self._owned()
        self._connection.execute(
            f"CREATE TABLE {self._table_name} (slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )

    def _write_slot(self, payload: str, *, readback_error: str) -> None:
        self._owned()
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._connection.execute(f"DELETE FROM {self._table_name}")
            self._connection.execute(f"INSERT INTO {self._table_name} VALUES (1, ?)", [payload])
            rows = self._connection.execute(self._read_sql).fetchmany(2)
            if len(rows) != 1 or rows[0][0] != payload:
                raise ValueError(readback_error)
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        logger.info("Published Quack slot role=%s bytes=%d", self._role, len(payload))

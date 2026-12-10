"""Neutral validation and audit-metadata helpers shared by retained Bronze adapters.

This module contains no daily-RV or other analytics pipeline. Callers supply their
own codec rejection type so existing fail-closed error contracts remain stable.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def name(conn: Any, schema: str, table: str, *, rejected: type[Exception]) -> str:
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None:
        raise rejected("CATALOG_UNAVAILABLE")
    return ".".join('"' + str(x).replace('"', '""') + '"' for x in (row[0], schema, table))


def _clock(value: Any, *, rejected: type[Exception]) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise rejected("AWARE_IMPORT_CLOCK_REQUIRED")
    return value.astimezone(UTC).isoformat()


def _json(value: object, *, rejected: type[Exception]) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        default=lambda item: _clock(item, rejected=rejected),
    ).encode()


def _readonly(conn: Any, *, rejected: type[Exception]) -> None:
    if conn.execute(
        "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchall() != [(True,)]:
        raise rejected("READONLY_SOURCE_REQUIRED")


def _paths(conn: Any) -> set[Path]:
    return {Path(row[2]).resolve() for row in conn.execute("PRAGMA database_list").fetchall() if row[2]}


def _separate(source: Any, target: Any, *, rejected: type[Exception]) -> None:
    source_paths = _paths(source)
    target_paths = _paths(target)
    if not target_paths:
        raise rejected("FILE_BACKED_TARGET_REQUIRED")
    if source is target or any(
        left == right or left.samefile(right)
        for left in source_paths
        for right in target_paths
    ):
        raise rejected("SEPARATE_TARGET_REQUIRED")


def _metadata(
    conn: Any,
    sql: str,
    args: list[object],
    maximum: int,
    *,
    rejected: type[Exception],
) -> list[Any]:
    rows = conn.execute(sql, args).fetchmany(maximum + 1)
    if len(rows) > maximum or len(_json(rows, rejected=rejected)) > 32768:
        raise rejected("RECORDING_METADATA_BOUND")
    return rows


def _actor(value: object) -> bool:
    return (
        type(value) is str
        and 1 <= len(value) <= 128
        and value == value.strip()
        and all(ord(char) >= 32 for char in value)
    )


def _revision(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{40}", value) is not None

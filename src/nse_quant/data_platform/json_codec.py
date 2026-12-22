"""Shared JSON codec with explicit serialization and hash-compatibility contracts.

Fast JSON encoding/decoding is provided by orjson. Hash bytes intentionally use
stdlib json.dumps semantics so existing SHA-256 lineage identities do not change.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from typing import Any

import orjson

JSONDecodeError = orjson.JSONDecodeError


def _assert_finite(obj: Any) -> None:
    if isinstance(obj, float) and not math.isfinite(obj):
        raise ValueError("Out of range float values are not JSON compliant")
    if isinstance(obj, dict):
        for v in obj.values():
            _assert_finite(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _assert_finite(v)


def loads(data: str | bytes | bytearray | memoryview) -> Any:
    """Decode UTF-8 JSON with orjson; memoryviews are copied to supported bytes."""
    if isinstance(data, memoryview):
        data = data.tobytes()
    return orjson.loads(data)


def dumps_bytes(
    obj: Any,
    *,
    sort_keys: bool = False,
    default: Callable[[Any], Any] | None = None,
    allow_nan: bool = True,
    indent_2: bool = False,
    append_newline: bool = False,
    non_str_keys: bool = False,
) -> bytes:
    """Encode JSON to UTF-8 bytes for IPC, stream, log, and BLOB paths.

    Dict keys must be strings unless non_str_keys=True. Callers that need
    stdlib key coercion or hash-stable canonical bytes must use
    canonical_hash_bytes instead.
    """
    if not allow_nan:
        _assert_finite(obj)
    option = 0
    if sort_keys:
        option |= orjson.OPT_SORT_KEYS
    if indent_2:
        option |= orjson.OPT_INDENT_2
    if append_newline:
        option |= orjson.OPT_APPEND_NEWLINE
    if non_str_keys:
        option |= orjson.OPT_NON_STR_KEYS
    return orjson.dumps(obj, default=default, option=option)


def dumps_str(
    obj: Any,
    *,
    sort_keys: bool = False,
    default: Callable[[Any], Any] | None = None,
    allow_nan: bool = True,
    indent_2: bool = False,
    append_newline: bool = False,
    non_str_keys: bool = False,
) -> str:
    """Encode JSON to a UTF-8 string for VARCHAR and text interfaces."""
    return dumps_bytes(
        obj,
        sort_keys=sort_keys,
        default=default,
        allow_nan=allow_nan,
        indent_2=indent_2,
        append_newline=append_newline,
        non_str_keys=non_str_keys,
    ).decode("utf-8")


def canonical_hash_bytes(
    obj: Any,
    *,
    sort_keys: bool = True,
    ensure_ascii: bool = True,
    default: Callable[[Any], Any] | None = None,
) -> bytes:
    """Return compact stdlib JSON bytes for SHA-256 lineage compatibility.

    This deliberately does not use orjson: float formatting, Unicode escaping,
    non-string key coercion and other stdlib semantics are part of existing hash
    contracts. Set ensure_ascii=False only for contracts that already used it.
    """
    return json.dumps(
        obj,
        sort_keys=sort_keys,
        separators=(",", ":"),
        ensure_ascii=ensure_ascii,
        allow_nan=False,
        default=default,
    ).encode("utf-8")


def canonical_hash_str(
    obj: Any,
    *,
    sort_keys: bool = True,
    ensure_ascii: bool = True,
    default: Callable[[Any], Any] | None = None,
) -> str:
    """Return compact stdlib JSON text for SHA-256 lineage compatibility."""
    return canonical_hash_bytes(
        obj,
        sort_keys=sort_keys,
        ensure_ascii=ensure_ascii,
        default=default,
    ).decode("utf-8")


def dumps_str_legacy(
    obj: Any,
    *,
    separators: tuple[str, str] | None = None,
    indent: int | None = None,
) -> str:
    """Encode with stdlib default=str semantics for legacy text boundaries.

    Keep this explicit for persisted interfaces whose datetime/date/Decimal
    representation or non-string-key coercion is already part of the contract.
    New interfaces should prefer dumps_str and typed, deliberate encoders.
    """
    return json.dumps(obj, default=str, separators=separators, indent=indent)

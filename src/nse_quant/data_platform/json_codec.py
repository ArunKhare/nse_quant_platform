"""Shared JSON codec with explicit serialization and hash-compatibility contracts.

Fast JSON encoding/decoding is provided by orjson. Hash bytes intentionally use
stdlib json.dumps semantics so existing SHA-256 lineage identities do not change.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from collections.abc import Callable
from typing import Any

import orjson

JSONDecodeError = orjson.JSONDecodeError
_HEX_CHARS = frozenset("0123456789abcdef")


def sha256_hex(raw: bytes) -> str:
    """Return lowercase 64-character SHA-256 hex digest for raw bytes."""
    return hashlib.sha256(raw).hexdigest()


def is_sha256_hex(value: object) -> bool:
    """Return True iff value is a strict lowercase 64-character SHA-256 hex string."""
    return type(value) is str and len(value) == 64 and all(ch in _HEX_CHARS for ch in value)


def _assert_finite(obj: Any) -> None:
    if isinstance(obj, float) and not math.isfinite(obj):
        raise ValueError("Out of range float values are not JSON compliant")
    if isinstance(obj, dict):
        for v in obj.values():
            _assert_finite(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _assert_finite(v)


def loads(
    data: str | bytes | bytearray | memoryview,
    *,
    object_pairs_hook: Callable[[list[tuple[str, Any]]], Any] | None = None,
    parse_constant: Callable[[str], Any] | None = None,
) -> Any:
    """Decode UTF-8 JSON; use stdlib hooks when strict parsing callbacks are supplied."""
    if isinstance(data, memoryview):
        data = data.tobytes()
    if object_pairs_hook is not None or parse_constant is not None:
        return json.loads(
            data,
            object_pairs_hook=object_pairs_hook,
            parse_constant=parse_constant,
        )
    return orjson.loads(data)


def _reject_duplicate_pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"Duplicate JSON object key: {key!r}")
        result[key] = value
    return result


def _reject_nonfinite_constant(value: str) -> Any:
    raise ValueError(f"Non-finite JSON constant not allowed: {value!r}")


def loads_strict_object(
    raw: bytes,
    *,
    max_bytes: int | None = None,
    require_canonical: bool = False,
    ensure_ascii: bool = True,
) -> dict[str, Any]:
    """Strictly parse a UTF-8 JSON object, rejecting duplicate keys and NaN/Infinity."""
    if type(raw) is not bytes or len(raw) == 0:
        raise ValueError("JSON payload must be non-empty bytes")
    if max_bytes is not None and len(raw) > max_bytes:
        raise ValueError(f"JSON payload exceeds max_bytes={max_bytes}")
    value = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_reject_duplicate_pairs,
        parse_constant=_reject_nonfinite_constant,
    )
    if not isinstance(value, dict):
        raise ValueError("JSON payload must decode to an object")
    if require_canonical and canonical_hash_bytes(value, ensure_ascii=ensure_ascii) != raw:
        raise ValueError("JSON payload is not in canonical byte form")
    return value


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


def canonical_utf8_bytes(
    obj: Any,
    *,
    default: Callable[[Any], Any] | None = None,
) -> bytes:
    """Return compact stdlib UTF-8 JSON bytes (ensure_ascii=False) for Medallion contracts."""
    return canonical_hash_bytes(
        obj,
        sort_keys=True,
        ensure_ascii=False,
        default=default,
    )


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


def sha256_canonical(
    obj: Any,
    *,
    ensure_ascii: bool = False,
    default: Callable[[Any], Any] | None = None,
) -> str:
    """Return lowercase SHA-256 hex digest of canonical stdlib JSON bytes."""
    return sha256_hex(
        canonical_hash_bytes(
            obj,
            sort_keys=True,
            ensure_ascii=ensure_ascii,
            default=default,
        )
    )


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


def dumps_pretty(
    obj: Any,
    *,
    sort_keys: bool = True,
    indent: int | None = 2,
    default: Any = None,
    allow_nan: bool = True,
) -> str:
    """Render stdlib-compatible reports; indent=None keeps single-line spacing."""
    return json.dumps(
        obj,
        indent=indent,
        sort_keys=sort_keys,
        default=default,
        allow_nan=allow_nan,
    )


def sha256_file(path: str | os.PathLike[str], *, chunk_size: int = 1024 * 1024) -> str:
    """Stream-hash a file on disk using SHA-256 without loading it into memory."""
    with open(path, "rb") as fh:
        if hasattr(hashlib, "file_digest"):
            return hashlib.file_digest(fh, "sha256").hexdigest()
        h = hashlib.sha256()
        while chunk := fh.read(chunk_size):
            h.update(chunk)
        return h.hexdigest()

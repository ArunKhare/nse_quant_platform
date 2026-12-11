"""Shared integrity primitives for archived research-publication readers.

This module deliberately has no dependency on legacy Gold bundles or publication
writers. It supports exact replay of retained window-publication receipts only.
"""

from __future__ import annotations

import hashlib
from typing import Any

from nse_quant.data_platform import legacy_market_silver_store as foundation
from nse_quant.data_platform.quote_publication_reader import (
    _canonical,
    _instant,
    _lifecycle,
)

CLOCK = "PLATFORM_RECORD_CLOCK_NOT_PROVIDER_OR_ECONOMIC_VALIDITY"
name = foundation.name


def _hash(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _identifier(value: object) -> bool:
    return (
        type(value) is str
        and 1 <= len(value.encode()) <= 128
        and value == value.strip()
        and all(ord(c) >= 32 for c in value)
    )


def _text(column: str, bound: int = 128) -> str:
    # Only internal constant identifiers are passed to this helper.
    return f"CASE WHEN octet_length(encode({column}))<={bound} THEN {column} END"

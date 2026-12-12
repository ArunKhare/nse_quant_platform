"""Replay-only primitives for archived legacy research-publication receipts.

No dependency on legacy Gold bundles, publication writers, or current source
availability. These helpers establish deterministic policy replay only.
"""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform import legacy_market_silver_store as foundation
from nse_quant.data_platform.quote_publication_reader import _canonical

VERSION = "legacy-price-research-publication@1"
POLICY = "legacy-price-research-only-policy@1"
PURPOSE = "RESEARCH_ONLY"
CLOCK = "PLATFORM_RECORD_CLOCK_NOT_PROVIDER_OR_ECONOMIC_VALIDITY"
name = foundation.name


def _instant(value: object) -> str:
    """Normalize an aware timestamp to the canonical UTC ISO-8601 form."""
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("AWARE_PUBLICATION_CLOCK_REQUIRED")
    return value.astimezone(UTC).isoformat()


def canonical_bytes(value: object) -> bytes:
    return _canonical(value).encode()


def sha_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def pin(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _hash(value: object) -> str:
    return sha_bytes(canonical_bytes(value))


def scope_id(gold_build_id: str) -> str:
    if not pin(gold_build_id):
        raise ValueError("EXACT_PUBLICATION_GOLD_BUILD_REQUIRED")
    return _hash([VERSION, gold_build_id])


def publication_id(gold_build_id: str, bundle_id: str) -> str:
    if not pin(bundle_id):
        raise ValueError("EXACT_PUBLICATION_BUNDLE_REQUIRED")
    return _hash([VERSION, POLICY, scope_id(gold_build_id), bundle_id, PURPOSE])


def _identifier(value: object) -> bool:
    return (
        type(value) is str
        and 1 <= len(value.encode()) <= 128
        and value == value.strip()
        and all(ord(c) >= 32 for c in value)
    )


def _text(column: str, bound: int = 128) -> str:
    return f"CASE WHEN octet_length(encode({column}))<={bound} THEN {column} END"


def publication_source_unavailable() -> None:
    """Fail closed: the v1 source writer requires a retired/missing Gold bundle."""
    raise ValueError("LEGACY_RESEARCH_PUBLICATION_SOURCE_UNAVAILABLE")


def revalidate_legacy_research_publication(*_args: Any, **_kwargs: Any) -> None:
    publication_source_unavailable()

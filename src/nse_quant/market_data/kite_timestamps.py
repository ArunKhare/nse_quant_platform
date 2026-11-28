"""Timestamp normalization for Kite REST and WebSocket observations."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from nse_quant.core.constants import IST


def normalize_kite_timestamp(
    value: Any,
    *,
    field: str,
    source_label: str = "Kite",
) -> datetime | None:
    """Interpret naive Kite wall-clock timestamps as Asia/Kolkata and return UTC."""
    if value is None:
        return None

    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"Invalid {source_label} timestamp for {field}: {value!r}") from exc
    else:
        raise ValueError(
            f"Unsupported {source_label} timestamp type for {field}: {type(value).__name__}"
        )

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=IST)

    return parsed.astimezone(UTC)


def normalize_kite_rest_timestamp(
    value: Any,
    *,
    field: str,
) -> datetime | None:
    """Backward-compatible REST timestamp normalization entry point."""
    return normalize_kite_timestamp(value, field=field, source_label="Kite REST")

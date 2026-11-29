"""Read and validate the published market-state input for paper consumers."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

from nse_quant.market_data.market_state_publication import read_latest_market_state_snapshot


def read_published_market_state_payload(
    *,
    market_state_root: Path,
    max_age_seconds: float,
    quack_session: Any | None = None,
    quack_max_age_seconds: float | None = None,
) -> dict[str, Any]:
    """Read the immutable file snapshot and, when configured, require exact Quack parity.

    The file snapshot remains the local lineage pointer. Quack-enabled consumers
    must obtain the same snapshot identity from the authenticated service; service
    errors and mismatches propagate without falling back to the file payload.
    """
    if quack_session is not None and (
        isinstance(quack_max_age_seconds, bool)
        or not isinstance(quack_max_age_seconds, (int, float))
        or not math.isfinite(quack_max_age_seconds)
        or quack_max_age_seconds <= 0
    ):
        raise ValueError("quack_max_age_seconds must be finite and positive when Quack is enabled")

    file_payload = read_latest_market_state_snapshot(
        market_state_root,
        max_age_seconds=max_age_seconds,
    )
    if quack_session is None:
        return file_payload

    from nse_quant.market_data.quack_snapshot_boundary import (
        read_market_state_snapshot,
        require_exact_market_state_snapshot,
    )

    quack_payload = read_market_state_snapshot(
        quack_session,
        max_age_seconds=quack_max_age_seconds,
    )
    return require_exact_market_state_snapshot(quack_payload, file_payload)

"""Actual native Gold observation consumer for refusal-evidence v2."""

from __future__ import annotations

from typing import Any

from nse_quant.data_platform import native_window_refusal_v2 as kernel
from nse_quant.data_platform.medallion_return_windows_observation import (
    observe_return_windows_gold,
)


def evaluate_window_refusal_v2(
    gold: Any | None,
    *,
    request: kernel.common.RefusalRequest,
    actor_id: str,
) -> bytes:
    """Observe the pinned Gold build twice; early safety gates never touch Gold.

    A missing Gold connection is represented as an explicit unobserved refusal.
    Operational read failures propagate and must fail the audited job; they are
    never converted into a synthetic domain refusal.
    """
    doc = kernel.common.request_document(request)
    if not kernel.common.admission_may_be_observed(request) or gold is None:
        return kernel.make_window_refusal_v2_entry(request)

    if (
        type(actor_id) is not str
        or not 1 <= len(actor_id.encode()) <= 128
        or actor_id != actor_id.strip()
        or any(ord(char) < 32 for char in actor_id)
    ):
        raise kernel.Rejected("EXPLICIT_WINDOW_REFUSAL_V2_ACTOR_REQUIRED")

    build_id = doc["publication_id"]
    first = observe_return_windows_gold(
        gold,
        build_id=build_id,
        actor_id=actor_id,
        code_revision=request.reviewed_code_revision,
    )
    second = observe_return_windows_gold(
        gold,
        build_id=build_id,
        actor_id=actor_id,
        code_revision=request.reviewed_code_revision,
    )
    raw = kernel.make_window_refusal_v2_entry(
        request, observation_recordings=(first, second)
    )
    decision_id = kernel.sha(raw)
    replayed = kernel.replay_window_refusal_v2_entry(
        raw, expected_decision_id=decision_id
    )
    if (
        replayed["frozen_input"]["request"] != doc
        or replayed["frozen_input"]["runtime"] != kernel.runtime_context()
    ):
        raise kernel.Rejected("WINDOW_REFUSAL_V2_REQUEST_OR_RUNTIME_CHANGED")
    return raw

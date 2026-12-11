"""Versioned refusal-only evidence over native Medallion Gold observations.

This codec is deliberately isolated from the v1 refusal consumer and store.
It does not publish Gold, admit a strategy, or authorize a decision.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform import native_refusal_decision as common
from nse_quant.data_platform import native_strategy_requirements as requirements
from nse_quant.data_platform.medallion_return_windows_observation import (
    replay_return_windows_gold_observation,
)

VERSION = "native-window-prestrategy-refusal@2"
MAX_BYTES = 300 * 1024 * 1024
MAX_OBSERVATION_BYTES = 72 * 1024 * 1024
STAGES = (
    "kill_switch",
    "safety_boundary",
    "native_gold_observation",
    "native_inputs",
    "strategy",
    "portfolio_risk",
    "execution",
)
DEFINITION = (
    VERSION,
    requirements.VERSION,
    requirements.DEFINITION_SHA256,
    "reuse v1 typed request and early safety ordering without importing v1 refusal",
    "publication_id pins native Gold build_id; expected evidence fingerprint pins complete observation SHA-256",
    "two separately recorded native Gold observations; exact complete observation bytes must match",
    "early kill-switch and safety gates run before observation bytes are accepted",
    "refusal-only; strategy, portfolio risk and execution are never run",
    "exact v2 frozen replay; no current-source/authenticity/availability/economic-validity claim",
    MAX_BYTES,
    MAX_OBSERVATION_BYTES,
)
Rejected = common.NativeDecisionRejected
canonical = common.canonical
sha = common.sha
pin = common.pin


def runtime_context() -> dict[str, object]:
    """Local code/runtime pins; not an authenticated build or source attestation."""
    root = Path(__file__).parent
    observation = root / "medallion_return_windows_observation.py"
    return {
        "profile": VERSION,
        "definition_sha256": sha(canonical(DEFINITION)),
        "native_context": common.runtime_context(),
        "source_sha256": {
            "native_window_refusal_v2.py": common._source_sha(Path(__file__)),
            "native_window_refusal_v2_service.py": common._source_sha(
                root / "native_window_refusal_v2_service.py"
            ),
            "native_window_refusal_v2_store.py": common._source_sha(
                root / "native_window_refusal_v2_store.py"
            ),
            "medallion_return_windows_observation.py": common._source_sha(observation),
        },
    }


def _request(doc: object) -> common.RefusalRequest:
    if type(doc) is not dict or set(doc) != set(common.RefusalRequest.__dataclass_fields__):
        raise Rejected("WINDOW_REFUSAL_V2_REQUEST_SCHEMA")
    try:
        value = common.RefusalRequest(
            **dict(
                doc,
                knowledge_cutoff=datetime.fromisoformat(doc["knowledge_cutoff"]),
                economic_at=datetime.fromisoformat(doc["economic_at"]),
            )
        )
    except (ValueError, TypeError, KeyError, OverflowError):
        raise Rejected("WINDOW_REFUSAL_V2_REQUEST_MALFORMED") from None
    if common.request_document(value) != doc:
        raise Rejected("WINDOW_REFUSAL_V2_CANONICAL_REQUEST_REQUIRED")
    return value


def _validated_observation(raw: bytes) -> tuple[dict[str, Any], bytes]:
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_OBSERVATION_BYTES:
        raise Rejected("WINDOW_REFUSAL_V2_OBSERVATION_BYTE_BOUND")
    try:
        outer = json.loads(raw)
        recording_id = outer["recording_id"]
        if type(recording_id) is not str:
            raise ValueError
        value = replay_return_windows_gold_observation(
            raw, expected_recording_id=recording_id
        )
        complete = bytes.fromhex(value["observation_bytes_hex"])
    except (KeyError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        raise Rejected("WINDOW_REFUSAL_V2_NATIVE_OBSERVATION_INVALID") from None
    return value, complete


def _evaluate(frozen: dict[str, Any]) -> dict[str, object]:
    required = {"version", "request", "runtime", "observation_recordings_hex"}
    if type(frozen) is not dict or set(frozen) != required:
        raise Rejected("WINDOW_REFUSAL_V2_FROZEN_SCHEMA")
    if frozen["version"] != VERSION or frozen["runtime"] != runtime_context():
        raise Rejected("WINDOW_REFUSAL_V2_RUNTIME_DRIFT")
    request = _request(frozen["request"])
    doc = common.request_document(request)
    parts = frozen["observation_recordings_hex"]
    if (
        type(parts) is not list
        or len(parts) not in (0, 2)
        or any(
            type(part) is not str
            or not part
            or len(part) > MAX_OBSERVATION_BYTES * 2
            or len(part) % 2
            or any(char not in "0123456789abcdef" for char in part)
            for part in parts
        )
    ):
        raise Rejected("WINDOW_REFUSAL_V2_TWO_OBSERVATION_BOUND")
    early = common._early(doc)
    observed = False
    observation_sha256: str | None = None
    if early is not None:
        if parts:
            raise Rejected("WINDOW_REFUSAL_V2_EARLY_GATE_MUST_NOT_OBSERVE_GOLD")
        failed_stage, reasons = early
    elif not parts:
        failed_stage, reasons = "native_gold_observation", (
            "NATIVE_GOLD_OBSERVATION_NOT_OBSERVED",
        )
    else:
        first, first_bytes = _validated_observation(bytes.fromhex(parts[0]))
        second, second_bytes = _validated_observation(bytes.fromhex(parts[1]))
        if first_bytes != second_bytes:
            failed_stage, reasons = "native_gold_observation", (
                "NATIVE_GOLD_FULL_OBSERVATION_DRIFT",
            )
        elif (
            first["build_id"] != doc["publication_id"]
            or first["observation_sha256"]
            != doc["expected_publication_evidence_fingerprint"]
            or second["build_id"] != first["build_id"]
            or second["observation_sha256"] != first["observation_sha256"]
        ):
            failed_stage, reasons = "native_gold_observation", (
                "NATIVE_GOLD_OBSERVATION_PIN_MISMATCH",
            )
        else:
            failed_stage, reasons = "native_gold_observation", (
                "NATIVE_GOLD_OBSERVATION_NOT_DECISION_ELIGIBLE",
            )
        observed = True
        observation_sha256 = first["observation_sha256"]
    stopped = STAGES.index(failed_stage)
    return {
        "status": "REFUSED_PRE_STRATEGY",
        "failed_stage": failed_stage,
        "reason_codes": list(reasons),
        "stage_trace": [
            {
                "stage": stage,
                "status": "PASSED" if index < stopped else
                "BLOCKED" if index == stopped else "NOT_RUN",
            }
            for index, stage in enumerate(STAGES)
        ],
        "native_gold_observation_version": "medallion-return-windows-observation@1",
        "native_gold_observation_sha256": observation_sha256,
        "native_gold_observation_recordings_count": len(parts),
        "native_gold_observation_observed": observed,
        "strategy_evaluated": False,
        "portfolio_risk_evaluated": False,
        "execution_attempted": False,
        "order_emitted": False,
        "decision_eligibility_asserted": False,
        "source_authenticity_asserted": False,
        "availability_verified": False,
        "economic_validity_verified": False,
        "authoritative_market_coverage_verified": False,
        "complete_strategy_replay_asserted": False,
        "complete_original_prestrategy_refusal_replay_supported": True,
    }


def make_window_refusal_v2_entry(
    request: common.RefusalRequest, *, observation_recordings: tuple[bytes, ...] = ()
) -> bytes:
    """Encode only actual native observation recordings; early gates take precedence."""
    if (
        type(observation_recordings) is not tuple
        or len(observation_recordings) not in (0, 2)
        or any(type(item) is not bytes for item in observation_recordings)
    ):
        raise Rejected("WINDOW_REFUSAL_V2_EXACT_TWO_OBSERVATIONS_REQUIRED")
    doc = common.request_document(request)
    if common._early(doc) is not None and observation_recordings:
        raise Rejected("WINDOW_REFUSAL_V2_EARLY_GATE_MUST_NOT_OBSERVE_GOLD")
    frozen = {
        "version": VERSION,
        "request": doc,
        "runtime": runtime_context(),
        "observation_recordings_hex": [item.hex() for item in observation_recordings],
    }
    raw = canonical(
        {"version": VERSION, "frozen_input": frozen, "result": _evaluate(frozen)}
    )
    if len(raw) > MAX_BYTES:
        raise Rejected("WINDOW_REFUSAL_V2_ENTRY_BYTE_BOUND")
    return raw


def replay_window_refusal_v2_entry(
    raw: bytes, *, expected_decision_id: str
) -> dict[str, Any]:
    """Replay exact v2 bytes; no live source or strategy evaluation."""
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_BYTES:
        raise Rejected("WINDOW_REFUSAL_V2_ENTRY_BYTE_BOUND")
    if not pin(expected_decision_id) or sha(raw) != expected_decision_id:
        raise Rejected("WINDOW_REFUSAL_V2_ENTRY_PIN_MISMATCH")
    try:
        def unique_pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
            result: dict[str, Any] = {}
            for key, item in items:
                if key in result:
                    raise ValueError("duplicate JSON key")
                result[key] = item
            return result

        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
        if type(value) is not dict or canonical(value) != raw:
            raise ValueError("noncanonical JSON")
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
        raise Rejected("WINDOW_REFUSAL_V2_MALFORMED_OR_NONCANONICAL") from None
    if (
        set(value) != {"version", "frozen_input", "result"}
        or value["version"] != VERSION
        or type(value["frozen_input"]) is not dict
    ):
        raise Rejected("WINDOW_REFUSAL_V2_ENTRY_SCHEMA")
    rebuilt = {
        "version": VERSION,
        "frozen_input": value["frozen_input"],
        "result": _evaluate(value["frozen_input"]),
    }
    if canonical(rebuilt) != raw:
        raise Rejected("WINDOW_REFUSAL_V2_COMPLETE_REPLAY_MISMATCH")
    return value

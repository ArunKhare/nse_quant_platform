"""Semantic contract validation for requirement-candidate field mappings.

Validates that the mapped fields actually satisfy each requirement's semantic
contract (e.g., iv_rank_and_history needs nullable IV rank + observation count
+ cold-start policy), without granting eligibility or enabling live trading.
Addresses the "semantic contract validation" sub-gap of gate 6 from
docs/CURRENT_NATIVE_STATUS.md.
"""

from __future__ import annotations

import math
from typing import Any


def _is_finite_number(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(float(value))


def _is_nonneg_int(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value >= 0


SEMANTIC_CONTRACTS: dict[str, dict[str, Any]] = {
    "iv_rank_and_history": dict(
        required_fields=("iv_rank", "observation_count", "cold_start_policy"),
        validators=dict(
            iv_rank=lambda v: v is None or _is_finite_number(v),
            observation_count=_is_nonneg_int,
            cold_start_policy=lambda v: v in ("reject", "warn", "allow"),
        ),
    ),
    "iv_rv_spread": dict(
        required_fields=("iv_rv_spread",),
        validators=dict(
            iv_rv_spread=_is_finite_number,
        ),
    ),
    "expected_move": dict(
        required_fields=("expected_move_points",),
        validators=dict(
            expected_move_points=lambda v: _is_finite_number(v) and float(v) > 0,
        ),
    ),
    "candidate_liquidity": dict(
        required_fields=("oi", "volume", "spread"),
        validators=dict(
            oi=_is_nonneg_int,
            volume=_is_nonneg_int,
            spread=lambda v: _is_finite_number(v) and float(v) >= 0,
        ),
    ),
}


def validate_semantic_contracts(
    *,
    candidate: dict[str, Any],
) -> dict[str, Any]:
    """Validate that mapped fields satisfy each requirement's semantic contract."""
    if type(candidate) is not dict:
        return dict(
            valid=False,
            reason="CANDIDATE_OBJECT_REQUIRED",
            violations={name: ["CANDIDATE_OBJECT_REQUIRED"] for name in SEMANTIC_CONTRACTS},
        )

    violations: dict[str, list[str]] = {}
    for name, contract in SEMANTIC_CONTRACTS.items():
        issues: list[str] = []
        for field in contract["required_fields"]:
            if field not in candidate:
                issues.append(f"MISSING_FIELD:{field}")
                continue
            validator = contract["validators"].get(field)
            if validator is not None and not validator(candidate[field]):
                issues.append(f"INVALID_VALUE:{field}")
        if issues:
            violations[name] = issues

    valid = not violations
    return dict(
        valid=valid,
        reason="ALL_SEMANTIC_CONTRACTS_SATISFIED" if valid else "SEMANTIC_CONTRACT_VIOLATIONS",
        violations=violations,
    )

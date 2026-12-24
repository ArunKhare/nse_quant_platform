"""Versioned decision-eligibility assertion contract.

Eligibility is an artifact assertion backed by an independently configured
policy. A payload cannot define or register the policy that authorizes it.
Historical contract versions retain their original semantics permanently.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from nse_quant.data_platform.json_codec import is_sha256_hex

_EVIDENCE_KEYS = frozenset({"gate_id", "evidence_id", "sha256", "verified_at", "verifier_id"})


class EligibilityRejected(ValueError):
    """An eligibility assertion is unsupported or lacks required evidence."""


@dataclass(frozen=True)
class EligibilityPolicy:
    """Trusted, code/configuration-owned acceptance policy for one contract."""

    contract_version: str
    policy_id: str
    policy_version: str
    required_gate_ids: frozenset[str]

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (self.contract_version, self.policy_id, self.policy_version)
        ):
            raise ValueError("eligibility_policy_identity_invalid")
        if not isinstance(self.required_gate_ids, frozenset) or not self.required_gate_ids:
            raise ValueError("eligibility_policy_gates_invalid")
        if any(not isinstance(gate, str) or not gate.strip() for gate in self.required_gate_ids):
            raise ValueError("eligibility_policy_gate_invalid")


def _aware_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_TIME_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_TIME_MUST_BE_AWARE")
    return parsed


def validate_decision_eligibility(
    *,
    contract_version: str,
    asserted: object,
    evaluated_at: str,
    policy: EligibilityPolicy | None = None,
    policy_id: object = None,
    policy_version: object = None,
    evidence: object = None,
    evidence_verifier: Callable[[Mapping[str, Any]], bool] | None = None,
) -> None:
    """Validate an assertion against a trusted, version-specific policy.

    False is a valid non-eligible assertion for any version. True is never
    valid for the immutable v1 contracts. Future versions require a trusted
    policy supplied by the consumer and exact evidence for every required gate.
    """
    if not isinstance(contract_version, str) or not contract_version.strip():
        raise EligibilityRejected("ELIGIBILITY_CONTRACT_VERSION_REQUIRED")
    if type(asserted) is not bool:
        raise EligibilityRejected("ELIGIBILITY_ASSERTION_MUST_BE_BOOLEAN")
    if not asserted:
        return
    evaluation_time = _aware_timestamp(evaluated_at)
    if contract_version in {
        "option_chain_features@1",
        "gold_decision_bundle@1",
        "research_option_chain_observations@1",
    }:
        raise EligibilityRejected("V1_DECISION_ELIGIBILITY_IMMUTABLY_FALSE")
    if policy is None:
        raise EligibilityRejected("ELIGIBILITY_POLICY_NOT_REGISTERED")
    if not isinstance(policy, EligibilityPolicy):
        raise EligibilityRejected("ELIGIBILITY_POLICY_INVALID")
    if (
        policy.contract_version != contract_version
        or policy_id != policy.policy_id
        or policy_version != policy.policy_version
    ):
        raise EligibilityRejected("ELIGIBILITY_POLICY_MISMATCH")
    if not policy.policy_id.strip() or not policy.policy_version.strip():
        raise EligibilityRejected("ELIGIBILITY_POLICY_IDENTITY_INVALID")
    if not policy.required_gate_ids:
        raise EligibilityRejected("ELIGIBILITY_POLICY_HAS_NO_GATES")
    if evidence_verifier is None:
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_VERIFIER_REQUIRED")
    if not isinstance(evidence, list):
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_REQUIRED")

    evidence_by_gate: dict[str, Mapping[str, Any]] = {}
    for item in evidence:
        if not isinstance(item, dict) or set(item) != _EVIDENCE_KEYS:
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_SCHEMA_INVALID")
        gate_id = item["gate_id"]
        if not isinstance(gate_id, str) or not gate_id or gate_id in evidence_by_gate:
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_GATE_DUPLICATE_OR_INVALID")
        if (
            not isinstance(item["evidence_id"], str)
            or not item["evidence_id"].strip()
            or not isinstance(item["verifier_id"], str)
            or not item["verifier_id"].strip()
            or not isinstance(item["sha256"], str)
            or not is_sha256_hex(item["sha256"])
        ):
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_PIN_INVALID")
        verified_at = _aware_timestamp(item["verified_at"])
        if verified_at > evaluation_time:
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_FROM_FUTURE")
        try:
            independently_verified = evidence_verifier(item)
        except Exception as exc:
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_VERIFICATION_FAILED") from exc
        if independently_verified is not True:
            raise EligibilityRejected("ELIGIBILITY_EVIDENCE_NOT_VERIFIED")
        evidence_by_gate[gate_id] = item

    if set(evidence_by_gate) != set(policy.required_gate_ids):
        raise EligibilityRejected("ELIGIBILITY_REQUIRED_GATES_NOT_SATISFIED")
    if len({item["evidence_id"] for item in evidence_by_gate.values()}) != len(evidence_by_gate):
        raise EligibilityRejected("ELIGIBILITY_EVIDENCE_REUSED_ACROSS_GATES")

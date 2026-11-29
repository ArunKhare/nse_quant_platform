"""Tests for immutable v1 and forward-compatible eligibility policies."""

from __future__ import annotations

import pytest

from nse_quant.data_platform.decision_eligibility import (
    EligibilityPolicy,
    EligibilityRejected,
    validate_decision_eligibility,
)


def _policy() -> EligibilityPolicy:
    return EligibilityPolicy(
        contract_version="option_chain_features@2",
        policy_id="native-iv30-production-acceptance",
        policy_version="1.0.0",
        required_gate_ids=frozenset(
            {"lineage", "calibration", "exact_replay", "operational_acceptance"}
        ),
    )


def _evidence() -> list[dict[str, str]]:
    gates = ("lineage", "calibration", "exact_replay", "operational_acceptance")
    return [
        {
            "gate_id": gate,
            "evidence_id": f"acceptance:{gate}:2026-11-29",
            "sha256": str(index) * 64,
            "verified_at": "2026-11-29T10:00:00+00:00",
            "verifier_id": f"independent-verifier-{index}",
        }
        for index, gate in enumerate(gates, start=1)
    ]


def test_v1_false_remains_valid_without_policy_or_timestamp():
    validate_decision_eligibility(
        contract_version="option_chain_features@1",
        asserted=False,
        evaluated_at="",
    )


def test_v1_true_is_permanently_rejected_even_with_future_policy():
    with pytest.raises(
        EligibilityRejected, match="V1_DECISION_ELIGIBILITY_IMMUTABLY_FALSE"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@1",
            asserted=True,
            evaluated_at="2026-11-29T10:00:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=_evidence(),
            evidence_verifier=lambda _item: True,
        )


def test_future_contract_false_remains_valid_without_policy():
    validate_decision_eligibility(
        contract_version="option_chain_features@2",
        asserted=False,
        evaluated_at="",
    )


def test_future_true_requires_registered_policy():
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_POLICY_NOT_REGISTERED"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            evidence=_evidence(),
            evidence_verifier=lambda _item: True,
        )


def test_future_true_accepts_complete_independent_evidence():
    validate_decision_eligibility(
        contract_version="option_chain_features@2",
        asserted=True,
        evaluated_at="2026-11-29T10:30:00+00:00",
        policy=_policy(),
        policy_id="native-iv30-production-acceptance",
        policy_version="1.0.0",
        evidence=_evidence(),
        evidence_verifier=lambda _item: True,
    )


def test_future_true_requires_an_independent_evidence_verifier():
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_EVIDENCE_VERIFIER_REQUIRED"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=_evidence(),
        )


def test_future_true_rejects_policy_mismatch():
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_POLICY_MISMATCH"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="payload-selected-policy",
            policy_version="1.0.0",
            evidence=_evidence(),
            evidence_verifier=lambda _item: True,
        )


def test_future_true_rejects_missing_gate_evidence():
    evidence = _evidence()[:-1]
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_REQUIRED_GATES_NOT_SATISFIED"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=evidence,
            evidence_verifier=lambda _item: True,
        )


def test_future_true_rejects_unverified_evidence():
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_EVIDENCE_NOT_VERIFIED"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=_evidence(),
            evidence_verifier=lambda _item: False,
        )


def test_future_true_rejects_future_dated_evidence():
    evidence = _evidence()
    evidence[0]["verified_at"] = "2026-11-29T10:31:00+00:00"
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_EVIDENCE_FROM_FUTURE"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=evidence,
            evidence_verifier=lambda _item: True,
        )




def test_research_gold_v1_true_is_permanently_rejected():
    with pytest.raises(
        EligibilityRejected, match="V1_DECISION_ELIGIBILITY_IMMUTABLY_FALSE"
    ):
        validate_decision_eligibility(
            contract_version="research_option_chain_observations@1",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=_evidence(),
            evidence_verifier=lambda _item: True,
        )



def test_future_true_rejects_reused_evidence_across_gates():
    evidence = _evidence()
    evidence[1]["evidence_id"] = evidence[0]["evidence_id"]
    with pytest.raises(
        EligibilityRejected, match="ELIGIBILITY_EVIDENCE_REUSED_ACROSS_GATES"
    ):
        validate_decision_eligibility(
            contract_version="option_chain_features@2",
            asserted=True,
            evaluated_at="2026-11-29T10:30:00+00:00",
            policy=_policy(),
            policy_id="native-iv30-production-acceptance",
            policy_version="1.0.0",
            evidence=evidence,
            evidence_verifier=lambda _item: True,
        )

"""Consolidated Gate 1–7 refusal-to-governance integration chain.

Combines audited refusal records, loop replay integration, lifecycle recovery
integration, loop closure, admission integration, operational acceptance, and
governance authority checks in one module without granting eligibility or
enabling live trading.
"""

from __future__ import annotations

from typing import Any

import structlog

from nse_quant.data_platform.audited_decision_record import (
    AuditedDecision,
    DecisionRecord,
    audit_decision,
)
from nse_quant.data_platform.eligible_admission_contract import (
    AdmissionRequest,
    evaluate_admission_contract,
)
from nse_quant.data_platform.governance_authority import (
    authenticate_governance_authority,
)
from nse_quant.data_platform.operational_acceptance import (
    AcceptanceCriteria,
    AcceptanceDecision,
    evaluate_operational_acceptance,
)
from nse_quant.research.research_lifecycle_recovery import (
    ObligationState,
    classify_obligation,
)

logger = structlog.get_logger(__name__)

_ALLOWED_ORIGINAL_OBLIGATION_STATES = frozenset({"failed", "incomplete", "unlinked", "orphan", "pending"})
_ALLOWED_RECOVERY_OUTCOMES = frozenset({"review_required", "retry_pending", "observed"})


def _strict_bool_flag(mapping: dict[str, Any], key: str) -> bool:
    value = mapping.get(key, False)
    return value if type(value) is bool else False


def build_audited_record_from_refusal(
    *,
    refusal_result: dict[str, Any],
) -> AuditedDecision:
    """Build an AuditedDecision from the refusal decision's result dict."""
    if type(refusal_result) is not dict:
        return AuditedDecision(
            stage="unknown",
            fingerprint="",
            recorded=False,
            reason="REFUSAL_RESULT_OBJECT_REQUIRED",
        )

    stage = refusal_result.get("failed_stage", "strategy")
    if stage not in ("strategy", "portfolio_risk"):
        stage = "strategy"

    inputs = {
        "stage_trace": refusal_result.get("stage_trace", []),
        "input_requirements_version": refusal_result.get("input_requirements_version"),
        "input_requirements_sha256": refusal_result.get("input_requirements_sha256"),
        "input_inventory": refusal_result.get("input_inventory", []),
        "inventory_scope": refusal_result.get("inventory_scope"),
        "safety_observation_origin": refusal_result.get("safety_observation_origin"),
        "admission_observed": refusal_result.get("admission_observed"),
    }
    outcome = {
        "status": refusal_result.get("status"),
        "failed_stage": refusal_result.get("failed_stage"),
        "reason_codes": refusal_result.get("reason_codes", []),
        "strategy_evaluated": refusal_result.get("strategy_evaluated", False),
        "portfolio_risk_evaluated": refusal_result.get("portfolio_risk_evaluated", False),
        "execution_attempted": refusal_result.get("execution_attempted", False),
        "order_emitted": refusal_result.get("order_emitted", False),
        "decision_eligibility_asserted": refusal_result.get("decision_eligibility_asserted", False),
        "complete_strategy_replay_asserted": refusal_result.get("complete_strategy_replay_asserted", False),
    }
    return audit_decision(record=DecisionRecord(stage=stage, inputs=inputs, outcome=outcome))


def integrate_refusal_into_loop(
    *,
    refusal_result: dict[str, Any],
    existing_audited: AuditedDecision | None = None,
) -> dict[str, Any]:
    """Integrate the refusal kernel's audited record into the full loop replay."""
    if type(refusal_result) is not dict:
        return {
            "integrated": False,
            "reason": "REFUSAL_RESULT_OBJECT_REQUIRED",
            "audited": None,
            "existing_audited": None,
        }

    refusal_audited = build_audited_record_from_refusal(refusal_result=refusal_result)
    integrated = refusal_audited.recorded and (existing_audited is None or existing_audited.recorded)
    return {
        "integrated": integrated,
        "reason": "REFUSAL_INTEGRATED_INTO_LOOP" if integrated else "REFUSAL_NOT_INTEGRATED",
        "audited": refusal_audited,
        "existing_audited": existing_audited,
    }


def integrate_refusal_into_admission(
    *,
    refusal_time_evidence_result: dict[str, Any],
    request: AdmissionRequest,
    authority_authenticated: bool,
    identity_valid: bool,
    temporal_matched: bool,
    lifecycle_resolved: bool,
) -> dict[str, Any]:
    """Integrate refusal time-evidence output into eligible admission evaluation."""
    if type(refusal_time_evidence_result) is not dict:
        return {
            "integrated": False,
            "reason": "REFUSAL_TIME_EVIDENCE_RESULT_OBJECT_REQUIRED",
            "eligible": False,
        }
    if type(request) is not AdmissionRequest:
        return {
            "integrated": False,
            "reason": "INVALID_REQUEST",
            "eligible": False,
        }
    if not _strict_bool_flag(refusal_time_evidence_result, "integrated"):
        return {
            "integrated": False,
            "reason": "REFUSAL_NOT_INTEGRATED_INTO_TIME_EVIDENCE",
            "eligible": False,
        }

    admission = evaluate_admission_contract(
        request=request,
        authority_authenticated=authority_authenticated,
        identity_valid=identity_valid,
        temporal_matched=temporal_matched,
        lifecycle_resolved=lifecycle_resolved,
    )
    integrated = admission.eligible
    return {
        "integrated": integrated,
        "reason": "REFUSAL_INTEGRATED_INTO_ADMISSION" if integrated else "ADMISSION_NOT_ELIGIBLE",
        "eligible": integrated,
    }


def _build_obligation_record(
    obligation_id: str,
    original_status: object,
    recovery_outcome: object,
) -> dict[str, Any]:
    status = original_status if isinstance(original_status, str) and original_status else "PENDING"
    outcome_str = recovery_outcome.upper() if isinstance(recovery_outcome, str) else ""
    linked = outcome_str in {"LINKED", "RESOLVED", "RECONCILED", "OBSERVED", "MATCHED", "VERIFIED"}
    result = recovery_outcome if outcome_str in {"RESOLVED", "RECONCILED", "MATCHED", "VERIFIED"} else None
    if status == "RESOLVED" and result is None:
        result = {"status": "RESOLVED"}
    return {
        "obligation_id": obligation_id,
        "status": status,
        "linked": linked,
        "result": result,
    }


def integrate_refusal_into_lifecycle_recovery(
    *,
    refusal_admission_result: dict[str, Any],
    original_obligations: dict[str, str],
    recovery_outcomes: dict[str, str],
) -> dict[str, Any]:
    """Integrate refusal admission output into research lifecycle recovery."""
    if type(refusal_admission_result) is not dict:
        return {
            "integrated": False,
            "reason": "REFUSAL_ADMISSION_RESULT_OBJECT_REQUIRED",
            "reconciled": False,
        }
    if type(original_obligations) is not dict:
        return {
            "integrated": False,
            "reason": "ORIGINAL_OBLIGATIONS_DICT_REQUIRED",
            "reconciled": False,
        }
    if type(recovery_outcomes) is not dict:
        return {
            "integrated": False,
            "reason": "RECOVERY_OUTCOMES_DICT_REQUIRED",
            "reconciled": False,
        }
    if not _strict_bool_flag(refusal_admission_result, "integrated"):
        return {
            "integrated": False,
            "reason": "REFUSAL_NOT_INTEGRATED_INTO_ADMISSION",
            "reconciled": False,
        }
    if not original_obligations or set(original_obligations) != set(recovery_outcomes):
        return {
            "integrated": False,
            "reason": "LIFECYCLE_RECOVERY_OBLIGATIONS_MISMATCH",
            "reconciled": False,
        }

    for obligation_id, original_status in original_obligations.items():
        if type(obligation_id) is not str or not obligation_id:
            return {
                "integrated": False,
                "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
                "reconciled": False,
            }
        orig_norm = original_status.lower() if isinstance(original_status, str) else ""
        outcome_norm = (
            recovery_outcomes[obligation_id].lower() if isinstance(recovery_outcomes[obligation_id], str) else ""
        )
        if orig_norm not in _ALLOWED_ORIGINAL_OBLIGATION_STATES:
            return {
                "integrated": False,
                "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
                "reconciled": False,
            }
        if outcome_norm not in _ALLOWED_RECOVERY_OUTCOMES:
            return {
                "integrated": False,
                "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
                "reconciled": False,
            }

        # Validate against the research classifier without mutating/healing obligations.
        mapped_status = "PENDING" if orig_norm == "pending" else orig_norm.upper()
        record = {
            "obligation_id": obligation_id,
            "status": mapped_status,
            "linked": orig_norm not in {"unlinked", "orphan"},
            "result": {"outcome": outcome_norm} if orig_norm == "orphan" else None,
        }
        try:
            classification = classify_obligation(obligation=record)
        except ValueError:
            return {
                "integrated": False,
                "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
                "reconciled": False,
            }
        if classification.state == ObligationState.RESOLVED:
            return {
                "integrated": False,
                "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
                "reconciled": False,
            }

    return {
        "integrated": True,
        "reason": "REFUSAL_INTEGRATED_INTO_LIFECYCLE_RECOVERY",
        "reconciled": True,
    }


def close_refusal_loop(
    *,
    refusal_result: dict[str, Any],
    lifecycle_recovery_result: dict[str, Any],
    existing_audited: Any = None,
) -> dict[str, Any]:
    """Integrate lifecycle recovery output back into refusal loop replay."""
    if type(refusal_result) is not dict:
        return {
            "closed": False,
            "reason": "REFUSAL_RESULT_OBJECT_REQUIRED",
            "loop_result": None,
        }
    if type(lifecycle_recovery_result) is not dict:
        return {
            "closed": False,
            "reason": "LIFECYCLE_RECOVERY_RESULT_OBJECT_REQUIRED",
            "loop_result": None,
        }
    if not _strict_bool_flag(lifecycle_recovery_result, "reconciled"):
        return {
            "closed": False,
            "reason": "LIFECYCLE_RECOVERY_NOT_RECONCILED",
            "loop_result": None,
        }

    loop_result = integrate_refusal_into_loop(
        refusal_result=refusal_result,
        existing_audited=existing_audited,
    )
    closed = loop_result.get("integrated", False)
    return {
        "closed": closed,
        "reason": "REFUSAL_LOOP_CLOSED" if closed else "REFUSAL_LOOP_NOT_CLOSED",
        "loop_result": loop_result,
    }


def integrate_refusal_into_acceptance(
    *,
    refusal_loop_result: dict[str, Any],
    criteria: AcceptanceCriteria,
) -> AcceptanceDecision:
    """Integrate refusal loop replay output into acceptance evaluation."""
    if type(refusal_loop_result) is not dict:
        return AcceptanceDecision(accepted=False, reasons=["REFUSAL_LOOP_RESULT_OBJECT_REQUIRED"])
    if type(criteria) is not AcceptanceCriteria:
        return AcceptanceDecision(accepted=False, reasons=["INVALID_CRITERIA"])
    if not _strict_bool_flag(refusal_loop_result, "integrated"):
        return AcceptanceDecision(accepted=False, reasons=["REFUSAL_NOT_INTEGRATED_INTO_LOOP"])
    return evaluate_operational_acceptance(criteria=criteria)


def integrate_closed_loop_into_acceptance(
    *,
    closed_loop_result: dict[str, Any],
    criteria: AcceptanceCriteria,
) -> AcceptanceDecision:
    """Integrate closed refusal loop output into operational acceptance."""
    if type(closed_loop_result) is not dict:
        return AcceptanceDecision(accepted=False, reasons=["CLOSED_LOOP_RESULT_OBJECT_REQUIRED"])
    if type(criteria) is not AcceptanceCriteria:
        return AcceptanceDecision(accepted=False, reasons=["INVALID_CRITERIA"])
    if not _strict_bool_flag(closed_loop_result, "closed"):
        return AcceptanceDecision(accepted=False, reasons=["REFUSAL_LOOP_NOT_CLOSED"])
    return evaluate_operational_acceptance(criteria=criteria)


def integrate_refusal_into_governance(
    *,
    refusal_acceptance_result: Any,
    authority_claim: dict[str, Any],
    attestation: dict[str, Any],
    verification_key: bytes,
) -> dict[str, Any]:
    """Integrate refusal acceptance output into governance authority evaluation."""
    if type(refusal_acceptance_result) is not dict:
        return {
            "integrated": False,
            "reason": "REFUSAL_ACCEPTANCE_RESULT_OBJECT_REQUIRED",
            "authenticated": False,
        }
    if type(authority_claim) is not dict:
        return {
            "integrated": False,
            "reason": "AUTHORITY_CLAIM_OBJECT_REQUIRED",
            "authenticated": False,
        }
    if type(attestation) is not dict:
        return {
            "integrated": False,
            "reason": "ATTESTATION_OBJECT_REQUIRED",
            "authenticated": False,
        }
    if not _strict_bool_flag(refusal_acceptance_result, "accepted"):
        return {
            "integrated": False,
            "reason": "REFUSAL_NOT_ACCEPTED",
            "authenticated": False,
        }

    governance = authenticate_governance_authority(
        authority_claim=authority_claim,
        attestation=attestation,
        verification_key=verification_key,
    )
    integrated = governance.get("authenticated", False)
    logger.info(
        "refusal_governance_integration_evaluated",
        integrated=integrated,
    )
    return {
        "integrated": integrated,
        "reason": ("REFUSAL_INTEGRATED_INTO_GOVERNANCE" if integrated else "GOVERNANCE_NOT_AUTHENTICATED"),
        "authenticated": integrated,
    }

"""Native iron-condor strategy decision evaluation; observational only."""

from __future__ import annotations

import hashlib
import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from nse_quant.data_platform.json_codec import canonical_hash_bytes
from nse_quant.data_platform.native_strategy_input_coverage import (
    Rejected,
    is_sha256_hex,
    parse_evidence_ref,
)
from nse_quant.data_platform.native_strategy_requirements import (
    AUTHORITATIVE_IDENTITY_REQUIREMENT,
    AUTO_COVERABLE_REQUIREMENT_IDS,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NativeStrategyDecisionInputBundle:
    coverage_revision_id: str
    coverage_recording_fingerprint: str
    evidence_refs: Mapping[str, str]
    market_session: Mapping[str, Any]
    iv_rank_and_history: Mapping[str, Any]
    iv_rv_spread: Mapping[str, Any]
    expected_move: Mapping[str, Any]
    effective_proposal_configuration: Mapping[str, Any]
    chain_time_expiry_spot: Mapping[str, Any]
    option_chain_and_contract_terms: Mapping[str, Any]
    candidate_liquidity: Mapping[str, Any]


def _require_mapping(value: object, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise Rejected(f"{label}_MAPPING_REQUIRED")
    return value


def _require_finite_number(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise Rejected(f"{label}_NUMBER_REQUIRED")
    try:
        number = float(value)
    except OverflowError as exc:
        raise Rejected(f"{label}_NUMBER_REQUIRED") from exc
    if not math.isfinite(number):
        raise Rejected(f"{label}_NUMBER_REQUIRED")
    return number


def _require_positive_number(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise Rejected(f"{label}_POSITIVE_NUMBER_REQUIRED")
    try:
        number = float(value)
    except OverflowError as exc:
        raise Rejected(f"{label}_POSITIVE_NUMBER_REQUIRED") from exc
    if not math.isfinite(number) or number <= 0.0:
        raise Rejected(f"{label}_POSITIVE_NUMBER_REQUIRED")
    return number


def validate_native_strategy_decision_input_bundle(
    bundle: NativeStrategyDecisionInputBundle,
) -> tuple[float, float]:
    """Validate exact evidence-linked inputs and return (expected_move, spot)."""
    if type(bundle) is not NativeStrategyDecisionInputBundle:
        raise Rejected("TYPED_NATIVE_STRATEGY_INPUT_BUNDLE_REQUIRED")
    if not is_sha256_hex(bundle.coverage_revision_id):
        raise Rejected("EXACT_COVERAGE_REVISION_PIN_REQUIRED")
    if not is_sha256_hex(bundle.coverage_recording_fingerprint):
        raise Rejected("EXACT_COVERAGE_RECORDING_FINGERPRINT_REQUIRED")
    if not isinstance(bundle.evidence_refs, Mapping):
        raise Rejected("EXACT_EVIDENCE_REFS_REQUIRED")
    if AUTHORITATIVE_IDENTITY_REQUIREMENT in bundle.evidence_refs:
        raise Rejected("AUTHORITATIVE_IDENTITY_NOT_AUTO_COVERABLE")
    if AUTO_COVERABLE_REQUIREMENT_IDS - set(bundle.evidence_refs):
        raise Rejected("REQUIRED_NATIVE_INPUT_COVERAGE_MISSING")
    if set(bundle.evidence_refs) - AUTO_COVERABLE_REQUIREMENT_IDS:
        raise Rejected("UNKNOWN_REQUIREMENT_ID")
    for req_id, ref in bundle.evidence_refs.items():
        parse_evidence_ref(req_id, ref)

    for label, value in (
        ("MARKET_SESSION", bundle.market_session),
        ("IV_RANK_AND_HISTORY", bundle.iv_rank_and_history),
        ("IV_RV_SPREAD", bundle.iv_rv_spread),
        ("EXPECTED_MOVE", bundle.expected_move),
        ("EFFECTIVE_PROPOSAL_CONFIGURATION", bundle.effective_proposal_configuration),
        ("CHAIN_TIME_EXPIRY_SPOT", bundle.chain_time_expiry_spot),
        ("OPTION_CHAIN_AND_CONTRACT_TERMS", bundle.option_chain_and_contract_terms),
        ("CANDIDATE_LIQUIDITY", bundle.candidate_liquidity),
    ):
        _require_mapping(value, label)

    if bundle.market_session.get("is_market_open") is not True:
        raise Rejected("MARKET_SESSION_NOT_OPEN")
    expected_move = _require_positive_number(
        bundle.expected_move.get("expected_move_points"),
        "EXPECTED_MOVE_POINTS",
    )
    spot = _require_positive_number(
        bundle.chain_time_expiry_spot.get("spot"),
        "CHAIN_SPOT",
    )
    if bundle.candidate_liquidity.get("tradable") is not True:
        raise Rejected("CANDIDATE_LIQUIDITY_NOT_TRADABLE")
    return expected_move, spot


def evaluate_native_strategy_decision(
    bundle: NativeStrategyDecisionInputBundle,
) -> dict[str, Any]:
    """Evaluate an observational native strategy-stage decision."""
    expected_move, spot = validate_native_strategy_decision_input_bundle(bundle)

    minimum_credit = _require_finite_number(
        bundle.effective_proposal_configuration.get("minimum_credit"),
        "MINIMUM_CREDIT",
    )
    iv_rank = _require_finite_number(
        bundle.iv_rank_and_history.get("iv_rank"),
        "IV_RANK",
    )
    iv_rv_spread = _require_finite_number(
        bundle.iv_rv_spread.get("iv_rv_spread"),
        "IV_RV_SPREAD",
    )

    expected_move_percent = expected_move / spot
    action = "monitor"
    reasons: list[str] = []

    if iv_rank < 25.0:
        action = "no_trade"
        reasons.append("IV_RANK_BELOW_MONITOR_THRESHOLD")
    if iv_rv_spread <= 0.0:
        action = "no_trade"
        reasons.append("IV_RV_SPREAD_NOT_POSITIVE")
    if expected_move_percent > 0.05:
        action = "no_trade"
        reasons.append("EXPECTED_MOVE_PERCENT_ABOVE_BOUND")
    if minimum_credit <= 0.0:
        action = "no_trade"
        reasons.append("MINIMUM_CREDIT_NOT_POSITIVE")

    logger.info(
        "Evaluated native iron-condor decision action=%s reasons=%s iv_rank=%.2f \
            iv_rv_spread=%.4f expected_move_pct=%.4f",
        action,
        reasons,
        iv_rank,
        iv_rv_spread,
        expected_move_percent,
    )
    return {
        "decision_type": "NATIVE_STRATEGY_DECISION",
        "action": action,
        "reasons": reasons,
        "diagnostics": {
            "iv_rank": iv_rank,
            "iv_rv_spread": iv_rv_spread,
            "expected_move_points": expected_move,
            "expected_move_percent": expected_move_percent,
            "minimum_credit": minimum_credit,
        },
        "decision_eligibility_asserted": False,
    }


def native_strategy_decision_fingerprint(
    *,
    inputs: dict[str, Any],
    outcome: dict[str, Any],
) -> str:
    """Return the deterministic strategy-stage decision fingerprint."""
    return hashlib.sha256(canonical_hash_bytes(["strategy", inputs, outcome], ensure_ascii=False)).hexdigest()

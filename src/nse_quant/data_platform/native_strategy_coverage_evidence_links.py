"""Validate coverage evidence links for native strategy requirements."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from nse_quant.data_platform.json_codec import canonical_hash_bytes
from nse_quant.data_platform.native_strategy_input_coverage import (
    Rejected,
    parse_evidence_ref,
)
from nse_quant.data_platform.native_strategy_requirements import (
    AUTHORITATIVE_IDENTITY_REQUIREMENT,
    REQUIREMENT_IDS,
)

logger = logging.getLogger(__name__)
VERSION = "native-strategy-coverage-evidence-links@1"


def validate_coverage_evidence_links(coverage_report: dict[str, Any]) -> dict[str, Any]:
    """Validate strict Silver evidence links for every covered requirement."""
    if type(coverage_report) is not dict:
        raise Rejected("COVERAGE_REPORT_REQUIRED")
    if "point_in_time_decision" in coverage_report and coverage_report["point_in_time_decision"] is not False:
        raise Rejected("POINT_IN_TIME_DECISION")
    if coverage_report.get("decision_eligibility_asserted") is not False:
        raise Rejected("COVERAGE_ELIGIBILITY_FORBIDDEN")

    covered = coverage_report.get("covered")
    if type(covered) is not list:
        raise Rejected("COVERAGE_COVERED_REQUIRED")
    evidence_refs = coverage_report.get("evidence_refs")
    if type(evidence_refs) is not dict:
        raise Rejected("COVERAGE_EVIDENCE_REFS_REQUIRED")

    seen: set[str] = set()
    for requirement in covered:
        if type(requirement) is not str or not requirement:
            raise Rejected("COVERAGE_REQUIREMENT_INVALID")
        if requirement in seen:
            raise Rejected("COVERAGE_REQUIREMENT_DUPLICATE")
        if requirement == AUTHORITATIVE_IDENTITY_REQUIREMENT:
            raise Rejected("AUTHORITATIVE_IDENTITY_NOT_AUTO_COVERABLE")
        if requirement not in REQUIREMENT_IDS:
            raise Rejected("UNKNOWN_REQUIREMENT_ID")
        if requirement not in evidence_refs:
            raise Rejected("COVERAGE_EVIDENCE_REF_MISSING")
        parse_evidence_ref(requirement, evidence_refs[requirement])
        seen.add(requirement)

    if set(evidence_refs) - seen:
        raise Rejected("COVERAGE_EVIDENCE_REF_UNEXPECTED")

    logger.debug("Validated coverage evidence links count=%d", len(seen))
    return {
        "valid": True,
        "version": VERSION,
        "covered_count": len(seen),
        "decision_eligibility_asserted": False,
    }


def coverage_evidence_links_context(coverage_report: dict[str, Any]) -> str:
    """Return the exact context hash for validated evidence links."""
    validate_coverage_evidence_links(coverage_report)
    return hashlib.sha256(canonical_hash_bytes(coverage_report, ensure_ascii=False)).hexdigest()

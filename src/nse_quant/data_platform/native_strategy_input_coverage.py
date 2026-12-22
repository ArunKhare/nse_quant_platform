"""Source-reconciled native strategy input coverage; no eligibility or healing."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from nse_quant.data_platform.native_strategy_requirements import (
    AUTHORITATIVE_IDENTITY_REQUIREMENT,
    DEFINITION_SHA256,
    REQUIREMENT_IDS,
    REQUIREMENTS,
    STAGES,
    STRATEGY,
    VERSION,
)

logger = logging.getLogger(__name__)
_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
_POSITIVE_INT_RE = re.compile(r"^[1-9][0-9]*\Z")
_EXPECTED_EVIDENCE_QUERY_KEYS = frozenset({"revision_id", "recording_fingerprint", "row_count"})


class Rejected(ValueError):
    """Explicit rejection; never a silent coverage pass."""


def is_sha256_hex(value: object) -> bool:
    return type(value) is str and _HEX64_RE.fullmatch(value) is not None


def format_evidence_ref(
    requirement_id: str,
    *,
    revision_id: str,
    recording_fingerprint: str,
    row_count: int,
) -> str:
    if requirement_id not in REQUIREMENT_IDS:
        raise Rejected("UNKNOWN_REQUIREMENT_ID")
    if requirement_id == AUTHORITATIVE_IDENTITY_REQUIREMENT:
        raise Rejected("AUTHORITATIVE_IDENTITY_NOT_AUTO_COVERABLE")
    if not is_sha256_hex(revision_id):
        raise Rejected("EXACT_REVISION_PIN_REQUIRED")
    if not is_sha256_hex(recording_fingerprint):
        raise Rejected("EXACT_RECORDING_FINGERPRINT_REQUIRED")
    if type(row_count) is not int or row_count < 1:
        raise Rejected("POSITIVE_ROW_COUNT_REQUIRED")
    return (
        f"silver://{requirement_id}"
        f"?revision_id={revision_id}"
        f"&recording_fingerprint={recording_fingerprint}"
        f"&row_count={row_count}"
    )


def parse_evidence_ref(requirement: str, evidence_ref: object) -> tuple[str, str, int]:
    """Strictly parse and validate a Silver evidence link for one requirement."""
    if type(evidence_ref) is not str or not evidence_ref:
        raise Rejected("COVERAGE_EVIDENCE_REF_REQUIRED")
    if not evidence_ref.startswith("silver://"):
        raise Rejected("COVERAGE_EVIDENCE_REF_SCHEME_INVALID")
    prefix = f"silver://{requirement}?"
    if not evidence_ref.startswith(prefix):
        raise Rejected("COVERAGE_EVIDENCE_REF_REQUIREMENT_MISMATCH")
    query = evidence_ref[len(prefix) :]
    if not query or "#" in query or "?" in query or any(ch.isspace() for ch in query):
        raise Rejected("COVERAGE_EVIDENCE_REF_QUERY_INVALID")

    parameters: dict[str, str] = {}
    for item in query.split("&"):
        if "=" not in item:
            raise Rejected("COVERAGE_EVIDENCE_REF_QUERY_INVALID")
        key, value = item.split("=", 1)
        if key in parameters:
            raise Rejected("COVERAGE_EVIDENCE_REF_DUPLICATE_PARAM")
        parameters[key] = value

    if set(parameters) != _EXPECTED_EVIDENCE_QUERY_KEYS:
        raise Rejected("COVERAGE_EVIDENCE_REF_PARAMS_INVALID")
    revision_id = parameters["revision_id"]
    recording_fingerprint = parameters["recording_fingerprint"]
    row_count_raw = parameters["row_count"]
    if not is_sha256_hex(revision_id):
        raise Rejected("COVERAGE_EVIDENCE_REVISION_INVALID")
    if not is_sha256_hex(recording_fingerprint):
        raise Rejected("COVERAGE_EVIDENCE_FINGERPRINT_INVALID")
    if _POSITIVE_INT_RE.fullmatch(row_count_raw) is None:
        raise Rejected("COVERAGE_EVIDENCE_ROW_COUNT_INVALID")
    return revision_id, recording_fingerprint, int(row_count_raw)


@dataclass(frozen=True)
class InputCoverage:
    requirement_id: str
    status: str
    evidence_ref: str | None

    def __post_init__(self) -> None:
        if type(self.requirement_id) is not str or not self.requirement_id:
            raise Rejected("EXACT_REQUIREMENT_ID_REQUIRED")
        if self.status not in ("covered", "missing", "unlinked"):
            raise Rejected("EXACT_COVERAGE_STATUS_REQUIRED")
        if self.status == "covered":
            if type(self.evidence_ref) is not str or not self.evidence_ref.strip():
                raise Rejected("COVERED_INPUT_EVIDENCE_REQUIRED")
        elif self.evidence_ref is not None:
            raise Rejected("UNCOVERED_INPUT_EVIDENCE_FORBIDDEN")


def reconcile_native_strategy_input_coverage(
    coverage: dict[str, InputCoverage] | None = None,
) -> dict[str, Any]:
    """Reconcile declared coverage against the reviewed requirement inventory."""
    if coverage is None:
        coverage = {}
    if type(coverage) is not dict:
        raise Rejected("EXACT_COVERAGE_MAPPING_REQUIRED")
    unknown = sorted(set(coverage) - REQUIREMENT_IDS)
    if unknown:
        logger.warning("Rejected coverage reconciliation unknown_requirements=%s", unknown)
        raise Rejected("UNKNOWN_REQUIREMENT_ID")

    covered: list[str] = []
    missing: list[str] = []
    unlinked: list[str] = []
    for requirement_id, _source, _need in REQUIREMENTS:
        entry = coverage.get(requirement_id)
        if entry is None:
            missing.append(requirement_id)
            continue
        if type(entry) is not InputCoverage:
            raise Rejected("TYPED_INPUT_COVERAGE_REQUIRED")
        if entry.requirement_id != requirement_id:
            raise Rejected("COVERAGE_ID_MISMATCH")
        if entry.status == "covered":
            covered.append(requirement_id)
        elif entry.status == "missing":
            missing.append(requirement_id)
        else:
            unlinked.append(requirement_id)

    identity = coverage.get(AUTHORITATIVE_IDENTITY_REQUIREMENT)
    if identity is not None and identity.status == "covered":
        logger.warning("Rejected auto-coverage attempt for %s", AUTHORITATIVE_IDENTITY_REQUIREMENT)
        raise Rejected("AUTHORITATIVE_IDENTITY_NOT_AUTO_COVERABLE")

    report = {
        "version": VERSION,
        "strategy": STRATEGY,
        "definition_sha256": DEFINITION_SHA256,
        "stages": STAGES,
        "covered": covered,
        "missing": missing,
        "unlinked": unlinked,
        "complete": not missing and not unlinked,
        "decision_eligibility_asserted": False,
    }
    logger.debug(
        "Reconciled strategy input coverage covered=%d missing=%d unlinked=%d",
        len(covered),
        len(missing),
        len(unlinked),
    )
    return report

"""Deterministic, Gold-independent analytics warmup contracts.

Warmup evaluates validated Silver/source evidence. It does not persist Gold,
publish decision context, or assert decision eligibility. Durable checkpoint
storage is owned by the Medallion store owner and is a separate integration.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Mapping

_SHA256 = re.compile(r"[a-f0-9]{64}")
_MAX_SCOPE_LENGTH = 256
_MAX_PINS = 100_000


class WarmupRejected(ValueError):
    """Warmup policy or evidence violates its immutable contract."""


class WarmupState(StrEnum):
    COLD = "COLD"
    WARMING = "WARMING"
    READY_OBSERVATION = "READY_OBSERVATION"
    READY = "READY"
    DEGRADED = "DEGRADED"
    INVALIDATED = "INVALIDATED"


@dataclass(frozen=True)
class AnalyticsWarmupPolicy:
    """Versioned requirements for initializing one analytics family/scope."""

    policy_id: str
    policy_version: str
    analytics_family: str
    minimum_observations: int
    minimum_window_seconds: int
    maximum_age_seconds: int
    maximum_gap_seconds: int
    required_dependencies: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for value in (self.policy_id, self.policy_version, self.analytics_family):
            if not isinstance(value, str) or not value.strip() or len(value) > _MAX_SCOPE_LENGTH:
                raise WarmupRejected("WARMUP_POLICY_IDENTITY_INVALID")
        for numeric_value, reason in (
            (self.minimum_observations, "WARMUP_MINIMUM_OBSERVATIONS_INVALID"),
            (self.minimum_window_seconds, "WARMUP_MINIMUM_WINDOW_INVALID"),
            (self.maximum_age_seconds, "WARMUP_MAXIMUM_AGE_INVALID"),
            (self.maximum_gap_seconds, "WARMUP_MAXIMUM_GAP_INVALID"),
        ):
            if type(numeric_value) is not int or numeric_value < 0:
                raise WarmupRejected(reason)
        if self.minimum_observations < 1 or self.maximum_age_seconds < 1:
            raise WarmupRejected("WARMUP_POLICY_MINIMUMS_INVALID")
        if not isinstance(self.required_dependencies, tuple):
            raise WarmupRejected("WARMUP_DEPENDENCIES_INVALID")
        if any(not isinstance(x, str) or not x.strip() for x in self.required_dependencies):
            raise WarmupRejected("WARMUP_DEPENDENCIES_INVALID")
        if len(set(self.required_dependencies)) != len(self.required_dependencies):
            raise WarmupRejected("WARMUP_DEPENDENCIES_INVALID")

    @property
    def policy_sha256(self) -> str:
        """Hash the complete, canonical policy definition."""
        return _sha256(_canonical(asdict(self)))


@dataclass(frozen=True)
class WarmupEvidence:
    """As-of evidence summary derived from validated Silver/source observations."""

    instrument: str
    timeframe: str
    observation_count: int
    valid_observation_count: int
    window_start: datetime | None
    window_end: datetime | None
    latest_observation_at: datetime | None
    maximum_observed_gap_seconds: int
    source_pins: tuple[str, ...]
    dependency_states: Mapping[str, str]
    quality_passed: bool
    invalidated: bool = False


@dataclass(frozen=True)
class WarmupCheckpoint:
    """Canonical checkpoint payload suitable for durable Medallion persistence."""

    checkpoint_version: str
    policy_id: str
    policy_version: str
    policy_sha256: str
    analytics_family: str
    instrument: str
    timeframe: str
    state: str
    evaluated_at: str
    source_pins: tuple[str, ...]
    evidence_sha256: str
    reasons: tuple[str, ...]
    decision_eligible: bool = False

    @property
    def checkpoint_sha256(self) -> str:
        return _sha256(_canonical(asdict(self)))


@dataclass(frozen=True)
class WarmupResult:
    state: WarmupState
    reasons: tuple[str, ...]
    policy_sha256: str
    evidence_sha256: str
    checkpoint: WarmupCheckpoint

    @property
    def analytics_ready(self) -> bool:
        return self.state is WarmupState.READY

    @property
    def observation_ready(self) -> bool:
        return self.state in (WarmupState.READY_OBSERVATION, WarmupState.READY)

    @property
    def decision_eligible(self) -> bool:
        return False


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _aware(value: datetime | None, field: str) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise WarmupRejected(f"WARMUP_{field}_MUST_BE_TIMEZONE_AWARE")
    return value.astimezone(UTC)


def _validate_evidence(evidence: WarmupEvidence) -> tuple[str, ...]:
    if not isinstance(evidence, WarmupEvidence):
        raise WarmupRejected("WARMUP_EVIDENCE_REQUIRED")
    for value, field in (
        (evidence.instrument, "INSTRUMENT"),
        (evidence.timeframe, "TIMEFRAME"),
    ):
        if not isinstance(value, str) or not value.strip() or len(value) > _MAX_SCOPE_LENGTH:
            raise WarmupRejected(f"WARMUP_{field}_INVALID")
    for count_value, reason in (
        (evidence.observation_count, "WARMUP_OBSERVATION_COUNT_INVALID"),
        (evidence.valid_observation_count, "WARMUP_VALID_OBSERVATION_COUNT_INVALID"),
        (evidence.maximum_observed_gap_seconds, "WARMUP_GAP_INVALID"),
    ):
        if type(count_value) is not int or count_value < 0:
            raise WarmupRejected(reason)
    if evidence.valid_observation_count > evidence.observation_count:
        raise WarmupRejected("WARMUP_VALID_COUNT_EXCEEDS_TOTAL")
    if type(evidence.quality_passed) is not bool or type(evidence.invalidated) is not bool:
        raise WarmupRejected("WARMUP_QUALITY_FLAGS_INVALID")
    if not isinstance(evidence.source_pins, tuple) or len(evidence.source_pins) > _MAX_PINS:
        raise WarmupRejected("WARMUP_SOURCE_PINS_INVALID")
    if any(not isinstance(pin, str) or not pin.strip() for pin in evidence.source_pins):
        raise WarmupRejected("WARMUP_SOURCE_PINS_INVALID")
    if len(set(evidence.source_pins)) != len(evidence.source_pins):
        raise WarmupRejected("WARMUP_SOURCE_PINS_INVALID")
    if not isinstance(evidence.dependency_states, Mapping):
        raise WarmupRejected("WARMUP_DEPENDENCY_STATES_INVALID")
    if any(
        not isinstance(key, str)
        or not key.strip()
        or not isinstance(value, str)
        or value not in {state.value for state in WarmupState}
        for key, value in evidence.dependency_states.items()
    ):
        raise WarmupRejected("WARMUP_DEPENDENCY_STATES_INVALID")
    return evidence.source_pins


def evaluate_analytics_warmup(
    *,
    policy: AnalyticsWarmupPolicy,
    evidence: WarmupEvidence,
    evaluated_at: datetime,
) -> WarmupResult:
    """Evaluate warmup deterministically without requiring or writing Gold data.

    READY_OBSERVATION means the source window is valid and complete enough for
    calculation. READY additionally requires every declared analytics dependency
    to be READY. Neither state grants decision eligibility.
    """
    if not isinstance(policy, AnalyticsWarmupPolicy):
        raise WarmupRejected("WARMUP_POLICY_REQUIRED")
    pins = _validate_evidence(evidence)
    now = _aware(evaluated_at, "EVALUATED_AT")
    reasons: list[str] = []
    state = WarmupState.WARMING

    if evidence.invalidated:
        state, reasons = WarmupState.INVALIDATED, ["SOURCE_EVIDENCE_INVALIDATED"]
    elif evidence.observation_count == 0:
        state, reasons = WarmupState.COLD, ["NO_SOURCE_OBSERVATIONS"]
    else:
        start = _aware(evidence.window_start, "WINDOW_START")
        end = _aware(evidence.window_end, "WINDOW_END")
        latest = _aware(evidence.latest_observation_at, "LATEST_OBSERVATION")
        if start > end or end > now or latest > now or latest < start or latest > end:
            state, reasons = WarmupState.DEGRADED, ["SOURCE_WINDOW_CLOCK_INVALID"]
        elif not evidence.quality_passed:
            state, reasons = WarmupState.DEGRADED, ["SOURCE_QUALITY_GATE_FAILED"]
        elif len(pins) == 0:
            state, reasons = WarmupState.DEGRADED, ["EXACT_SOURCE_PINS_REQUIRED"]
        elif evidence.valid_observation_count < policy.minimum_observations:
            reasons.append("INSUFFICIENT_VALID_OBSERVATIONS")
        elif (end - start).total_seconds() < policy.minimum_window_seconds:
            reasons.append("INSUFFICIENT_HISTORY_WINDOW")
        elif (now - latest).total_seconds() > policy.maximum_age_seconds:
            state, reasons = WarmupState.DEGRADED, ["SOURCE_EVIDENCE_STALE"]
        elif evidence.maximum_observed_gap_seconds > policy.maximum_gap_seconds:
            state, reasons = WarmupState.DEGRADED, ["SOURCE_COVERAGE_GAP_EXCEEDS_POLICY"]
        else:
            state = WarmupState.READY_OBSERVATION
            missing = [
                dependency
                for dependency in policy.required_dependencies
                if evidence.dependency_states.get(dependency) != WarmupState.READY.value
            ]
            if missing:
                reasons.extend(f"DEPENDENCY_NOT_READY:{name}" for name in missing)
            else:
                state = WarmupState.READY
                reasons.append("WARMUP_REQUIREMENTS_SATISFIED")

    evidence_payload = {
        "instrument": evidence.instrument,
        "timeframe": evidence.timeframe,
        "observation_count": evidence.observation_count,
        "valid_observation_count": evidence.valid_observation_count,
        "window_start": evidence.window_start.isoformat() if evidence.window_start else None,
        "window_end": evidence.window_end.isoformat() if evidence.window_end else None,
        "latest_observation_at": (
            evidence.latest_observation_at.isoformat()
            if evidence.latest_observation_at
            else None
        ),
        "maximum_observed_gap_seconds": evidence.maximum_observed_gap_seconds,
        "source_pins": list(pins),
        "dependency_states": dict(sorted(evidence.dependency_states.items())),
        "quality_passed": evidence.quality_passed,
        "invalidated": evidence.invalidated,
    }
    evidence_sha = _sha256(_canonical(evidence_payload))
    checkpoint = WarmupCheckpoint(
        checkpoint_version="analytics-warmup-checkpoint@1",
        policy_id=policy.policy_id,
        policy_version=policy.policy_version,
        policy_sha256=policy.policy_sha256,
        analytics_family=policy.analytics_family,
        instrument=evidence.instrument,
        timeframe=evidence.timeframe,
        state=state.value,
        evaluated_at=now.isoformat(),
        source_pins=pins,
        evidence_sha256=evidence_sha,
        reasons=tuple(reasons),
    )
    return WarmupResult(
        state=state,
        reasons=tuple(reasons),
        policy_sha256=policy.policy_sha256,
        evidence_sha256=evidence_sha,
        checkpoint=checkpoint,
    )


def validate_warmup_checkpoint(
    checkpoint: WarmupCheckpoint,
    *,
    expected_policy_sha256: str,
    expected_source_pins: tuple[str, ...],
) -> None:
    """Reject checkpoint reuse under a changed policy or changed source lineage."""
    if not isinstance(checkpoint, WarmupCheckpoint):
        raise WarmupRejected("WARMUP_CHECKPOINT_REQUIRED")
    if _SHA256.fullmatch(expected_policy_sha256) is None:
        raise WarmupRejected("WARMUP_EXPECTED_POLICY_HASH_INVALID")
    if checkpoint.policy_sha256 != expected_policy_sha256:
        raise WarmupRejected("WARMUP_CHECKPOINT_POLICY_MISMATCH")
    if checkpoint.source_pins != expected_source_pins:
        raise WarmupRejected("WARMUP_CHECKPOINT_SOURCE_PINS_MISMATCH")
    if checkpoint.decision_eligible is not False:
        raise WarmupRejected("WARMUP_CHECKPOINT_ELIGIBILITY_MUST_REMAIN_FALSE")

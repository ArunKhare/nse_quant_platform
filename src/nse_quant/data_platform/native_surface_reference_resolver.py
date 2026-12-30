"""Exact-pinned resolver for native surface reference artifacts.

The resolver consumes three explicitly pinned, replay-verified Silver
assessments and explicitly selected source-record IDs. It never discovers a
latest assessment/record, chooses provider authority, writes Silver/Gold, or
asserts decision eligibility.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.json_codec import (
    loads,
    sha256_hex,
)
from nse_quant.data_platform.native_surface_reference_normalizers import (
    RATE_CONVENTION,
    ExpiryCalendarNormalizer,
    MatchedForwardNormalizer,
    RiskFreeRateNormalizer,
)
from nse_quant.data_platform.reference_data_silver import read_reference_data_silver

VERSION = "native-surface-reference-resolver@1"
MAX_EXPIRIES = 512
_SHA256 = re.compile(r"^[a-f0-9]{64}$")


@dataclass(frozen=True, slots=True)
class SilverAssessmentPin:
    """Exact immutable Silver revision and normalized context digest."""

    revision_id: str
    context_sha256: str

    def __post_init__(self) -> None:
        if not _SHA256.fullmatch(self.revision_id) or not _SHA256.fullmatch(self.context_sha256):
            raise ValueError("NATIVE_SURFACE_REFERENCE_EXACT_ASSESSMENT_PINS_REQUIRED")


def _aware_utc(value: object, code: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(code)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(code) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(code)
    return parsed.astimezone(UTC)


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _artifact(kind: str, data: object) -> tuple[bytes, str]:
    raw = _canonical({"kind": kind, "data": data})
    return raw, sha256_hex(raw)


def _accepted_record(
    assessment: dict[str, Any], source_record_id: str, *, dataset: str, subject: str
) -> dict[str, Any]:
    if (
        assessment.get("dataset") != dataset
        or assessment.get("subject") != subject
        or assessment.get("source_verified") is not True
        or assessment.get("supersession_resolved") is not True
        or assessment.get("decision_eligibility_asserted") is not False
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_ASSESSMENT_CONTRACT_MISMATCH")
    matches = [row for row in assessment.get("records", ()) if row.get("source_record_id") == source_record_id]
    if len(matches) != 1:
        raise ValueError("NATIVE_SURFACE_REFERENCE_SOURCE_RECORD_PIN_MISMATCH")
    record = matches[0]
    if record.get("status") != "ACCEPTED" or record.get("reason_code") is not None:
        raise ValueError("NATIVE_SURFACE_REFERENCE_SOURCE_RECORD_NOT_ACCEPTED")
    payload_hex = record.get("normalized_payload_hex")
    if not isinstance(payload_hex, str) or len(payload_hex) > 2_097_152:
        raise ValueError("NATIVE_SURFACE_REFERENCE_NORMALIZED_PAYLOAD_INVALID")
    try:
        raw = bytes.fromhex(payload_hex)
        value = loads(raw)
    except (ValueError, TypeError) as exc:
        raise ValueError("NATIVE_SURFACE_REFERENCE_NORMALIZED_PAYLOAD_INVALID") from exc
    if not isinstance(value, dict) or _canonical(value) != raw:
        raise ValueError("NATIVE_SURFACE_REFERENCE_NORMALIZED_PAYLOAD_INVALID")
    return value


def resolve_native_surface_reference_artifacts(
    bronze_reader: Any,
    silver_reader: Any,
    *,
    underlying: str,
    calendar_subject: str,
    as_of: datetime,
    calendar_pin: SilverAssessmentPin,
    calendar_source_record_id: str,
    forward_pin: SilverAssessmentPin,
    forward_source_record_ids: Mapping[str, str],
    rate_pin: SilverAssessmentPin,
    rate_source_record_ids: Mapping[str, str],
) -> dict[str, tuple[bytes, str]]:
    """Build exact calendar/forward/rate artifact bytes from explicit Silver pins.

    Each forward/rate expiry maps to one explicitly selected Silver source
    observation ID. Selection is caller-governed; no latest-row or provider
    precedence rule is inferred here.
    """
    if not isinstance(underlying, str) or not underlying.strip() or underlying.strip() != underlying:
        raise ValueError("NATIVE_SURFACE_REFERENCE_UNDERLYING_REQUIRED")
    if not isinstance(calendar_subject, str) or not calendar_subject.strip():
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_SUBJECT_REQUIRED")
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("NATIVE_SURFACE_REFERENCE_AS_OF_AWARE_REQUIRED")
    cutoff = as_of.astimezone(UTC)
    if (
        not isinstance(forward_source_record_ids, Mapping)
        or not isinstance(rate_source_record_ids, Mapping)
        or not 1 <= len(forward_source_record_ids) <= MAX_EXPIRIES
        or set(forward_source_record_ids) != set(rate_source_record_ids)
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_EXPIRY_SELECTION_MISMATCH")

    expiry_keys = set(forward_source_record_ids)
    if any(
        not isinstance(key, str)
        or _aware_utc(key, "NATIVE_SURFACE_REFERENCE_EXPIRY_CLOCK_INVALID").isoformat() != key
        or not isinstance(value, str)
        or not value.strip()
        for mapping in (forward_source_record_ids, rate_source_record_ids)
        for key, value in mapping.items()
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_RECORD_SELECTION_INVALID")

    calendar_assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        allow_shared_catalog=bronze_reader is silver_reader,
        revision_id=calendar_pin.revision_id,
        expected_context_sha256=calendar_pin.context_sha256,
        normalizer=ExpiryCalendarNormalizer(),
    )
    forward_assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        allow_shared_catalog=bronze_reader is silver_reader,
        revision_id=forward_pin.revision_id,
        expected_context_sha256=forward_pin.context_sha256,
        normalizer=MatchedForwardNormalizer(),
    )
    rate_assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        allow_shared_catalog=bronze_reader is silver_reader,
        revision_id=rate_pin.revision_id,
        expected_context_sha256=rate_pin.context_sha256,
        normalizer=RiskFreeRateNormalizer(),
    )

    calendar = _accepted_record(
        calendar_assessment,
        calendar_source_record_id,
        dataset="expiry_calendar",
        subject=calendar_subject,
    )
    calendar_available = _aware_utc(calendar.get("available_at"), "NATIVE_SURFACE_REFERENCE_CALENDAR_CLOCK_INVALID")
    closes = calendar.get("closes")
    if calendar_available > cutoff or not isinstance(closes, list) or not 1 <= len(closes) <= MAX_EXPIRIES:
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_NOT_AVAILABLE_OR_INVALID")
    canonical_closes = [
        _aware_utc(value, "NATIVE_SURFACE_REFERENCE_CALENDAR_CLOSE_INVALID").isoformat() for value in closes
    ]
    if canonical_closes != closes or canonical_closes != sorted(set(canonical_closes)):
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_CLOSES_INVALID")
    close_set = set(canonical_closes)
    if not expiry_keys.issubset(close_set):
        raise ValueError("NATIVE_SURFACE_REFERENCE_EXPIRY_NOT_IN_PINNED_CALENDAR")

    forwards: list[dict[str, Any]] = []
    rates: dict[str, dict[str, Any]] = {}
    for expiry_close in sorted(expiry_keys):
        forward = _accepted_record(
            forward_assessment,
            forward_source_record_ids[expiry_close],
            dataset="forward_observation",
            subject=underlying,
        )
        if (
            set(forward) != {"expiry_close", "kind", "evidence"}
            or forward["expiry_close"] != expiry_close
            or forward["kind"] != "matched_forward_observation"
            or not isinstance(forward["evidence"], dict)
            or set(forward["evidence"]) != {"underlying", "forward", "source", "source_time", "received_at"}
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_FORWARD_CONTRACT_MISMATCH")
        evidence = forward["evidence"]
        source_time = _aware_utc(evidence["source_time"], "NATIVE_SURFACE_REFERENCE_FORWARD_CLOCK_INVALID")
        received_at = _aware_utc(evidence["received_at"], "NATIVE_SURFACE_REFERENCE_FORWARD_CLOCK_INVALID")
        value = evidence["forward"]
        if (
            evidence["underlying"] != underlying
            or isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or float(value) <= 0
            or not isinstance(evidence["source"], str)
            or not evidence["source"]
            or source_time > received_at
            or source_time > cutoff
            or received_at > cutoff
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_FORWARD_EVIDENCE_INVALID")
        forwards.append(forward)

        rate = _accepted_record(
            rate_assessment,
            rate_source_record_ids[expiry_close],
            dataset="risk_free_rate",
            subject=underlying,
        )
        if (
            set(rate) != {"expiry_close", "annual_rate", "convention", "source", "available_at"}
            or rate["expiry_close"] != expiry_close
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_RATE_CONTRACT_MISMATCH")
        available_at = _aware_utc(rate["available_at"], "NATIVE_SURFACE_REFERENCE_RATE_CLOCK_INVALID")
        annual_rate = rate["annual_rate"]
        if (
            isinstance(annual_rate, bool)
            or not isinstance(annual_rate, (int, float))
            or not math.isfinite(float(annual_rate))
            or abs(float(annual_rate)) > 1
            or rate["convention"] != RATE_CONVENTION
            or not isinstance(rate["source"], str)
            or not rate["source"]
            or available_at > cutoff
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_RATE_EVIDENCE_INVALID")
        rates[expiry_close] = {
            "annual_rate": annual_rate,
            "convention": rate["convention"],
            "source": rate["source"],
            "available_at": available_at.isoformat(),
        }

    return {
        "calendar": _artifact("calendar", calendar),
        "forward": _artifact("forward", forwards),
        "rate": _artifact("rate", rates),
    }


def resolve_native_surface_reference_artifacts_with_rbi_proxy(
    bronze_reader: Any,
    silver_reader: Any,
    *,
    underlying: str,
    calendar_subject: str,
    as_of: datetime,
    session_start: datetime,
    session_id: str,
    calendar_pin: SilverAssessmentPin,
    calendar_source_record_id: str,
    forward_pin: SilverAssessmentPin,
    forward_source_record_ids: Mapping[str, str],
    rbi_proxy_pin: SilverAssessmentPin,
    rbi_proxy_source_record_id: str,
    calendar_normalizer: Any | None = None,
) -> dict[str, Any]:
    """Resolve calendar, matched forwards and RBI flat proxy from exact Silver pins.

    This is the RBI alternative to the direct expiry-specific risk-free-rate
    resolver above. It never requires or fabricates direct per-expiry rates.
    """
    if not isinstance(underlying, str) or not underlying.strip() or underlying.strip() != underlying:
        raise ValueError("NATIVE_SURFACE_REFERENCE_UNDERLYING_REQUIRED")
    if not isinstance(calendar_subject, str) or not calendar_subject.strip():
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_SUBJECT_REQUIRED")
    if (
        not isinstance(as_of, datetime)
        or as_of.tzinfo is None
        or as_of.utcoffset() is None
        or not isinstance(session_start, datetime)
        or session_start.tzinfo is None
        or session_start.utcoffset() is None
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_AWARE_CLOCKS_REQUIRED")
    cutoff = as_of.astimezone(UTC)
    freeze_at = session_start.astimezone(UTC)
    if freeze_at > cutoff:
        raise ValueError("NATIVE_SURFACE_REFERENCE_SESSION_FREEZE_AFTER_AS_OF")
    if not isinstance(forward_source_record_ids, Mapping) or not 1 <= len(forward_source_record_ids) <= MAX_EXPIRIES:
        raise ValueError("NATIVE_SURFACE_REFERENCE_FORWARD_SELECTION_INVALID")
    expiry_keys = set(forward_source_record_ids)
    if any(
        not isinstance(key, str)
        or _aware_utc(key, "NATIVE_SURFACE_REFERENCE_EXPIRY_CLOCK_INVALID").isoformat() != key
        or not isinstance(value, str)
        or not value.strip()
        for key, value in forward_source_record_ids.items()
    ):
        raise ValueError("NATIVE_SURFACE_REFERENCE_RECORD_SELECTION_INVALID")

    calendar_assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        allow_shared_catalog=bronze_reader is silver_reader,
        revision_id=calendar_pin.revision_id,
        expected_context_sha256=calendar_pin.context_sha256,
        normalizer=calendar_normalizer or ExpiryCalendarNormalizer(),
    )
    forward_assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        allow_shared_catalog=bronze_reader is silver_reader,
        revision_id=forward_pin.revision_id,
        expected_context_sha256=forward_pin.context_sha256,
        normalizer=MatchedForwardNormalizer(),
    )
    calendar = _accepted_record(
        calendar_assessment,
        calendar_source_record_id,
        dataset="expiry_calendar",
        subject=calendar_subject,
    )
    calendar_available = _aware_utc(calendar.get("available_at"), "NATIVE_SURFACE_REFERENCE_CALENDAR_CLOCK_INVALID")
    closes = calendar.get("closes")
    if calendar_available > cutoff or not isinstance(closes, list) or not 1 <= len(closes) <= MAX_EXPIRIES:
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_NOT_AVAILABLE_OR_INVALID")
    canonical_closes = [
        _aware_utc(value, "NATIVE_SURFACE_REFERENCE_CALENDAR_CLOSE_INVALID").isoformat() for value in closes
    ]
    if canonical_closes != closes or canonical_closes != sorted(set(canonical_closes)):
        raise ValueError("NATIVE_SURFACE_REFERENCE_CALENDAR_CLOSES_INVALID")
    if not expiry_keys.issubset(set(canonical_closes)):
        raise ValueError("NATIVE_SURFACE_REFERENCE_EXPIRY_NOT_IN_PINNED_CALENDAR")

    forwards: list[dict[str, Any]] = []
    for expiry_close in sorted(expiry_keys):
        forward = _accepted_record(
            forward_assessment,
            forward_source_record_ids[expiry_close],
            dataset="forward_observation",
            subject=underlying,
        )
        if (
            set(forward) != {"expiry_close", "kind", "evidence"}
            or forward["expiry_close"] != expiry_close
            or forward["kind"] != "matched_forward_observation"
            or not isinstance(forward["evidence"], dict)
            or set(forward["evidence"]) != {"underlying", "forward", "source", "source_time", "received_at"}
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_FORWARD_CONTRACT_MISMATCH")
        evidence = forward["evidence"]
        source_time = _aware_utc(evidence["source_time"], "NATIVE_SURFACE_REFERENCE_FORWARD_CLOCK_INVALID")
        received_at = _aware_utc(evidence["received_at"], "NATIVE_SURFACE_REFERENCE_FORWARD_CLOCK_INVALID")
        value = evidence["forward"]
        if (
            evidence["underlying"] != underlying
            or isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or float(value) <= 0
            or not isinstance(evidence["source"], str)
            or not evidence["source"]
            or source_time > received_at
            or source_time > cutoff
            or received_at > cutoff
        ):
            raise ValueError("NATIVE_SURFACE_REFERENCE_FORWARD_EVIDENCE_INVALID")
        forwards.append(forward)

    from nse_quant.data_platform.rbi_91day_tbill_proxy import resolve_rbi_91day_flat_proxy_artifact

    proxy_result = resolve_rbi_91day_flat_proxy_artifact(
        bronze_reader,
        silver_reader,
        assessment_pin=rbi_proxy_pin,
        subject="INR",
        underlying=underlying,
        source_record_id=rbi_proxy_source_record_id,
        session_id=session_id,
        session_start=session_start,
        expiry_closes=sorted(expiry_keys),
    )
    return {
        "artifacts": {
            "calendar": _artifact("calendar", calendar),
            "forward": _artifact("forward", forwards),
            "rate": proxy_result["rate"],
        },
        "rate_metadata": proxy_result["metadata"],
        "decision_eligibility_asserted": False,
    }

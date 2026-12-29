"""Exact-pin and source-selection tests for native surface reference resolution."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from nse_quant.data_platform import native_surface_reference_resolver as resolver
from nse_quant.data_platform.native_surface_reference_normalizers import (
    ExpiryCalendarNormalizer,
    MatchedForwardNormalizer,
    RiskFreeRateNormalizer,
)

AS_OF = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
EXPIRY = "2026-12-31T04:30:00+00:00"
CALENDAR_PIN = resolver.SilverAssessmentPin("a" * 64, "b" * 64)
FORWARD_PIN = resolver.SilverAssessmentPin("c" * 64, "d" * 64)
RATE_PIN = resolver.SilverAssessmentPin("e" * 64, "f" * 64)


def _record(source_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return {
        "source_record_id": source_id,
        "status": "ACCEPTED",
        "reason_code": None,
        "normalized_payload_hex": raw.hex(),
    }


def _assessments() -> dict[str, dict[str, Any]]:
    return {
        "calendar": {
            "dataset": "expiry_calendar",
            "subject": "NSE",
            "source_verified": True,
            "supersession_resolved": True,
            "decision_eligibility_asserted": False,
            "records": (
                _record(
                    "calendar-source-1",
                    {
                        "source": "reviewed-calendar",
                        "available_at": "2026-11-30T09:00:00+00:00",
                        "closes": [EXPIRY],
                    },
                ),
            ),
        },
        "forward": {
            "dataset": "forward_observation",
            "subject": "NIFTY",
            "source_verified": True,
            "supersession_resolved": True,
            "decision_eligibility_asserted": False,
            "records": (
                _record(
                    "forward-source-1",
                    {
                        "expiry_close": EXPIRY,
                        "kind": "matched_forward_observation",
                        "evidence": {
                            "underlying": "NIFTY",
                            "forward": 26250.0,
                            "source": "reviewed-forward",
                            "source_time": "2026-11-30T09:00:00+00:00",
                            "received_at": "2026-11-30T09:01:00+00:00",
                        },
                    },
                ),
            ),
        },
        "rate": {
            "dataset": "risk_free_rate",
            "subject": "NIFTY",
            "source_verified": True,
            "supersession_resolved": True,
            "decision_eligibility_asserted": False,
            "records": (
                _record(
                    "rate-source-1",
                    {
                        "expiry_close": EXPIRY,
                        "annual_rate": 0.0625,
                        "convention": "annual_continuously_compounded",
                        "source": "reviewed-rate",
                        "available_at": "2026-11-30T09:00:00+00:00",
                    },
                ),
            ),
        },
    }


def _resolve(monkeypatch: pytest.MonkeyPatch) -> dict[str, tuple[bytes, str]]:
    assessments = _assessments()
    calls: list[tuple[str, dict[str, Any]]] = []

    def fake_read(
        bronze: Any,
        silver: Any,
        *,
        revision_id: str,
        expected_context_sha256: str,
        normalizer: Any,
        allow_shared_catalog: bool = False,
    ) -> dict[str, Any]:
        if isinstance(normalizer, ExpiryCalendarNormalizer):
            key = "calendar"
            expected = CALENDAR_PIN
        elif isinstance(normalizer, MatchedForwardNormalizer):
            key = "forward"
            expected = FORWARD_PIN
        elif isinstance(normalizer, RiskFreeRateNormalizer):
            key = "rate"
            expected = RATE_PIN
        else:
            raise AssertionError("unexpected normalizer")
        assert (revision_id, expected_context_sha256) == (
            expected.revision_id,
            expected.context_sha256,
        )
        calls.append((key, {"bronze": bronze, "silver": silver}))
        return assessments[key]

    monkeypatch.setattr(resolver, "read_reference_data_silver", fake_read)
    result = resolver.resolve_native_surface_reference_artifacts(
        "bronze-reader",
        "silver-reader",
        underlying="NIFTY",
        calendar_subject="NSE",
        as_of=AS_OF,
        calendar_pin=CALENDAR_PIN,
        calendar_source_record_id="calendar-source-1",
        forward_pin=FORWARD_PIN,
        forward_source_record_ids={EXPIRY: "forward-source-1"},
        rate_pin=RATE_PIN,
        rate_source_record_ids={EXPIRY: "rate-source-1"},
    )
    assert [item[0] for item in calls] == ["calendar", "forward", "rate"]
    assert all(item[1] == {"bronze": "bronze-reader", "silver": "silver-reader"} for item in calls)
    return result


def test_resolver_builds_surface_compatible_artifacts_from_exact_assessment_pins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifacts = _resolve(monkeypatch)
    assert set(artifacts) == {"calendar", "forward", "rate"}

    decoded = {kind: json.loads(raw) for kind, (raw, digest) in artifacts.items()}
    for raw, digest in artifacts.values():
        assert hashlib.sha256(raw).hexdigest() == digest
    assert decoded["calendar"] == {
        "kind": "calendar",
        "data": {
            "source": "reviewed-calendar",
            "available_at": "2026-11-30T09:00:00+00:00",
            "closes": [EXPIRY],
        },
    }
    assert decoded["forward"]["data"][0]["kind"] == "matched_forward_observation"
    assert decoded["forward"]["data"][0]["evidence"]["underlying"] == "NIFTY"
    assert decoded["rate"]["data"] == {
        EXPIRY: {
            "annual_rate": 0.0625,
            "convention": "annual_continuously_compounded",
            "source": "reviewed-rate",
            "available_at": "2026-11-30T09:00:00+00:00",
        }
    }


def test_resolver_rejects_unmatched_expiry_selections(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        resolver,
        "read_reference_data_silver",
        lambda *args, **kwargs: pytest.fail("must reject before reading assessments"),
    )
    with pytest.raises(ValueError, match="NATIVE_SURFACE_REFERENCE_EXPIRY_SELECTION_MISMATCH"):
        resolver.resolve_native_surface_reference_artifacts(
            object(),
            object(),
            underlying="NIFTY",
            calendar_subject="NSE",
            as_of=AS_OF,
            calendar_pin=CALENDAR_PIN,
            calendar_source_record_id="calendar-source-1",
            forward_pin=FORWARD_PIN,
            forward_source_record_ids={EXPIRY: "forward-source-1"},
            rate_pin=RATE_PIN,
            rate_source_record_ids={},
        )


def test_resolver_rejects_quarantined_selected_source_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assessments = _assessments()
    assessments["forward"]["records"] = (
        {
            "source_record_id": "forward-source-1",
            "status": "QUARANTINED",
            "reason_code": "FORWARD_VALUE_INVALID",
            "normalized_payload_hex": None,
        },
    )
    monkeypatch.setattr(
        resolver,
        "read_reference_data_silver",
        lambda _bronze, _silver, *, normalizer, **_pins: assessments[
            "calendar"
            if isinstance(normalizer, ExpiryCalendarNormalizer)
            else "forward"
            if isinstance(normalizer, MatchedForwardNormalizer)
            else "rate"
        ],
    )
    with pytest.raises(ValueError, match="NATIVE_SURFACE_REFERENCE_SOURCE_RECORD_NOT_ACCEPTED"):
        resolver.resolve_native_surface_reference_artifacts(
            object(),
            object(),
            underlying="NIFTY",
            calendar_subject="NSE",
            as_of=AS_OF,
            calendar_pin=CALENDAR_PIN,
            calendar_source_record_id="calendar-source-1",
            forward_pin=FORWARD_PIN,
            forward_source_record_ids={EXPIRY: "forward-source-1"},
            rate_pin=RATE_PIN,
            rate_source_record_ids={EXPIRY: "rate-source-1"},
        )


def test_resolver_rejects_reference_evidence_after_as_of(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assessments = _assessments()
    assessments["rate"]["records"] = (
        _record(
            "rate-source-1",
            {
                "expiry_close": EXPIRY,
                "annual_rate": 0.0625,
                "convention": "annual_continuously_compounded",
                "source": "reviewed-rate",
                "available_at": "2026-11-30T11:00:00+00:00",
            },
        ),
    )
    monkeypatch.setattr(
        resolver,
        "read_reference_data_silver",
        lambda _bronze, _silver, *, normalizer, **_pins: assessments[
            "calendar"
            if isinstance(normalizer, ExpiryCalendarNormalizer)
            else "forward"
            if isinstance(normalizer, MatchedForwardNormalizer)
            else "rate"
        ],
    )
    with pytest.raises(ValueError, match="NATIVE_SURFACE_REFERENCE_RATE_EVIDENCE_INVALID"):
        resolver.resolve_native_surface_reference_artifacts(
            object(),
            object(),
            underlying="NIFTY",
            calendar_subject="NSE",
            as_of=AS_OF,
            calendar_pin=CALENDAR_PIN,
            calendar_source_record_id="calendar-source-1",
            forward_pin=FORWARD_PIN,
            forward_source_record_ids={EXPIRY: "forward-source-1"},
            rate_pin=RATE_PIN,
            rate_source_record_ids={EXPIRY: "rate-source-1"},
        )


def test_assessment_pin_requires_exact_sha256_values() -> None:
    with pytest.raises(ValueError, match="NATIVE_SURFACE_REFERENCE_EXACT_ASSESSMENT_PINS_REQUIRED"):
        resolver.SilverAssessmentPin("latest", "b" * 64)

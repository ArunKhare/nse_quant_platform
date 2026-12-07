from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest

from nse_quant.data_platform import native_surface_reference_owner as owner
from nse_quant.data_platform.native_surface_reference_resolver import SilverAssessmentPin

FREEZE_AT = datetime(2026, 11, 30, 9, 20, tzinfo=UTC)
EXPIRY = "2026-12-31T10:00:00+00:00"


def _hex(value: dict[str, object]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode().hex()


def _assessment(dataset: str, subject: str, records: list[dict[str, object]]) -> dict[str, object]:
    return {
        "dataset": dataset,
        "subject": subject,
        "source_verified": True,
        "supersession_resolved": True,
        "decision_eligibility_asserted": False,
        "records": records,
    }


def _row(source_record_id: str, payload: dict[str, object] | None = None) -> dict[str, object]:
    return {
        "source_record_id": source_record_id,
        "status": "ACCEPTED",
        "reason_code": None,
        "normalized_payload_hex": _hex(payload or {}),
    }


def test_owner_resolves_exact_source_records_and_persists_session_freeze(monkeypatch):
    calendar_pin = {"revision_id": "a" * 64, "context_sha256": "b" * 64}
    forward_pin = {"revision_id": "c" * 64, "context_sha256": "d" * 64}
    rbi_pin = SilverAssessmentPin("e" * 64, "f" * 64)
    calendar_assessment = _assessment(
        "expiry_calendar",
        "NIFTY",
        [
            _row(
                "nse-calendar-record",
                {
                    "source": "NSE_FO_MII_CONTRACT_MASTER:release",
                    "available_at": FREEZE_AT.isoformat(),
                    "closes": [EXPIRY],
                },
            )
        ],
    )
    forward_assessment = _assessment(
        "forward_observation",
        "NIFTY",
        [
            _row(
                "kite-forward-record",
                {
                    "expiry_close": EXPIRY,
                    "kind": "matched_forward_observation",
                    "evidence": {
                        "underlying": "NIFTY",
                        "forward": 26125.5,
                        "source": "KITE_NFO_FUTURES:NIFTY26DECFUT",
                        "source_time": FREEZE_AT.isoformat(),
                        "received_at": FREEZE_AT.isoformat(),
                    },
                },
            )
        ],
    )
    rbi_assessment = _assessment("risk_free_rate_proxy", "INR", [_row("rbi-91d-record")])

    calendar_acquisition_calls = []

    def acquire_calendar(*_args, **kwargs):
        calendar_acquisition_calls.append(kwargs)
        return {"assessment_pin": calendar_pin}

    monkeypatch.setattr(owner, "acquire_and_normalize_nse_expiry_calendar", acquire_calendar)
    forward_acquisition_calls = []

    def acquire_forwards(*_args, **kwargs):
        forward_acquisition_calls.append(kwargs)
        return {"assessment_pin": forward_pin}

    monkeypatch.setattr(
        owner,
        "acquire_and_normalize_kite_matched_forwards",
        acquire_forwards,
    )

    def read_silver(_bronze, _silver, *, normalizer, owner_managed=False, **_kwargs):
        assert owner_managed is True
        if normalizer.normalizer_id == "nse_expiry_calendar":
            return calendar_assessment
        if normalizer.normalizer_id == "native_matched_forward":
            return forward_assessment
        if normalizer.normalizer_id == "rbi_91day_tbill_yield":
            return rbi_assessment
        raise AssertionError(normalizer.normalizer_id)

    monkeypatch.setattr(owner, "read_reference_data_silver", read_silver)
    resolved_calls = []

    def resolve(*_args, **kwargs):
        resolved_calls.append(kwargs)
        return {
            "artifacts": {
                "calendar": (b"calendar", "1" * 64),
                "forward": (b"forward", "2" * 64),
                "rate": (b"rate", "3" * 64),
            },
            "rate_metadata": {"decision_eligibility_asserted": False},
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(owner, "resolve_native_surface_reference_artifacts_with_rbi_proxy", resolve)
    freeze_calls = []

    def freeze_writer(*, metadata, rate):
        freeze_calls.append((metadata, rate))
        return {"session_freeze_id": "freeze-1", "exact_retry": False}

    result = owner.acquire_resolve_and_freeze_native_surface_references(
        object(),
        object(),
        calendar_provider=object(),
        forward_provider=object(),
        underlying="NIFTY",
        session_id="2026-11-30",
        session_date=date(2026, 11, 30),
        rbi_assessment_pin=rbi_pin,
        freeze_writer=freeze_writer,
        actor_id="medallion_store_owner",
        code_revision="a" * 40,
        cycle_id="cycle-20261130T092000Z",
        session_freeze_at=FREEZE_AT - timedelta(minutes=1),
        include_artifacts=True,
        owner_managed=True,
    )

    assert result["status"] == "SESSION_RATE_FROZEN"
    assert calendar_acquisition_calls[0]["owner_managed"] is True
    assert forward_acquisition_calls[0]["owner_managed"] is True
    assert result["calendar_source_record_id"] == "nse-calendar-record"
    assert result["forward_source_record_ids"] == {EXPIRY: "kite-forward-record"}
    assert result["rbi_source_record_id"] == "rbi-91d-record"
    assert result["session_freeze_at"] == (FREEZE_AT - timedelta(minutes=1)).isoformat()
    assert result["as_of"] == FREEZE_AT.isoformat()
    assert result["decision_eligibility_asserted"] is False
    assert result["artifacts"]["calendar"] == (b"calendar", "1" * 64)
    assert forward_acquisition_calls[0]["acquisition_id"] == (
        "KITE:NIFTY:2026-11-30:cycle-20261130T092000Z"
    )
    assert resolved_calls[0]["as_of"] == FREEZE_AT
    assert resolved_calls[0]["session_start"] == FREEZE_AT - timedelta(minutes=1)
    assert resolved_calls[0]["calendar_normalizer"].version == "nse-expiry-calendar@1"
    assert freeze_calls == [({"decision_eligibility_asserted": False}, (b"rate", "3" * 64))]


def test_owner_rejects_ambiguous_forward_source_for_same_expiry(monkeypatch):
    pin = {"revision_id": "a" * 64, "context_sha256": "b" * 64}
    row = _row(
        "forward-1",
        {
            "expiry_close": EXPIRY,
            "evidence": {"received_at": FREEZE_AT.isoformat()},
        },
    )
    monkeypatch.setattr(
        owner,
        "acquire_and_normalize_nse_expiry_calendar",
        lambda *_args, **_kwargs: {"assessment_pin": pin},
    )
    monkeypatch.setattr(
        owner,
        "acquire_and_normalize_kite_matched_forwards",
        lambda *_args, **_kwargs: {"assessment_pin": pin},
    )
    monkeypatch.setattr(
        owner,
        "read_reference_data_silver",
        lambda _bronze, _silver, *, normalizer, **_kwargs: (
            _assessment("forward_observation", "NIFTY", [row, {**row, "source_record_id": "forward-2"}])
            if normalizer.normalizer_id == "native_matched_forward"
            else _assessment("expiry_calendar", "NIFTY", [_row("calendar-1")])
        ),
    )
    with pytest.raises(ValueError, match="FORWARD_EXPIRY_AMBIGUOUS"):
        owner.acquire_resolve_and_freeze_native_surface_references(
            object(),
            object(),
            calendar_provider=object(),
            forward_provider=object(),
            underlying="NIFTY",
            session_id="2026-11-30",
            session_date=date(2026, 11, 30),
            rbi_assessment_pin=SilverAssessmentPin("c" * 64, "d" * 64),
            freeze_writer=lambda **_kwargs: pytest.fail("freeze must not be written"),
            actor_id="medallion_store_owner",
            code_revision="a" * 40,
        )

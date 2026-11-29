from datetime import UTC, datetime, timedelta, tzinfo

import pytest

from nse_quant.analytics.constant_maturity_inputs import VERSION
from nse_quant.analytics.internal_cm_iv30_contract import resolve_replayed_internal_iv30


def _envelope(*, as_of: datetime | None = None) -> dict:
    at = as_of or datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    expiry_1 = at + timedelta(days=25)
    expiry_2 = at + timedelta(days=40)
    return {
        "replayed": True,
        "observation_id": "a" * 64,
        "surface_sha256": "b" * 64,
        "recording_job_id": "surface-job-1",
        "result": {
            "underlying": "NIFTY",
            "version": VERSION,
            "iv_source": "internal_cm",
            "mode": "observation",
            "decision_eligibility_asserted": False,
            "calendar_reference_id": "c" * 64,
            "forward_reference_ids": ["d" * 64, "e" * 64],
            "used_tokens": [101, 102],
            "as_of": at.isoformat(),
            "source_time": at.isoformat(),
            "received_at": at.isoformat(),
            "iv30": {
                "days": 30,
                "iv": 0.22,
                "lower_expiry": expiry_1.isoformat(),
                "upper_expiry": expiry_2.isoformat(),
                "upper_weight": 0.2,
            },
        },
    }


def test_replayed_internal_cm_iv30_is_accepted_for_vrp_input() -> None:
    at = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    value, metadata = resolve_replayed_internal_iv30(
        _envelope(as_of=at),
        underlying="NIFTY",
        decision_as_of=at + timedelta(seconds=10),
    )
    assert value == pytest.approx(0.22)
    assert metadata["source"] == "internal_cm"
    assert metadata["constant_maturity_30d"] is True
    assert metadata["gate_eligible"] is True
    assert metadata["decision_eligibility_asserted"] is False


@pytest.mark.parametrize(
    ("mutation", "reason"),
    [
        (lambda e: e.update(replayed=False), "native_surface_replay_not_asserted"),
        (
            lambda e: e.update(observation_id="not-a-pin"),
            "native_surface_recording_pins_invalid",
        ),
        (
            lambda e: e["result"].update(iv_source="india_vix"),
            "native_surface_identity_or_contract_mismatch",
        ),
        (
            lambda e: e["result"]["iv30"].update(days=90),
            "native_surface_iv30_tenor_missing",
        ),
    ],
)
def test_internal_cm_iv30_rejects_untrusted_or_incompatible_evidence(mutation, reason: str) -> None:
    envelope = _envelope()
    mutation(envelope)
    value, metadata = resolve_replayed_internal_iv30(
        envelope,
        underlying="NIFTY",
        decision_as_of=datetime(2026, 11, 29, 10, 0, tzinfo=UTC),
    )
    assert value is None
    assert metadata["gate_eligible"] is False
    assert metadata["reason"] == reason


def test_internal_cm_iv30_rejects_stale_surface() -> None:
    at = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    envelope = _envelope(as_of=at - timedelta(seconds=301))
    value, metadata = resolve_replayed_internal_iv30(
        envelope,
        underlying="NIFTY",
        decision_as_of=at,
    )
    assert value is None
    assert metadata["reason"] == "native_surface_iv30_stale"


def test_internal_cm_iv30_rejects_wrong_underlying_and_noncausal_clock() -> None:
    at = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    envelope = _envelope(as_of=at)
    value, metadata = resolve_replayed_internal_iv30(
        envelope,
        underlying="BANKNIFTY",
        decision_as_of=at,
    )
    assert value is None
    assert metadata["reason"] == "native_surface_identity_or_contract_mismatch"

    envelope = _envelope(as_of=at + timedelta(seconds=1))
    value, metadata = resolve_replayed_internal_iv30(
        envelope,
        underlying="NIFTY",
        decision_as_of=at,
    )
    assert value is None
    assert metadata["reason"] == "native_surface_iv30_non_causal_timestamps"


def test_internal_cm_iv30_rejects_timezone_without_offset() -> None:
    class InvalidTimezone(tzinfo):
        def utcoffset(self, dt):
            return None

        def dst(self, dt):
            return None

        def tzname(self, dt):
            return None

    value, metadata = resolve_replayed_internal_iv30(
        _envelope(),
        underlying="NIFTY",
        decision_as_of=datetime(2026, 11, 29, 10, 0, tzinfo=InvalidTimezone()),
    )
    assert value is None
    assert metadata["reason"] == "decision_as_of_timezone_required"

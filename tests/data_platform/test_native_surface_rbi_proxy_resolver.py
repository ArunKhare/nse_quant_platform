from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

from nse_quant.data_platform import native_surface_reference_resolver as resolver
from nse_quant.data_platform import rbi_91day_tbill_proxy as proxy

AS_OF = datetime(2026, 11, 30, 4, 0, tzinfo=UTC)
SESSION_START = datetime(2026, 11, 30, 3, 45, tzinfo=UTC)
EXPIRY = "2026-12-31T04:30:00+00:00"


def _record(source_record_id: str, payload: dict) -> dict:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return {
        "source_record_id": source_record_id,
        "status": "ACCEPTED",
        "reason_code": None,
        "normalized_payload_hex": raw.hex(),
    }


def test_combined_resolver_uses_rbi_proxy_without_direct_rate_pin(monkeypatch):
    calendar = {
        "dataset": "expiry_calendar",
        "subject": "NSE",
        "source_verified": True,
        "supersession_resolved": True,
        "decision_eligibility_asserted": False,
        "records": [
            _record(
                "calendar-1",
                {
                    "source": "NSE",
                    "available_at": "2026-11-30T02:00:00+00:00",
                    "closes": [EXPIRY],
                },
            )
        ],
    }
    forward = {
        "dataset": "forward_observation",
        "subject": "NIFTY",
        "source_verified": True,
        "supersession_resolved": True,
        "decision_eligibility_asserted": False,
        "records": [
            _record(
                "forward-1",
                {
                    "expiry_close": EXPIRY,
                    "kind": "matched_forward_observation",
                    "evidence": {
                        "underlying": "NIFTY",
                        "forward": 25000.0,
                        "source": "KITE_NFO",
                        "source_time": "2026-11-30T03:40:00+00:00",
                        "received_at": "2026-11-30T03:41:00+00:00",
                    },
                },
            )
        ],
    }

    def read_assessment(_bronze, _silver, *, normalizer, **_kwargs):
        return calendar if normalizer.normalizer_id == "native_expiry_calendar" else forward

    rate_raw = b'{"kind":"rate","data":{}}'
    rate_hash = hashlib.sha256(rate_raw).hexdigest()
    proxy_result = {
        "rate": (rate_raw, rate_hash),
        "metadata": {
            "quality_status": proxy.QUALITY_STATUS,
            "rate_methodology_id": proxy.METHODOLOGY_ID,
            "session_freeze_id": "f" * 64,
        },
        "decision_eligibility_asserted": False,
    }
    monkeypatch.setattr(resolver, "read_reference_data_silver", read_assessment)
    monkeypatch.setattr(proxy, "resolve_rbi_91day_flat_proxy_artifact", lambda *args, **kwargs: proxy_result)

    result = resolver.resolve_native_surface_reference_artifacts_with_rbi_proxy(
        object(),
        object(),
        underlying="NIFTY",
        calendar_subject="NSE",
        as_of=AS_OF,
        session_start=SESSION_START,
        session_id="NSE:2026-11-30",
        calendar_pin=resolver.SilverAssessmentPin("a" * 64, "b" * 64),
        calendar_source_record_id="calendar-1",
        forward_pin=resolver.SilverAssessmentPin("c" * 64, "d" * 64),
        forward_source_record_ids={EXPIRY: "forward-1"},
        rbi_proxy_pin=resolver.SilverAssessmentPin("e" * 64, "f" * 64),
        rbi_proxy_source_record_id="rbi-release-2026-11-25",
    )

    assert set(result["artifacts"]) == {"calendar", "forward", "rate"}
    assert result["artifacts"]["rate"] == (rate_raw, rate_hash)
    assert result["rate_metadata"]["quality_status"] == proxy.QUALITY_STATUS
    assert result["decision_eligibility_asserted"] is False

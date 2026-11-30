from __future__ import annotations

import base64
import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from nse_quant.data_platform import rbi_91day_tbill_proxy as proxy

IST = ZoneInfo("Asia/Kolkata")
RAW_RESULT_RESPONSE = b"<html><title>RBI 91-Day T-Bill Auction Result</title></html>"
RAW_NOTICE_RESPONSE = b"<html><title>RBI 91-Day T-Bill Auction Notice</title></html>"
RAW_RESPONSE = (
    b"RBI91D-RESULT\x00"
    + len(RAW_RESULT_RESPONSE).to_bytes(8, "big")
    + RAW_RESULT_RESPONSE
    + b"RBI91D-NOTICE\x00"
    + len(RAW_NOTICE_RESPONSE).to_bytes(8, "big")
    + RAW_NOTICE_RESPONSE
)
RAW_SHA = hashlib.sha256(RAW_RESPONSE).hexdigest()
NOTICE_SHA = hashlib.sha256(RAW_NOTICE_RESPONSE).hexdigest()
FIRST_SEEN = datetime(2026, 11, 25, 10, 0, tzinfo=UTC)
RECEIVED = FIRST_SEEN + timedelta(seconds=3)
SESSION_START = datetime(2026, 11, 30, 9, 15, tzinfo=IST)


def _payload(**overrides):
    document = {
        "auction_date": "2026-11-25",
        "tenor_days": 91,
        "cutoff_price": 98.5541,
        "cutoff_ytm_percent": 5.8846,
        "published_date": "2026-11-25",
        "first_seen_at": FIRST_SEEN.isoformat(),
        "source_release_id": "2026-2027/1561",
        "source_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64039",
        "auction_notice_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64014",
        "auction_notice_release_id": "2026-2027/1536",
        "auction_notice_response_sha256": NOTICE_SHA,
        "source_response_base64": base64.b64encode(RAW_RESPONSE).decode("ascii"),
        "source_response_sha256": RAW_SHA,
    }
    document.update(overrides)
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode()


def _row(payload: bytes | None = None):
    return {
        "source_record_id": "rbi-release-2026-11-25",
        "payload": _payload() if payload is None else payload,
        "source_available_at": FIRST_SEEN,
        "received_at": RECEIVED,
    }


def _assessment(payload: dict | None = None):
    observation = {
        "auction_date": "2026-11-25",
        "tenor_days": 91,
        "cutoff_price": 98.5541,
        "cutoff_ytm_percent": 5.8846,
        "published_date": "2026-11-25",
        "first_seen_at": FIRST_SEEN.isoformat(),
        "received_at": RECEIVED.isoformat(),
        "source_release_id": "2026-2027/1561",
        "source_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64039",
        "auction_notice_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64014",
        "auction_notice_release_id": "2026-2027/1536",
        "auction_notice_response_sha256": NOTICE_SHA,
        "source_response_sha256": RAW_SHA,
    }
    if payload is not None:
        observation.update(payload)
    normalized = json.dumps(observation, sort_keys=True, separators=(",", ":")).encode()
    return {
        "dataset": proxy.DATASET,
        "subject": "INR",
        "source_verified": True,
        "supersession_resolved": True,
        "decision_eligibility_asserted": False,
        "records": [
            {
                "source_record_id": "rbi-release-2026-11-25",
                "status": "ACCEPTED",
                "reason_code": None,
                "normalized_payload_hex": normalized.hex(),
            }
        ],
    }


def _resolve(monkeypatch, assessment=None, *, session_start=SESSION_START):
    monkeypatch.setattr(
        proxy,
        "read_reference_data_silver",
        lambda *args, **kwargs: _assessment() if assessment is None else assessment,
    )
    return proxy.resolve_rbi_91day_flat_proxy_artifact(
        object(),
        object(),
        assessment_pin=proxy.SilverAssessmentPin("a" * 64, "b" * 64),
        subject="INR",
        underlying="NIFTY",
        source_record_id="rbi-release-2026-11-25",
        session_id="NSE:2026-11-30",
        session_start=session_start,
        expiry_closes=[
            "2026-12-31T10:00:00+05:30",
            "2027-01-28T10:00:00+05:30",
        ],
    )


def test_rbi_normalizer_preserves_native_yield_and_raw_response_hash():
    normalized = proxy.RBI91DayTBillYieldNormalizer().normalize(
        dataset=proxy.DATASET,
        subject="INR",
        records=(_row(),),
    )[0]

    assert normalized.status == "ACCEPTED"
    assert normalized.effective_from == FIRST_SEEN
    document = json.loads(normalized.normalized_payload)
    assert document["cutoff_ytm_percent"] == 5.8846
    assert document["tenor_days"] == 91
    assert document["source_response_sha256"] == RAW_SHA
    assert "annual_rate" not in document


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"tenor_days": 182}, "RBI_TBILL_PROXY_TENOR_MISMATCH"),
        ({"source_response_sha256": "0" * 64}, "RBI_TBILL_PROXY_RAW_RESPONSE_HASH_MISMATCH"),
        ({"source_url": "https://example.com/auction"}, "RBI_TBILL_PROXY_SOURCE_URL_INVALID"),
        ({"auction_notice_response_sha256": "0" * 64}, "RBI_TBILL_PROXY_AUCTION_NOTICE_HASH_MISMATCH"),
        ({"cutoff_ytm_percent": float("nan")}, "RBI_TBILL_PROXY_NONFINITE_JSON"),
    ],
)
def test_rbi_normalizer_quarantines_invalid_native_source(override, reason):
    result = proxy.RBI91DayTBillYieldNormalizer().normalize(
        dataset=proxy.DATASET,
        subject="INR",
        records=(_row(_payload(**override)),),
    )[0]

    assert result.status == "QUARANTINED"
    assert result.reason_code == reason
    assert result.normalized_payload is None


def test_rbi_normalizer_rejects_bronze_source_clock_mismatch():
    row = _row()
    row["source_available_at"] = FIRST_SEEN + timedelta(seconds=1)

    result = proxy.RBI91DayTBillYieldNormalizer().normalize(
        dataset=proxy.DATASET,
        subject="INR",
        records=(row,),
    )[0]

    assert result.status == "QUARANTINED"
    assert result.reason_code == "RBI_TBILL_PROXY_SOURCE_CLOCK_MISMATCH"


def test_resolver_derives_one_flat_rate_and_returns_provisional_lineage(monkeypatch):
    result = _resolve(monkeypatch)
    rates = json.loads(result["rate"][0])["data"]
    expected = math.log1p((5.8846 / 100.0) * (91 / 365)) / (91 / 365)

    assert len(rates) == 2
    assert all(row["annual_rate"] == pytest.approx(expected) for row in rates.values())
    assert {row["source"] for row in rates.values()} == {
        "RBI_91D_TBILL_PRIMARY_AUCTION:2026-2027/1561"
    }
    assert result["metadata"]["quality_status"] == proxy.QUALITY_STATUS
    assert result["metadata"]["rate_methodology_id"] == proxy.METHODOLOGY_ID
    assert result["metadata"]["derived_continuous_rate"] == pytest.approx(expected)
    assert result["metadata"]["decision_eligibility_asserted"] is False
    assert result["decision_eligibility_asserted"] is False
    assert result["rate"][1] == hashlib.sha256(result["rate"][0]).hexdigest()


def test_resolver_fails_closed_for_stale_auction(monkeypatch):
    stale = _assessment({"auction_date": "2026-11-19"})
    with pytest.raises(ValueError, match="RBI_TBILL_PROXY_STALE_AT_SESSION_FREEZE"):
        _resolve(monkeypatch, stale)


def test_resolver_fails_closed_when_source_was_first_seen_after_session_start(monkeypatch):
    late = _assessment(
        {"first_seen_at": (SESSION_START.astimezone(UTC) + timedelta(minutes=1)).isoformat()}
    )
    with pytest.raises(ValueError, match="RBI_TBILL_PROXY_NOT_AVAILABLE_AT_SESSION_FREEZE"):
        _resolve(monkeypatch, late)


def test_resolver_fails_closed_for_quarantined_or_missing_record(monkeypatch):
    quarantined = _assessment()
    quarantined["records"][0]["status"] = "QUARANTINED"
    with pytest.raises(ValueError, match="RBI_TBILL_PROXY_SOURCE_RECORD_NOT_ACCEPTED"):
        _resolve(monkeypatch, quarantined)

    missing = _assessment()
    missing["records"] = []
    with pytest.raises(ValueError, match="RBI_TBILL_PROXY_SOURCE_RECORD_PIN_MISMATCH"):
        _resolve(monkeypatch, missing)


def test_session_freeze_id_is_stable_and_underlying_scoped():
    first = proxy.rbi_session_freeze_id(
        session_id="NSE:2026-11-30", underlying="NIFTY"
    )
    repeated = proxy.rbi_session_freeze_id(
        session_id="NSE:2026-11-30", underlying="NIFTY"
    )
    banknifty = proxy.rbi_session_freeze_id(
        session_id="NSE:2026-11-30", underlying="BANKNIFTY"
    )

    assert first == repeated
    assert first != banknifty
    assert len(first) == 64


def test_resolver_fails_closed_when_bronze_receipt_is_after_session_freeze(monkeypatch):
    late_receipt = _assessment(
        {"received_at": (SESSION_START.astimezone(UTC) + timedelta(seconds=1)).isoformat()}
    )
    with pytest.raises(ValueError, match="RBI_TBILL_PROXY_NOT_AVAILABLE_AT_SESSION_FREEZE"):
        _resolve(monkeypatch, late_receipt)

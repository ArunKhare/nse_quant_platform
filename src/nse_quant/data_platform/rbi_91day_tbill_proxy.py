"""RBI 91-day Treasury-bill auction observation and flat-proxy resolver.

The raw auction observation is deliberately separate from an expiry-specific
risk-free-rate record. Bronze retains the exact provider envelope (including
the base64-encoded original RBI response); Silver retains validated native
YTM semantics; the resolver derives a session-frozen flat rate artifact.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import urlparse

from nse_quant.data_platform.native_surface_reference_resolver import SilverAssessmentPin
from nse_quant.data_platform.reference_data_silver import (
    NormalizedReferenceRecord,
    read_reference_data_silver,
)

DATASET = "risk_free_rate_proxy"
NORMALIZER_ID = "rbi_91day_tbill_yield"
NORMALIZER_VERSION = "rbi-91day-tbill-yield@1"
METHODOLOGY_ID = "rbi-91d-tbill-flat-proxy@1"
QUALITY_STATUS = "PROVISIONAL_RBI_91D_FLAT_PROXY"
TENOR_DAYS = 91
ACT365_DAYS = 365
MAX_AGE_CALENDAR_DAYS = 10
MAX_EXPIRIES = 512
MAX_RESPONSE_BYTES = 524_288
RATE_CONVENTION = "annual_continuously_compounded"
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_RELEASE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")


def rbi_session_freeze_id(*, session_id: str, underlying: str) -> str:
    """Return a stable, underlying-scoped key for one methodology/session freeze."""
    if (
        not isinstance(session_id, str)
        or not session_id.strip()
        or session_id.strip() != session_id
        or not isinstance(underlying, str)
        or not underlying.strip()
        or underlying.strip() != underlying
    ):
        raise ValueError("RBI_TBILL_PROXY_SESSION_IDENTITY_REQUIRED")
    identity = f"{METHODOLOGY_ID}|{underlying}|{session_id}".encode()
    return hashlib.sha256(identity).hexdigest()


def _unpack_response_bundle(raw: bytes) -> tuple[bytes, bytes]:
    result_marker = b"RBI91D-RESULT\x00"
    notice_marker = b"RBI91D-NOTICE\x00"
    if not raw.startswith(result_marker):
        raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BUNDLE_INVALID")
    offset = len(result_marker)
    if len(raw) < offset + 8:
        raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BUNDLE_INVALID")
    result_size = int.from_bytes(raw[offset : offset + 8], "big")
    offset += 8
    result_end = offset + result_size
    if result_size <= 0 or result_end + len(notice_marker) + 8 > len(raw):
        raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BUNDLE_INVALID")
    result_raw = raw[offset:result_end]
    offset = result_end
    if raw[offset : offset + len(notice_marker)] != notice_marker:
        raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BUNDLE_INVALID")
    offset += len(notice_marker)
    notice_size = int.from_bytes(raw[offset : offset + 8], "big")
    offset += 8
    notice_end = offset + notice_size
    if notice_size <= 0 or notice_end != len(raw):
        raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BUNDLE_INVALID")
    return result_raw, raw[offset:notice_end]


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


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


def _iso_date(value: object, code: str) -> date:
    if not isinstance(value, str):
        raise ValueError(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(code) from exc
    if parsed.isoformat() != value:
        raise ValueError(code)
    return parsed


def _number(value: object, *, positive: bool, code: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(code)
    parsed = float(value)
    if not math.isfinite(parsed) or (positive and parsed <= 0):
        raise ValueError(code)
    return parsed


def _quarantine(row: dict[str, Any], record_key: str, reason: str) -> NormalizedReferenceRecord:
    return NormalizedReferenceRecord(
        source_record_id=row["source_record_id"],
        record_key=record_key,
        normalized_payload=None,
        status="QUARANTINED",
        reason_code=reason,
    )


class RBI91DayTBillYieldNormalizer:
    """Validate one native RBI 91-day primary-auction cut-off YTM observation."""

    normalizer_id = NORMALIZER_ID
    version = NORMALIZER_VERSION

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        if dataset != DATASET:
            raise ValueError("RBI_TBILL_PROXY_DATASET_MISMATCH")
        if subject != "INR":
            raise ValueError("RBI_TBILL_PROXY_SUBJECT_MISMATCH")

        output: list[NormalizedReferenceRecord] = []
        seen_release_ids: set[str] = set()
        for row in records:
            record_key = f"rbi91d:{row['source_record_id']}"
            try:
                raw = row["payload"]
                if type(raw) is not bytes or not 0 < len(raw) <= MAX_RESPONSE_BYTES:
                    raise ValueError("RBI_TBILL_PROXY_PAYLOAD_BOUND")

                def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
                    result: dict[str, Any] = {}
                    for key, value in items:
                        if key in result:
                            raise ValueError("RBI_TBILL_PROXY_DUPLICATE_JSON_KEY")
                        result[key] = value
                    return result

                def invalid(_value: str) -> Any:
                    raise ValueError("RBI_TBILL_PROXY_NONFINITE_JSON")

                try:
                    doc = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise ValueError("RBI_TBILL_PROXY_JSON_INVALID") from exc
                required = {
                    "auction_date",
                    "tenor_days",
                    "cutoff_price",
                    "cutoff_ytm_percent",
                    "published_date",
                    "first_seen_at",
                    "source_release_id",
                    "source_url",
                    "auction_notice_url",
                    "auction_notice_release_id",
                    "auction_notice_response_sha256",
                    "source_response_base64",
                    "source_response_sha256",
                }
                if not isinstance(doc, dict) or set(doc) != required:
                    raise ValueError("RBI_TBILL_PROXY_FIELDS_MISMATCH")

                auction_date = _iso_date(doc["auction_date"], "RBI_TBILL_PROXY_AUCTION_DATE_INVALID")
                published_date = _iso_date(doc["published_date"], "RBI_TBILL_PROXY_PUBLICATION_DATE_INVALID")
                if published_date < auction_date:
                    raise ValueError("RBI_TBILL_PROXY_PUBLICATION_BEFORE_AUCTION")
                if type(doc["tenor_days"]) is not int or doc["tenor_days"] != TENOR_DAYS:
                    raise ValueError("RBI_TBILL_PROXY_TENOR_MISMATCH")
                cutoff_price = _number(
                    doc["cutoff_price"], positive=True, code="RBI_TBILL_PROXY_CUTOFF_PRICE_INVALID"
                )
                cutoff_ytm = _number(
                    doc["cutoff_ytm_percent"], positive=False, code="RBI_TBILL_PROXY_YTM_INVALID"
                )
                if not -100.0 < cutoff_ytm <= 100.0:
                    raise ValueError("RBI_TBILL_PROXY_YTM_OUT_OF_RANGE")

                first_seen_at = _aware_utc(doc["first_seen_at"], "RBI_TBILL_PROXY_FIRST_SEEN_CLOCK_INVALID")
                source_clock = row.get("source_available_at")
                if (
                    not isinstance(source_clock, datetime)
                    or source_clock.tzinfo is None
                    or source_clock.utcoffset() is None
                ):
                    raise ValueError("RBI_TBILL_PROXY_SOURCE_CLOCK_MISSING")
                if source_clock.astimezone(UTC) != first_seen_at:
                    raise ValueError("RBI_TBILL_PROXY_SOURCE_CLOCK_MISMATCH")
                received_at = row.get("received_at")
                if (
                    not isinstance(received_at, datetime)
                    or received_at.tzinfo is None
                    or received_at.utcoffset() is None
                ):
                    raise ValueError("RBI_TBILL_PROXY_RECEIPT_CLOCK_INVALID")
                received_utc = received_at.astimezone(UTC)
                if first_seen_at > received_utc:
                    raise ValueError("RBI_TBILL_PROXY_FIRST_SEEN_AFTER_RECEIPT")

                release_id = doc["source_release_id"]
                if not isinstance(release_id, str) or _RELEASE_ID.fullmatch(release_id) is None:
                    raise ValueError("RBI_TBILL_PROXY_RELEASE_ID_INVALID")
                if release_id in seen_release_ids:
                    raise ValueError("RBI_TBILL_PROXY_DUPLICATE_RELEASE_ID")
                seen_release_ids.add(release_id)

                source_url = doc["source_url"]
                parsed_url = urlparse(source_url) if isinstance(source_url, str) else None
                if (
                    parsed_url is None
                    or parsed_url.scheme != "https"
                    or parsed_url.hostname not in {"rbi.org.in", "www.rbi.org.in"}
                ):
                    raise ValueError("RBI_TBILL_PROXY_SOURCE_URL_INVALID")

                notice_url = doc["auction_notice_url"]
                notice_parsed = urlparse(notice_url) if isinstance(notice_url, str) else None
                notice_release_id = doc["auction_notice_release_id"]
                notice_hash = doc["auction_notice_response_sha256"]
                if (
                    notice_parsed is None
                    or notice_parsed.scheme != "https"
                    or notice_parsed.hostname not in {"rbi.org.in", "www.rbi.org.in"}
                    or not isinstance(notice_release_id, str)
                    or _RELEASE_ID.fullmatch(notice_release_id) is None
                    or not isinstance(notice_hash, str)
                    or _SHA256.fullmatch(notice_hash) is None
                ):
                    raise ValueError("RBI_TBILL_PROXY_AUCTION_NOTICE_IDENTITY_INVALID")

                encoded = doc["source_response_base64"]
                if not isinstance(encoded, str) or len(encoded) > ((MAX_RESPONSE_BYTES + 2) // 3) * 4:
                    raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_BOUND")
                try:
                    source_bytes = base64.b64decode(encoded, validate=True)
                except (binascii.Error, ValueError) as exc:
                    raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_ENCODING_INVALID") from exc
                source_hash = doc["source_response_sha256"]
                if (
                    not isinstance(source_hash, str)
                    or _SHA256.fullmatch(source_hash) is None
                    or len(source_bytes) == 0
                    or hashlib.sha256(source_bytes).hexdigest() != source_hash
                ):
                    raise ValueError("RBI_TBILL_PROXY_RAW_RESPONSE_HASH_MISMATCH")
                _result_bytes, notice_bytes = _unpack_response_bundle(source_bytes)
                if hashlib.sha256(notice_bytes).hexdigest() != notice_hash:
                    raise ValueError("RBI_TBILL_PROXY_AUCTION_NOTICE_HASH_MISMATCH")

                normalized = {
                    "auction_date": auction_date.isoformat(),
                    "tenor_days": TENOR_DAYS,
                    "cutoff_price": cutoff_price,
                    "cutoff_ytm_percent": cutoff_ytm,
                    "published_date": published_date.isoformat(),
                    "first_seen_at": first_seen_at.isoformat(),
                    "received_at": received_utc.isoformat(),
                    "source_release_id": release_id,
                    "source_url": source_url,
                    "auction_notice_url": notice_url,
                    "auction_notice_release_id": notice_release_id,
                    "auction_notice_response_sha256": notice_hash,
                    "source_response_sha256": source_hash,
                }
                output.append(
                    NormalizedReferenceRecord(
                        source_record_id=row["source_record_id"],
                        record_key=f"rbi91d:{release_id}",
                        normalized_payload=_canonical(normalized),
                        effective_from=first_seen_at,
                    )
                )
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                reason = str(exc) if str(exc).isupper() else "RBI_TBILL_PROXY_SOURCE_INVALID"
                output.append(_quarantine(row, record_key, reason))
        return tuple(output)


def resolve_rbi_91day_flat_proxy_artifact(
    bronze_reader: Any,
    silver_reader: Any,
    *,
    assessment_pin: SilverAssessmentPin,
    subject: str,
    underlying: str,
    source_record_id: str,
    session_id: str,
    session_start: datetime,
    expiry_closes: Sequence[str],
) -> dict[str, Any]:
    """Resolve one exact RBI Silver record into a flat, session-frozen rate artifact.

    The caller must explicitly select the Silver assessment and source record.
    This function never discovers a latest record or changes an existing
    session selection. Persist the returned metadata with the surface policy
    and retain the returned artifact bytes/hash as the exact rate artifact.
    """
    if subject != "INR":
        raise ValueError("RBI_TBILL_PROXY_SUBJECT_MISMATCH")
    if not isinstance(underlying, str) or not underlying.strip() or underlying.strip() != underlying:
        raise ValueError("RBI_TBILL_PROXY_UNDERLYING_REQUIRED")
    if (
        not isinstance(source_record_id, str)
        or not source_record_id.strip()
        or not isinstance(session_id, str)
        or not session_id.strip()
    ):
        raise ValueError("RBI_TBILL_PROXY_SESSION_AND_SOURCE_PINS_REQUIRED")
    if (
        not isinstance(session_start, datetime)
        or session_start.tzinfo is None
        or session_start.utcoffset() is None
    ):
        raise ValueError("RBI_TBILL_PROXY_SESSION_START_AWARE_REQUIRED")
    freeze_at = session_start.astimezone(UTC)
    if not isinstance(expiry_closes, Sequence) or isinstance(expiry_closes, (str, bytes)):
        raise ValueError("RBI_TBILL_PROXY_EXPIRY_LIST_REQUIRED")
    if not 1 <= len(expiry_closes) <= MAX_EXPIRIES:
        raise ValueError("RBI_TBILL_PROXY_EXPIRY_COUNT_INVALID")

    parsed_closes = [_aware_utc(value, "RBI_TBILL_PROXY_EXPIRY_CLOCK_INVALID") for value in expiry_closes]
    close_keys = [value.isoformat() for value in parsed_closes]
    if len(set(close_keys)) != len(close_keys):
        raise ValueError("RBI_TBILL_PROXY_DUPLICATE_EXPIRY")

    assessment = read_reference_data_silver(
        bronze_reader,
        silver_reader,
        revision_id=assessment_pin.revision_id,
        expected_context_sha256=assessment_pin.context_sha256,
        normalizer=RBI91DayTBillYieldNormalizer(),
    )
    if (
        assessment.get("dataset") != DATASET
        or assessment.get("subject") != subject
        or assessment.get("source_verified") is not True
        or assessment.get("supersession_resolved") is not True
        or assessment.get("decision_eligibility_asserted") is not False
    ):
        raise ValueError("RBI_TBILL_PROXY_ASSESSMENT_CONTRACT_MISMATCH")
    matches = [
        row for row in assessment.get("records", ()) if row.get("source_record_id") == source_record_id
    ]
    if len(matches) != 1:
        raise ValueError("RBI_TBILL_PROXY_SOURCE_RECORD_PIN_MISMATCH")
    selected = matches[0]
    if selected.get("status") != "ACCEPTED" or selected.get("reason_code") is not None:
        raise ValueError("RBI_TBILL_PROXY_SOURCE_RECORD_NOT_ACCEPTED")
    payload_hex = selected.get("normalized_payload_hex")
    if not isinstance(payload_hex, str) or len(payload_hex) > 131_072:
        raise ValueError("RBI_TBILL_PROXY_NORMALIZED_PAYLOAD_INVALID")
    try:
        payload_raw = bytes.fromhex(payload_hex)
        observation = json.loads(payload_raw)
    except (ValueError, TypeError) as exc:
        raise ValueError("RBI_TBILL_PROXY_NORMALIZED_PAYLOAD_INVALID") from exc
    if not isinstance(observation, dict) or _canonical(observation) != payload_raw:
        raise ValueError("RBI_TBILL_PROXY_NORMALIZED_PAYLOAD_INVALID")

    auction_date = _iso_date(observation.get("auction_date"), "RBI_TBILL_PROXY_AUCTION_DATE_INVALID")
    published_date = _iso_date(observation.get("published_date"), "RBI_TBILL_PROXY_PUBLICATION_DATE_INVALID")
    first_seen_at = _aware_utc(observation.get("first_seen_at"), "RBI_TBILL_PROXY_FIRST_SEEN_CLOCK_INVALID")
    received_at = _aware_utc(observation.get("received_at"), "RBI_TBILL_PROXY_RECEIPT_CLOCK_INVALID")
    if (
        type(observation.get("tenor_days")) is not int
        or observation.get("tenor_days") != TENOR_DAYS
        or published_date > freeze_at.date()
        or auction_date > freeze_at.date()
        or first_seen_at > freeze_at
        or received_at > freeze_at
        or received_at < first_seen_at
    ):
        raise ValueError("RBI_TBILL_PROXY_NOT_AVAILABLE_AT_SESSION_FREEZE")
    age_days = (freeze_at.date() - auction_date).days
    if age_days < 0 or age_days > MAX_AGE_CALENDAR_DAYS:
        raise ValueError("RBI_TBILL_PROXY_STALE_AT_SESSION_FREEZE")

    ytm_percent = _number(
        observation.get("cutoff_ytm_percent"),
        positive=False,
        code="RBI_TBILL_PROXY_YTM_INVALID",
    )
    y = ytm_percent / 100.0
    tenor_years = TENOR_DAYS / ACT365_DAYS
    discount_denominator = 1.0 + y * tenor_years
    if discount_denominator <= 0:
        raise ValueError("RBI_TBILL_PROXY_DISCOUNT_FACTOR_INVALID")
    continuous_rate = math.log1p(y * tenor_years) / tenor_years
    if not math.isfinite(continuous_rate) or abs(continuous_rate) > 1:
        raise ValueError("RBI_TBILL_PROXY_DERIVED_RATE_OUT_OF_RANGE")

    release_id = observation["source_release_id"]
    source_label = f"RBI_91D_TBILL_PRIMARY_AUCTION:{release_id}"
    rate_map = {
        expiry: {
            "annual_rate": continuous_rate,
            "convention": RATE_CONVENTION,
            "source": source_label,
            "available_at": first_seen_at.isoformat(),
        }
        for expiry in sorted(close_keys)
    }
    artifact = _canonical({"kind": "rate", "data": rate_map})
    artifact_sha256 = hashlib.sha256(artifact).hexdigest()
    metadata = {
        "quality_status": QUALITY_STATUS,
        "rate_methodology_id": METHODOLOGY_ID,
        "decision_eligibility_asserted": False,
        "session_id": session_id,
        "underlying": underlying,
        "session_frozen_at": freeze_at.isoformat(),
        "session_freeze_id": rbi_session_freeze_id(session_id=session_id, underlying=underlying),
        "auction_date": auction_date.isoformat(),
        "published_date": published_date.isoformat(),
        "first_seen_at": first_seen_at.isoformat(),
        "received_at": received_at.isoformat(),
        "source_release_id": release_id,
        "source_url": observation["source_url"],
        "auction_notice_url": observation["auction_notice_url"],
        "auction_notice_release_id": observation["auction_notice_release_id"],
        "auction_notice_response_sha256": observation["auction_notice_response_sha256"],
        "source_response_sha256": observation["source_response_sha256"],
        "source_record_id": source_record_id,
        "silver_revision_id": assessment_pin.revision_id,
        "silver_context_sha256": assessment_pin.context_sha256,
        "source_ytm_percent": ytm_percent,
        "source_tenor_days": TENOR_DAYS,
        "day_count": "ACT/365",
        "tenor_years": tenor_years,
        "conversion": "ln(1 + y * (91/365)) / (91/365)",
        "derived_continuous_rate": continuous_rate,
        "max_age_calendar_days": MAX_AGE_CALENDAR_DAYS,
        "rate_artifact_sha256": artifact_sha256,
    }
    return {
        "rate": (artifact, artifact_sha256),
        "metadata": metadata,
        "decision_eligibility_asserted": False,
    }

"""Canonical, source-neutral Silver normalizers for native Black-76 inputs.

These normalizers validate provider payload semantics only. They do not select
providers, certify source authority, construct publication artifacts, or grant
research/decision eligibility.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.data_platform.reference_data_silver import NormalizedReferenceRecord

VERSION = "native-surface-reference-normalizers@1"
IST = ZoneInfo("Asia/Kolkata")
CALENDAR_DATASET = "expiry_calendar"
RATE_DATASET = "risk_free_rate"
FORWARD_DATASET = "forward_observation"
RATE_CONVENTION = "annual_continuously_compounded"


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _strict_document(raw: object) -> dict[str, Any]:
    if type(raw) is not bytes or not 0 < len(raw) <= 1_048_576:
        raise ValueError("SOURCE_PAYLOAD_BOUND")

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("SOURCE_JSON_DUPLICATE_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("SOURCE_JSON_NONFINITE_NUMBER")

    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("SOURCE_JSON_INVALID") from exc
    if not isinstance(value, dict):
        raise ValueError("SOURCE_JSON_OBJECT_REQUIRED")
    return value


def _clock(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("SOURCE_AWARE_CLOCK_REQUIRED")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("SOURCE_AWARE_CLOCK_REQUIRED") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("SOURCE_AWARE_CLOCK_REQUIRED")
    return parsed.astimezone(UTC)


def _identifier(value: object, code: str) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value.encode()) <= 128
        or value.strip() != value
        or any(ord(character) < 32 for character in value)
    ):
        raise ValueError(code)
    return value


def _number(value: object, *, positive: bool, code: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(code)
    result = float(value)
    if not math.isfinite(result) or (result <= 0 if positive else abs(result) > 1):
        raise ValueError(code)
    return result


def _source_record(
    row: dict[str, Any],
    *,
    record_key: str,
    effective_from: datetime | None,
    normalized: dict[str, Any] | None,
    reason: str | None,
) -> NormalizedReferenceRecord:
    if normalized is None:
        return NormalizedReferenceRecord(
            source_record_id=row["source_record_id"],
            record_key=record_key,
            normalized_payload=None,
            status="QUARANTINED",
            reason_code=reason or "SOURCE_RECORD_INVALID",
        )
    return NormalizedReferenceRecord(
        source_record_id=row["source_record_id"],
        record_key=record_key,
        normalized_payload=_canonical(normalized),
        effective_from=effective_from,
    )


def _metadata_clock(row: dict[str, Any], payload_clock: datetime, field: str) -> None:
    source_clock = row.get("source_available_at")
    if not isinstance(source_clock, datetime) or source_clock.tzinfo is None:
        raise ValueError("SOURCE_AVAILABILITY_CLOCK_MISSING")
    if source_clock.astimezone(UTC) != payload_clock:
        raise ValueError(field)


class ExpiryCalendarNormalizer:
    """Normalize one complete, timestamped expiry-calendar snapshot per record."""

    normalizer_id = "native_expiry_calendar"
    version = "native-expiry-calendar@1"

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        if dataset != CALENDAR_DATASET:
            raise ValueError("EXPIRY_CALENDAR_DATASET_MISMATCH")
        _identifier(subject, "EXPIRY_CALENDAR_SUBJECT_INVALID")
        output = []
        for row in records:
            key = f"calendar:{subject}"
            try:
                doc = _strict_document(row["payload"])
                if set(doc) != {"source", "available_at", "closes"}:
                    raise ValueError("CALENDAR_FIELDS_MISMATCH")
                source = _identifier(doc["source"], "CALENDAR_SOURCE_INVALID")
                available = _clock(doc["available_at"])
                _metadata_clock(row, available, "CALENDAR_SOURCE_CLOCK_MISMATCH")
                received = row["received_at"]
                if not isinstance(received, datetime) or available > received.astimezone(UTC):
                    raise ValueError("CALENDAR_NOT_AVAILABLE_AT_RECEIPT")
                closes = doc["closes"]
                if not isinstance(closes, list) or not 1 <= len(closes) <= 512:
                    raise ValueError("CALENDAR_CLOSES_BOUND")
                parsed = [_clock(value) for value in closes]
                local_dates = [value.astimezone(IST).date() for value in parsed]
                if (
                    len(set(parsed)) != len(parsed)
                    or len(set(local_dates)) != len(local_dates)
                    or parsed != sorted(parsed)
                ):
                    raise ValueError("CALENDAR_CLOSES_NOT_UNIQUE_ORDERED")
                normalized = {
                    "source": source,
                    "available_at": available.isoformat(),
                    "closes": [value.isoformat() for value in parsed],
                }
                output.append(
                    _source_record(
                        row,
                        record_key=key,
                        effective_from=available,
                        normalized=normalized,
                        reason=None,
                    )
                )
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                reason = str(exc) if str(exc).isupper() else "CALENDAR_SOURCE_INVALID"
                output.append(
                    _source_record(row, record_key=key, effective_from=None, normalized=None, reason=reason)
                )
        return tuple(output)


class RiskFreeRateNormalizer:
    """Normalize one expiry-specific continuously compounded annual rate."""

    normalizer_id = "native_risk_free_rate"
    version = "native-risk-free-rate@1"

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        if dataset != RATE_DATASET:
            raise ValueError("RISK_FREE_RATE_DATASET_MISMATCH")
        _identifier(subject, "RISK_FREE_RATE_SUBJECT_INVALID")
        output = []
        for row in records:
            key = f"rate:{subject}:{row['source_record_id']}"
            try:
                doc = _strict_document(row["payload"])
                if set(doc) != {"expiry_close", "annual_rate", "convention", "source", "available_at"}:
                    raise ValueError("RATE_FIELDS_MISMATCH")
                expiry = _clock(doc["expiry_close"])
                rate = _number(doc["annual_rate"], positive=False, code="RISK_FREE_RATE_OUT_OF_RANGE")
                if doc["convention"] != RATE_CONVENTION:
                    raise ValueError("RISK_FREE_RATE_CONVENTION_UNSUPPORTED")
                source = _identifier(doc["source"], "RISK_FREE_RATE_SOURCE_INVALID")
                available = _clock(doc["available_at"])
                _metadata_clock(row, available, "RISK_FREE_RATE_SOURCE_CLOCK_MISMATCH")
                received = row["received_at"]
                if not isinstance(received, datetime) or available > received.astimezone(UTC):
                    raise ValueError("RISK_FREE_RATE_NOT_AVAILABLE_AT_RECEIPT")
                normalized = {
                    "expiry_close": expiry.isoformat(),
                    "annual_rate": rate,
                    "convention": RATE_CONVENTION,
                    "source": source,
                    "available_at": available.isoformat(),
                    "subject": subject,
                }
                output.append(
                    _source_record(
                        row,
                        record_key=f"rate:{subject}:{expiry.isoformat()}",
                        effective_from=available,
                        normalized=normalized,
                        reason=None,
                    )
                )
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                reason = str(exc) if str(exc).isupper() else "RISK_FREE_RATE_SOURCE_INVALID"
                output.append(_source_record(row, record_key=key, effective_from=None, normalized=None, reason=reason))
        return tuple(output)


class MatchedForwardNormalizer:
    """Normalize an independently observed forward; never infer spot or parity."""

    normalizer_id = "native_matched_forward"
    version = "native-matched-forward@1"

    def normalize(
        self, *, dataset: str, subject: str, records: tuple[dict[str, Any], ...]
    ) -> tuple[NormalizedReferenceRecord, ...]:
        if dataset != FORWARD_DATASET:
            raise ValueError("FORWARD_DATASET_MISMATCH")
        _identifier(subject, "FORWARD_SUBJECT_INVALID")
        output = []
        for row in records:
            key = f"forward:{subject}:{row['source_record_id']}"
            try:
                doc = _strict_document(row["payload"])
                if set(doc) != {
                    "expiry_close", "underlying", "forward", "source", "source_time", "received_at"
                }:
                    raise ValueError("FORWARD_FIELDS_MISMATCH")
                expiry = _clock(doc["expiry_close"])
                underlying = _identifier(doc["underlying"], "FORWARD_UNDERLYING_INVALID")
                if underlying != subject:
                    raise ValueError("FORWARD_UNDERLYING_SUBJECT_MISMATCH")
                forward = _number(doc["forward"], positive=True, code="FORWARD_VALUE_INVALID")
                source = _identifier(doc["source"], "FORWARD_SOURCE_INVALID")
                source_time = _clock(doc["source_time"])
                _metadata_clock(row, source_time, "FORWARD_SOURCE_CLOCK_MISMATCH")
                received = row["received_at"]
                payload_received = _clock(doc["received_at"])
                if (
                    not isinstance(received, datetime)
                    or payload_received != received.astimezone(UTC)
                    or source_time > payload_received
                ):
                    raise ValueError("FORWARD_RECEIPT_CLOCK_MISMATCH")
                normalized = {
                    "expiry_close": expiry.isoformat(),
                    "kind": "matched_forward_observation",
                    "evidence": {
                        "underlying": underlying,
                        "forward": forward,
                        "source": source,
                        "source_time": source_time.isoformat(),
                        "received_at": payload_received.isoformat(),
                    },
                }
                output.append(
                    _source_record(
                        row,
                        record_key=f"forward:{subject}:{expiry.isoformat()}",
                        effective_from=source_time,
                        normalized=normalized,
                        reason=None,
                    )
                )
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                reason = str(exc) if str(exc).isupper() else "FORWARD_SOURCE_INVALID"
                output.append(_source_record(row, record_key=key, effective_from=None, normalized=None, reason=reason))
        return tuple(output)

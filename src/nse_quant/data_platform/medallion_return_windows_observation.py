"""Two independently bracketed, byte-exact observations of native return-window Gold.

The recording is a frozen evidence component for the next refusal-evidence
contract. It is not a publication, availability, authenticity, or decision permit.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.medallion_return_windows_gold import (
    read_return_windows_gold,
)

VERSION = "medallion-return-windows-observation@1"
MAX_RECORDING_BYTES = 72 * 1024 * 1024
_OBSERVATION_FIELDS = {
    "build_id",
    "version",
    "symbol",
    "instrument_token",
    "policy",
    "as_of",
    "evaluated_at",
    "knowledge_cutoff",
    "source_manifest_sha256",
    "source_row_count",
    "source_pins",
    "payload",
    "payload_sha256",
    "job_id",
    "published_at",
    "decision_eligibility_asserted",
}


class ReturnWindowsObservationRejected(ValueError):
    """Native Gold observation or its frozen recording is invalid."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _instant(value: object) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ReturnWindowsObservationRejected("OBSERVATION_AWARE_CLOCK_REQUIRED")
    return value.astimezone(UTC).isoformat()


def _observation_bytes(value: object, *, build_id: str) -> bytes:
    if type(value) is not dict or set(value) != _OBSERVATION_FIELDS:
        raise ReturnWindowsObservationRejected("OBSERVATION_COMPLETE_READER_RESULT_REQUIRED")
    if (
        value["build_id"] != build_id
        or not _pin(value["build_id"])
        or not isinstance(value["version"], str)
        or not isinstance(value["symbol"], str)
        or not value["symbol"]
        or type(value["instrument_token"]) is not int
        or value["instrument_token"] <= 0
        or type(value["policy"]) is not dict
        or type(value["source_pins"]) is not list
        or len(value["source_pins"]) != value["source_row_count"]
        or any(type(pin_row) is not list or len(pin_row) != 12 for pin_row in value["source_pins"])
        or _sha(_canonical(value["source_pins"])) != value["source_manifest_sha256"]
        or type(value["payload"]) is not dict
        or not _pin(value["source_manifest_sha256"])
        or not _pin(value["payload_sha256"])
        or not isinstance(value["job_id"], str)
        or not value["job_id"]
        or type(value["source_row_count"]) is not int
        or value["source_row_count"] <= 0
        or value["decision_eligibility_asserted"] is not False
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_COMPLETE_READER_RESULT_INVALID")
    payload = value["payload"]
    if (
        payload.get("version") != value["version"]
        or payload.get("source_manifest_sha256") != value["source_manifest_sha256"]
        or payload.get("decision_eligibility_asserted") is not False
        or payload.get("publication_asserted") is not False
        or _sha(_canonical(payload)) != value["payload_sha256"]
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_PAYLOAD_CONTRACT_INVALID")
    normalized = {
        "build_id": value["build_id"],
        "version": value["version"],
        "symbol": value["symbol"],
        "instrument_token": value["instrument_token"],
        "policy": value["policy"],
        "as_of": _instant(value["as_of"]),
        "evaluated_at": _instant(value["evaluated_at"]),
        "knowledge_cutoff": _instant(value["knowledge_cutoff"]),
        "source_manifest_sha256": value["source_manifest_sha256"],
        "source_row_count": value["source_row_count"],
        "source_pins": value["source_pins"],
        "payload": payload,
        "payload_sha256": value["payload_sha256"],
        "job_id": value["job_id"],
        "published_at": _instant(value["published_at"]),
        "decision_eligibility_asserted": False,
    }
    raw = _canonical(normalized)
    if len(raw) > MAX_RECORDING_BYTES:
        raise ReturnWindowsObservationRejected("OBSERVATION_BYTE_BOUND")
    return raw


def _bracket(started: datetime, completed: datetime) -> dict[str, str]:
    start, end = _instant(started), _instant(completed)
    if datetime.fromisoformat(end) < datetime.fromisoformat(start):
        raise ReturnWindowsObservationRejected("OBSERVATION_READ_BRACKET_INVALID")
    return {"started_at": start, "completed_at": end}


def observe_return_windows_gold(
    conn: Any,
    *,
    build_id: str,
    actor_id: str,
    code_revision: str,
) -> bytes:
    """Read the same immutable build twice, each inside its own clock bracket."""
    if not _pin(build_id):
        raise ReturnWindowsObservationRejected("OBSERVATION_BUILD_ID_REQUIRED")
    if (
        type(actor_id) is not str
        or not 1 <= len(actor_id.encode()) <= 128
        or actor_id != actor_id.strip()
        or any(ord(char) < 32 for char in actor_id)
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_ACTOR_REQUIRED")
    if type(code_revision) is not str or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None:
        raise ReturnWindowsObservationRejected("OBSERVATION_CODE_REVISION_REQUIRED")

    first_started = datetime.now(UTC)
    first_value = read_return_windows_gold(conn, build_id=build_id)
    first_completed = datetime.now(UTC)
    first_bytes = _observation_bytes(first_value, build_id=build_id)

    second_started = datetime.now(UTC)
    second_value = read_return_windows_gold(conn, build_id=build_id)
    second_completed = datetime.now(UTC)
    second_bytes = _observation_bytes(second_value, build_id=build_id)

    if first_bytes != second_bytes:
        raise ReturnWindowsObservationRejected("OBSERVATION_FULL_READ_DRIFT")
    first_bracket = _bracket(first_started, first_completed)
    second_bracket = _bracket(second_started, second_completed)
    if datetime.fromisoformat(second_bracket["started_at"]) < datetime.fromisoformat(
        first_bracket["completed_at"]
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_READS_NOT_INDEPENDENTLY_BRACKETED")

    observed_sha = _sha(first_bytes)
    recorded_at = datetime.now(UTC).isoformat()
    body = {
        "version": VERSION,
        "build_id": build_id,
        "actor_id": actor_id,
        "code_revision": code_revision,
        "recorded_at": recorded_at,
        "first_read": {
            **first_bracket,
            "observation_sha256": observed_sha,
        },
        "second_read": {
            **second_bracket,
            "observation_sha256": observed_sha,
        },
        "observation_bytes_hex": first_bytes.hex(),
        "observation_sha256": observed_sha,
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
        "source_authenticity_asserted": False,
        "availability_verified": False,
        "economic_validity_verified": False,
        "authoritative_market_coverage_verified": False,
    }
    recording_id = _sha(_canonical(body))
    raw = _canonical({**body, "recording_id": recording_id})
    if len(raw) > MAX_RECORDING_BYTES:
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_BYTE_BOUND")
    return raw


def replay_return_windows_gold_observation(
    raw: bytes, *, expected_recording_id: str
) -> dict[str, object]:
    """Validate the exact frozen observation and all read/recording metadata."""
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_RECORDING_BYTES:
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_BYTE_BOUND")
    if not _pin(expected_recording_id):
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_PIN_MISMATCH")
    try:
        doc = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_MALFORMED") from None
    expected_fields = {
        "version", "build_id", "actor_id", "code_revision", "recorded_at",
        "first_read", "second_read", "observation_bytes_hex", "observation_sha256",
        "publication_asserted", "decision_eligibility_asserted",
        "source_authenticity_asserted", "availability_verified",
        "economic_validity_verified", "authoritative_market_coverage_verified",
        "recording_id",
    }
    if (
        type(doc) is not dict
        or set(doc) != expected_fields
        or doc["version"] != VERSION
        or _canonical(doc) != raw
        or doc["recording_id"] != expected_recording_id
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_SCHEMA_OR_PIN_MISMATCH")
    body = {key: value for key, value in doc.items() if key != "recording_id"}
    if _sha(_canonical(body)) != doc["recording_id"]:
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_ID_MISMATCH")
    if (
        not _pin(doc["build_id"])
        or type(doc["actor_id"]) is not str
        or not doc["actor_id"].strip()
        or type(doc["code_revision"]) is not str
        or re.fullmatch(r"[a-f0-9]{40}", doc["code_revision"]) is None
        or any(
            doc[key] is not False
            for key in (
                "publication_asserted",
                "decision_eligibility_asserted",
                "source_authenticity_asserted",
                "availability_verified",
                "economic_validity_verified",
                "authoritative_market_coverage_verified",
            )
        )
        or not _pin(doc["observation_sha256"])
        or type(doc["observation_bytes_hex"]) is not str
        or len(doc["observation_bytes_hex"]) > MAX_RECORDING_BYTES * 2
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_METADATA_INVALID")
    try:
        recorded_at = datetime.fromisoformat(doc["recorded_at"])
        _instant(recorded_at)
        first, second = doc["first_read"], doc["second_read"]
        if (
            type(first) is not dict
            or set(first) != {"started_at", "completed_at", "observation_sha256"}
            or type(second) is not dict
            or set(second) != {"started_at", "completed_at", "observation_sha256"}
        ):
            raise ValueError
        first_bracket = _bracket(
            datetime.fromisoformat(first["started_at"]),
            datetime.fromisoformat(first["completed_at"]),
        )
        second_bracket = _bracket(
            datetime.fromisoformat(second["started_at"]),
            datetime.fromisoformat(second["completed_at"]),
        )
        second_completed = datetime.fromisoformat(second_bracket["completed_at"])
        if (
            datetime.fromisoformat(second_bracket["started_at"])
            < datetime.fromisoformat(first_bracket["completed_at"])
            or recorded_at < second_completed
        ):
            raise ValueError
        observation = bytes.fromhex(doc["observation_bytes_hex"])
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ReturnWindowsObservationRejected("OBSERVATION_READ_BRACKET_INVALID") from None
    if (
        _sha(observation) != doc["observation_sha256"]
        or first["observation_sha256"] != doc["observation_sha256"]
        or second["observation_sha256"] != doc["observation_sha256"]
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_FULL_READ_MISMATCH")
    try:
        observation_doc = json.loads(observation)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        raise ReturnWindowsObservationRejected("OBSERVATION_COMPLETE_BYTES_INVALID") from None
    if (
        type(observation_doc) is not dict
        or set(observation_doc) != _OBSERVATION_FIELDS
        or observation_doc["build_id"] != doc["build_id"]
        or observation_doc["version"] != "medallion-return-windows-gold@1"
        or not isinstance(observation_doc["symbol"], str)
        or not observation_doc["symbol"]
        or type(observation_doc["instrument_token"]) is not int
        or observation_doc["instrument_token"] <= 0
        or type(observation_doc["policy"]) is not dict
        or type(observation_doc["source_pins"]) is not list
        or len(observation_doc["source_pins"]) != observation_doc["source_row_count"]
        or any(
            type(pin_row) is not list or len(pin_row) != 12
            for pin_row in observation_doc["source_pins"]
        )
        or _sha(_canonical(observation_doc["source_pins"]))
        != observation_doc["source_manifest_sha256"]
        or type(observation_doc["payload"]) is not dict
        or not _pin(observation_doc["source_manifest_sha256"])
        or not _pin(observation_doc["payload_sha256"])
        or _sha(_canonical(observation_doc["payload"])) != observation_doc["payload_sha256"]
        or type(observation_doc["source_row_count"]) is not int
        or observation_doc["source_row_count"] <= 0
        or not isinstance(observation_doc["job_id"], str)
        or not observation_doc["job_id"]
        or observation_doc["decision_eligibility_asserted"] is not False
        or observation_doc["payload"].get("version") != observation_doc["version"]
        or observation_doc["payload"].get("source_manifest_sha256")
        != observation_doc["source_manifest_sha256"]
        or observation_doc["payload"].get("publication_asserted") is not False
        or observation_doc["payload"].get("decision_eligibility_asserted") is not False
        or _canonical(observation_doc) != observation
    ):
        raise ReturnWindowsObservationRejected("OBSERVATION_COMPLETE_BYTES_INVALID")
    try:
        for key in ("as_of", "evaluated_at", "knowledge_cutoff", "published_at"):
            _instant(datetime.fromisoformat(observation_doc[key]))
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ReturnWindowsObservationRejected("OBSERVATION_COMPLETE_BYTES_INVALID") from None
    body = {key: value for key, value in doc.items() if key != "recording_id"}
    if _sha(_canonical(body)) != doc["recording_id"]:
        raise ReturnWindowsObservationRejected("OBSERVATION_RECORDING_ID_MISMATCH")
    return doc

"""Research Gold adapter for the canonical, evidence-pinned Black-76 surface.

This layer intentionally delegates all pricing, IV inversion, forward-delta,
and constant-maturity calculations to analytics.constant_maturity_inputs and
data_platform.surface_evidence_bundle. It does not introduce another kernel.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import surface_evidence_bundle as surface_bundle
from nse_quant.data_platform.native_option_chain_snapshot import canonical as native_canonical

VERSION = "research-gold-black76-surface@1"
MAX_INPUT_BYTES = 64 * 1024 * 1024
MAX_EVIDENCE_BYTES = 8 * 1024 * 1024
IST = ZoneInfo("Asia/Kolkata")
ARTIFACT_KINDS = frozenset({"calendar", "forward", "rate"})
SOURCE_VERSION = "research_option_chain_observations@1"


class ResearchGoldBlack76Rejected(ValueError):
    """Research Gold observations cannot establish a Black-76 surface."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _clock(value: object) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        try:
            result = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ResearchGoldBlack76Rejected("AWARE_SOURCE_CLOCK_REQUIRED") from exc
    else:
        raise ResearchGoldBlack76Rejected("AWARE_SOURCE_CLOCK_REQUIRED")
    if result.tzinfo is None or result.utcoffset() is None:
        raise ResearchGoldBlack76Rejected("AWARE_SOURCE_CLOCK_REQUIRED")
    return result.astimezone(UTC)


def _decode_evidence(
    raw: bytes,
    expected_sha256: str,
    kind: str,
) -> Any:
    if (
        type(raw) is not bytes
        or not 0 < len(raw) <= MAX_EVIDENCE_BYTES
        or not _pin(expected_sha256)
        or _sha(raw) != expected_sha256
    ):
        raise ResearchGoldBlack76Rejected("EVIDENCE_ARTIFACT_PIN_OR_SIZE_INVALID")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ResearchGoldBlack76Rejected("EVIDENCE_ARTIFACT_MALFORMED") from exc
    if (
        not isinstance(document, dict)
        or set(document) != {"kind", "data"}
        or document["kind"] != kind
        or native_canonical(document) != raw
        or (
            (kind in {"calendar", "rate"} and not isinstance(document["data"], dict))
            or (kind == "forward" and not isinstance(document["data"], list))
        )
    ):
        raise ResearchGoldBlack76Rejected("EVIDENCE_ARTIFACT_KIND_OR_CANONICAL_INVALID")
    return document["data"]


def _source_quote(observation: dict[str, Any]) -> dict[str, Any]:
    raw = observation.get("payload_json")
    if not isinstance(raw, str) or not raw:
        raise ResearchGoldBlack76Rejected("ORIGINAL_OPTION_QUOTE_PAYLOAD_REQUIRED")
    try:
        quote = json.loads(raw)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ResearchGoldBlack76Rejected("ORIGINAL_OPTION_QUOTE_PAYLOAD_MALFORMED") from exc
    required = {
        "instrument", "ltp", "bid", "ask", "volume", "oi",
        "exchange_ts", "trade_ts", "received_at",
    }
    instrument_fields = {
        "tradingsymbol", "instrument_token", "underlying", "expiry",
        "strike", "option_type", "lot_size",
    }
    if (
        not isinstance(quote, dict)
        or set(quote) != required
        or not isinstance(quote["instrument"], dict)
        or set(quote["instrument"]) != instrument_fields
    ):
        raise ResearchGoldBlack76Rejected("ORIGINAL_OPTION_QUOTE_SCHEMA_UNSUPPORTED")
    instrument = quote["instrument"]
    expected = {
        "instrument_token": observation["instrument_token"],
        "underlying": observation["underlying"],
        "expiry": observation["expiry"],
        "strike": observation["strike"],
        "option_type": observation["option_type"],
    }
    if any(instrument.get(key) != value for key, value in expected.items()):
        raise ResearchGoldBlack76Rejected("GOLD_OBSERVATION_DIFFERS_FROM_ORIGINAL_QUOTE")
    if quote["bid"] != observation["bid"] or quote["ask"] != observation["ask"]:
        raise ResearchGoldBlack76Rejected("GOLD_PREMIUM_DIFFERS_FROM_ORIGINAL_QUOTE")
    source_time = quote["exchange_ts"] or quote["trade_ts"]
    if source_time is None:
        raise ResearchGoldBlack76Rejected("ORIGINAL_OPTION_SOURCE_CLOCK_MISSING")
    _clock(source_time)
    _clock(quote["received_at"])
    for key in ("bid", "ask"):
        value = quote[key]
        if (
            type(value) not in (int, float)
            or not math.isfinite(value)
            or value <= 0
        ):
            raise ResearchGoldBlack76Rejected("TWO_SIDED_POSITIVE_PREMIUM_REQUIRED")
    if quote["ask"] < quote["bid"]:
        raise ResearchGoldBlack76Rejected("CROSSED_OPTION_MARKET")
    token = instrument["instrument_token"]
    if type(token) is not int or token <= 0:
        raise ResearchGoldBlack76Rejected("POSITIVE_INSTRUMENT_TOKEN_REQUIRED")
    return quote


def build_research_gold_black76_bundle(
    artifact: dict[str, Any],
    *,
    expected_source_sha256: str,
    snapshot_ts: datetime,
    calendar_artifact: bytes,
    calendar_sha256: str,
    forward_artifact: bytes,
    forward_sha256: str,
    rate_artifact: bytes,
    rate_sha256: str,
    policy: dict[str, Any],
) -> dict[str, Any]:
    """Build one snapshot's Black-76 surface from a retrieved Research Gold artifact.

    The caller must retrieve the raw artifact through its exact Gold ID/hash and
    an explicit availability clock before calling this pure transformation.
    The original quote payload is rechecked so event and receipt clocks are not
    fabricated from Gold materialization timestamps.
    """
    if (
        not isinstance(artifact, dict)
        or artifact.get("version") != SOURCE_VERSION
        or artifact.get("decision_eligibility_asserted") is not False
        or not _pin(artifact.get("artifact_id"))
        or not _pin(expected_source_sha256)
        or _sha(_canonical(artifact)) != expected_source_sha256
    ):
        raise ResearchGoldBlack76Rejected("EXACT_RESEARCH_GOLD_SOURCE_PIN_REQUIRED")
    if (
        not isinstance(snapshot_ts, datetime)
        or snapshot_ts.tzinfo is None
        or snapshot_ts.utcoffset() is None
    ):
        raise ResearchGoldBlack76Rejected("AWARE_SNAPSHOT_CLOCK_REQUIRED")
    snapshot_ts = snapshot_ts.astimezone(UTC)
    source_available_at = _clock(artifact.get("available_at"))
    if source_available_at > snapshot_ts:
        raise ResearchGoldBlack76Rejected("RESEARCH_GOLD_SOURCE_NOT_AVAILABLE_AT_SNAPSHOT")
    if not isinstance(policy, dict) or set(policy) != {
        "as_of", "max_age_seconds", "max_source_gap_seconds", "kernel", "delta"
    }:
        raise ResearchGoldBlack76Rejected("EXACT_BLACK76_POLICY_REQUIRED")
    if (
        _clock(policy["as_of"]) != snapshot_ts
        or policy["kernel"] != cm.VERSION
        or policy["delta"] != cm.DELTA_CONVENTION
    ):
        raise ResearchGoldBlack76Rejected("UNSUPPORTED_OR_MISALIGNED_BLACK76_POLICY")
    policy = dict(policy)
    policy["as_of"] = snapshot_ts.isoformat()
    calendar = _decode_evidence(calendar_artifact, calendar_sha256, "calendar")
    forward_data = _decode_evidence(forward_artifact, forward_sha256, "forward")
    rate_data = _decode_evidence(rate_artifact, rate_sha256, "rate")
    if (
        set(calendar) != {"source", "available_at", "closes"}
        or not isinstance(calendar["source"], str)
        or not calendar["source"].strip()
        or not isinstance(calendar["closes"], list)
        or not isinstance(forward_data, list)
        or not isinstance(rate_data, dict)
    ):
        raise ResearchGoldBlack76Rejected("CALENDAR_FORWARD_RATE_EVIDENCE_SCHEMA_INVALID")
    _clock(calendar["available_at"])
    calendar_dates: dict[str, str] = {}
    for close in calendar["closes"]:
        instant = _clock(close)
        local_date = instant.astimezone(IST).date().isoformat()
        if local_date in calendar_dates:
            raise ResearchGoldBlack76Rejected("AMBIGUOUS_EXPIRY_CALENDAR_DATE")
        calendar_dates[local_date] = close
    if (
        not forward_data
        or any(
            not isinstance(row, dict)
            or set(row) != {"expiry_close", "kind", "evidence"}
            for row in forward_data
        )
        or set(rate_data) != {row["expiry_close"] for row in forward_data}
    ):
        raise ResearchGoldBlack76Rejected("FORWARD_RATE_COVERAGE_MISMATCH")
    forwards = []
    for row in forward_data:
        close = row["expiry_close"]
        if close not in calendar["closes"]:
            raise ResearchGoldBlack76Rejected("FORWARD_EXPIRY_NOT_IN_PINNED_CALENDAR")
        forwards.append(dict(row, rate=rate_data[close]))

    if (
        not isinstance(artifact.get("observations"), list)
        or not artifact["observations"]
        or not isinstance(artifact.get("underlying"), str)
        or not artifact["underlying"].strip()
    ):
        raise ResearchGoldBlack76Rejected("RESEARCH_GOLD_OBSERVATIONS_REQUIRED")
    observations = []
    for row in artifact["observations"]:
        if not isinstance(row, dict) or row.get("quality_status") != "VALID":
            raise ResearchGoldBlack76Rejected("VALID_RESEARCH_OBSERVATIONS_REQUIRED")
        observation_at = _clock(row["ts"])
        if observation_at > snapshot_ts:
            raise ResearchGoldBlack76Rejected("RESEARCH_GOLD_OBSERVATION_AFTER_AS_OF")
        if (snapshot_ts - observation_at).total_seconds() > float(policy["max_age_seconds"]):
            continue
        if row.get("underlying") != artifact["underlying"]:
            raise ResearchGoldBlack76Rejected("RESEARCH_GOLD_UNDERLYING_MISMATCH")
        quote = _source_quote(row)
        expiry_date = row.get("expiry")
        if not isinstance(expiry_date, str) or expiry_date not in calendar_dates:
            raise ResearchGoldBlack76Rejected("EXPIRY_NOT_LINKED_TO_PINNED_CALENDAR")
        observations.append(
            {
                "token": row["instrument_token"],
                "underlying": row["underlying"],
                "batch_id": f'{artifact["artifact_id"]}:{snapshot_ts.isoformat()}',
                "expiry_close": calendar_dates[expiry_date],
                "strike": row["strike"],
                "option_type": row["option_type"],
                "bid": quote["bid"],
                "ask": quote["ask"],
                "source_time": quote["exchange_ts"] or quote["trade_ts"],
                "received_at": quote["received_at"],
            }
        )
    if not observations:
        raise ResearchGoldBlack76Rejected("NO_OBSERVATIONS_AT_PINNED_SNAPSHOT_TIME")
    evidence = {
        "policy": policy,
        "calendar": calendar,
        "forwards": forwards,
        "premiums": observations,
    }
    try:
        bundle = surface_bundle.build_bundle(evidence)
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        raise ResearchGoldBlack76Rejected("BLACK76_SURFACE_EVIDENCE_REJECTED") from exc
    if len(bundle) > MAX_INPUT_BYTES:
        raise ResearchGoldBlack76Rejected("BLACK76_SURFACE_BUNDLE_SIZE_LIMIT")
    bundle_document = json.loads(bundle)
    result = bundle_document.get("result")
    if not isinstance(result, dict) or result.get("decision_eligibility_asserted") is not False:
        raise ResearchGoldBlack76Rejected("BLACK76_SURFACE_RESULT_NOT_RESEARCH_ONLY")
    evidence_pins = {
        "source_artifact_id": artifact["artifact_id"],
        "source_artifact_sha256": expected_source_sha256,
        "calendar_sha256": calendar_sha256,
        "forward_sha256": forward_sha256,
        "rate_sha256": rate_sha256,
        "snapshot_ts": snapshot_ts.isoformat(),
    }
    identity = _canonical([VERSION, evidence_pins, policy, surface_bundle.sha256(bundle)])
    return {
        "version": VERSION,
        "artifact_id": _sha(identity),
        "evidence_pins": evidence_pins,
        "policy": policy,
        "bundle_sha256": surface_bundle.sha256(bundle),
        "bundle": bundle_document,
        "decision_eligibility_asserted": False,
    }


def replay_research_gold_black76_bundle(
    document: dict[str, Any],
    *,
    expected_sha256: str,
) -> dict[str, Any]:
    """Recompute the retained Black-76 bundle from its exact embedded evidence."""
    if (
        not isinstance(document, dict)
        or set(document) != {
            "version", "artifact_id", "evidence_pins", "policy",
            "bundle_sha256", "bundle", "decision_eligibility_asserted",
        }
        or document["version"] != VERSION
        or document["decision_eligibility_asserted"] is not False
        or not _pin(expected_sha256)
        or _sha(_canonical(document)) != expected_sha256
    ):
        raise ResearchGoldBlack76Rejected("BLACK76_ANALYTICS_ARTIFACT_PIN_INVALID")
    pins = document["evidence_pins"]
    if (
        not isinstance(pins, dict)
        or set(pins) != {
            "source_artifact_id", "source_artifact_sha256", "calendar_sha256",
            "forward_sha256", "rate_sha256", "snapshot_ts",
        }
        or not _pin(pins.get("source_artifact_id"))
        or not all(
            _pin(pins.get(key))
            for key in (
                "source_artifact_sha256", "calendar_sha256",
                "forward_sha256", "rate_sha256",
            )
        )
        or not _pin(document["bundle_sha256"])
        or not isinstance(document["policy"], dict)
        or document["policy"].get("kernel") != cm.VERSION
        or document["policy"].get("delta") != cm.DELTA_CONVENTION
        or _clock(document["policy"].get("as_of")) != _clock(pins["snapshot_ts"])
    ):
        raise ResearchGoldBlack76Rejected("BLACK76_ANALYTICS_EVIDENCE_PINS_INVALID")
    bundle_document = document["bundle"]
    if (
        not isinstance(bundle_document, dict)
        or bundle_document.get("version") != surface_bundle.VERSION
        or not isinstance(bundle_document.get("evidence"), dict)
        or bundle_document["evidence"].get("policy") != document["policy"]
    ):
        raise ResearchGoldBlack76Rejected("BLACK76_BUNDLE_SCHEMA_INVALID")
    evidence = bundle_document["evidence"]
    try:
        calendar_raw = native_canonical({"kind": "calendar", "data": evidence["calendar"]})
        forward_rows = [
            {key: row[key] for key in ("expiry_close", "kind", "evidence")}
            for row in evidence["forwards"]
        ]
        rate_rows = {
            row["expiry_close"]: row["rate"] for row in evidence["forwards"]
        }
        forward_raw = native_canonical({"kind": "forward", "data": forward_rows})
        rate_raw = native_canonical({"kind": "rate", "data": rate_rows})
        if (
            _sha(calendar_raw) != pins["calendar_sha256"]
            or _sha(forward_raw) != pins["forward_sha256"]
            or _sha(rate_raw) != pins["rate_sha256"]
        ):
            raise ResearchGoldBlack76Rejected("BLACK76_SOURCE_EVIDENCE_HASH_MISMATCH")
        raw = surface_bundle._encode(bundle_document)
        result = surface_bundle.replay_bundle(
            raw,
            expected_sha256=document["bundle_sha256"],
        )
    except (ValueError, TypeError, KeyError) as exc:
        if isinstance(exc, ResearchGoldBlack76Rejected):
            raise
        raise ResearchGoldBlack76Rejected("BLACK76_BUNDLE_REPLAY_FAILED") from exc
    identity = _canonical(
        [
            VERSION,
            pins,
            document["policy"],
            document["bundle_sha256"],
        ]
    )
    if _sha(identity) != document["artifact_id"]:
        raise ResearchGoldBlack76Rejected("BLACK76_ANALYTICS_IDENTITY_MISMATCH")
    return result

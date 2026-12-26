"""Research Gold adapter for the canonical, evidence-pinned Black-76 surface.

This layer intentionally delegates all pricing, IV inversion, forward-delta,
and constant-maturity calculations to analytics.constant_maturity_inputs and
data_platform.surface_evidence_bundle. It does not introduce another kernel.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import surface_evidence_bundle as surface_bundle
from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes,
    loads,
    sha256_hex,
)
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
    return canonical_utf8_bytes(value)


def _sha(raw: bytes) -> str:
    return sha256_hex(raw)


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(character in "0123456789abcdef" for character in value)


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
        document = loads(raw)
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
        quote = loads(raw)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ResearchGoldBlack76Rejected("ORIGINAL_OPTION_QUOTE_PAYLOAD_MALFORMED") from exc
    required = {
        "instrument",
        "ltp",
        "bid",
        "ask",
        "volume",
        "oi",
        "exchange_ts",
        "trade_ts",
        "received_at",
    }
    instrument_fields = {
        "tradingsymbol",
        "instrument_token",
        "underlying",
        "expiry",
        "strike",
        "option_type",
        "lot_size",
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
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ResearchGoldBlack76Rejected("TWO_SIDED_POSITIVE_PREMIUM_REQUIRED")
    if quote["ask"] < quote["bid"]:
        raise ResearchGoldBlack76Rejected("CROSSED_OPTION_MARKET")
    token = instrument["instrument_token"]
    if type(token) is not int or token <= 0:
        raise ResearchGoldBlack76Rejected("POSITIVE_INSTRUMENT_TOKEN_REQUIRED")
    return quote


CONTRACT_ANALYTICS_VERSION = "native-black76-contract-analytics@1"


def _build_contract_analytics(
    evidence: dict[str, Any],
    *,
    source_pins: dict[str, Any],
    source_artifact_id: str,
    source_artifact_sha256: str,
) -> dict[str, Any]:
    """Recompute per-contract IV/Greeks from exact native premiums and references."""
    policy = evidence["policy"]
    as_of = _clock(policy["as_of"])
    if (
        not isinstance(source_pins, dict)
        or set(source_pins) != {"version", "underlying", "source_as_of", "snapshots"}
        or source_pins.get("version") != "native-option-chain-snapshot@1"
        or not isinstance(source_pins.get("underlying"), str)
        or not source_pins["underlying"]
        or not _pin(source_artifact_id)
        or not _pin(source_artifact_sha256)
        or _sha(_canonical([SOURCE_VERSION, source_pins])) != source_artifact_id
        or _clock(source_pins["source_as_of"]) > as_of
        or not isinstance(source_pins.get("snapshots"), list)
        or not 1 <= len(source_pins["snapshots"]) <= 16
    ):
        raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_NATIVE_SOURCE_PINS_INVALID")
    token_pins: dict[int, dict[str, Any]] = {}
    seen_snapshot_ids: set[str] = set()
    seen_capture_event_ids: set[str] = set()
    required_snapshot_fields = {
        "source_label",
        "snapshot_id",
        "capture_event_id",
        "envelope_hash",
        "recording_fingerprint",
        "expiry",
        "silver_revision_id",
        "silver_job_id",
        "instrument_tokens",
    }
    for snapshot_pin in source_pins["snapshots"]:
        if (
            not isinstance(snapshot_pin, dict)
            or set(snapshot_pin) != required_snapshot_fields
            or not isinstance(snapshot_pin["source_label"], str)
            or not snapshot_pin["source_label"].startswith("kite_live_option_chain:")
            or not isinstance(snapshot_pin["expiry"], str)
            or not isinstance(snapshot_pin["silver_job_id"], str)
            or not snapshot_pin["silver_job_id"]
            or any(
                not _pin(snapshot_pin[key])
                for key in (
                    "snapshot_id",
                    "capture_event_id",
                    "envelope_hash",
                    "recording_fingerprint",
                    "silver_revision_id",
                )
            )
            or not isinstance(snapshot_pin["instrument_tokens"], list)
            or not snapshot_pin["instrument_tokens"]
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_NATIVE_SNAPSHOT_PIN_INVALID")
        if (
            snapshot_pin["snapshot_id"] in seen_snapshot_ids
            or snapshot_pin["capture_event_id"] in seen_capture_event_ids
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_NATIVE_SNAPSHOT_PIN_DUPLICATE")
        seen_snapshot_ids.add(snapshot_pin["snapshot_id"])
        seen_capture_event_ids.add(snapshot_pin["capture_event_id"])
        for token_value in snapshot_pin["instrument_tokens"]:
            if type(token_value) is not int or token_value <= 0 or token_value in token_pins:
                raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_NATIVE_TOKEN_PIN_INVALID")
            token_pins[token_value] = snapshot_pin
    calendar = evidence["calendar"]
    calendar_closes = {_clock(value).astimezone(IST).date().isoformat(): _clock(value) for value in calendar["closes"]}
    if len(calendar_closes) != len(calendar["closes"]):
        raise ResearchGoldBlack76Rejected("AMBIGUOUS_EXPIRY_CALENDAR_DATE")
    forwards = {row["expiry_close"]: row for row in evidence["forwards"]}
    if len(forwards) != len(evidence["forwards"]):
        raise ResearchGoldBlack76Rejected("DUPLICATE_CONTRACT_FORWARD_REFERENCE")
    records: list[dict[str, Any]] = []
    seen_tokens: set[int] = set()
    for premium in evidence["premiums"]:
        token = premium.get("token")
        if type(token) is not int or token <= 0 or token in seen_tokens:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_TOKEN_INVALID_OR_DUPLICATE")
        seen_tokens.add(token)
        snapshot_pin = token_pins.get(token)
        if snapshot_pin is None:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_SOURCE_TOKEN_PIN_MISSING")
        expiry_close = premium["expiry_close"]
        expiry_date = _clock(expiry_close).astimezone(IST).date().isoformat()
        if snapshot_pin["expiry"] != expiry_date:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_SOURCE_EXPIRY_PIN_MISMATCH")
        if calendar_closes.get(expiry_date) != _clock(expiry_close):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_EXPIRY_NOT_PINNED")
        forward_row = forwards.get(expiry_close)
        if forward_row is None or forward_row.get("kind") != "matched_forward_observation":
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_EXACT_MATCHED_FORWARD_REQUIRED")
        forward_evidence = forward_row.get("evidence")
        rate = forward_row.get("rate")
        if (
            not isinstance(forward_evidence, dict)
            or set(forward_evidence) != {"underlying", "forward", "source", "source_time", "received_at"}
            or not isinstance(rate, dict)
            or set(rate) != {"annual_rate", "convention", "source", "available_at"}
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_REFERENCE_SCHEMA_INVALID")
        if (
            forward_evidence["underlying"] != premium["underlying"]
            or premium["underlying"] != source_pins["underlying"]
            or not isinstance(forward_evidence["source"], str)
            or not forward_evidence["source"]
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_FORWARD_IDENTITY_MISMATCH")
        forward = forward_evidence["forward"]
        annual_rate = rate["annual_rate"]
        if (
            rate["convention"] != "annual_continuously_compounded"
            or not isinstance(rate["source"], str)
            or not rate["source"]
            or _clock(rate["available_at"]) > as_of
            or isinstance(annual_rate, bool)
            or not isinstance(annual_rate, (int, float))
            or not math.isfinite(float(annual_rate))
            or abs(float(annual_rate)) > 1
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_RATE_EVIDENCE_INVALID")
        source_time = _clock(premium["source_time"])
        received_at = _clock(premium["received_at"])
        forward_source_time = _clock(forward_evidence["source_time"])
        forward_received_at = _clock(forward_evidence["received_at"])
        try:
            cm._fresh(source_time, received_at, as_of, float(policy["max_age_seconds"]))
            cm._fresh(forward_source_time, forward_received_at, as_of, float(policy["max_age_seconds"]))
        except (ValueError, TypeError) as exc:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_STALE_OR_UNORDERED_SOURCE") from exc
        if abs((source_time - forward_source_time).total_seconds()) > float(policy["max_source_gap_seconds"]):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_QUOTE_FORWARD_SOURCE_GAP")
        if (
            isinstance(forward, bool)
            or not isinstance(forward, (int, float))
            or not math.isfinite(float(forward))
            or float(forward) <= 0
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_FORWARD_INVALID")
        years = (_clock(expiry_close) - as_of).total_seconds() / cm.YEAR_SECONDS
        if years <= 0:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_EXPIRY_NOT_AFTER_AS_OF")
        bid, ask = premium["bid"], premium["ask"]
        if (
            isinstance(bid, bool)
            or not isinstance(bid, (int, float))
            or isinstance(ask, bool)
            or not isinstance(ask, (int, float))
            or not math.isfinite(float(bid))
            or not math.isfinite(float(ask))
            or bid <= 0
            or ask <= 0
            or ask < bid
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_TWO_SIDED_NON_CROSSED_MARK_REQUIRED")
        strike = premium["strike"]
        if (
            isinstance(strike, bool)
            or not isinstance(strike, (int, float))
            or not math.isfinite(float(strike))
            or strike <= 0
            or premium["option_type"] not in {"CE", "PE"}
        ):
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_CONTRACT_IDENTITY_INVALID")
        mid = (float(bid) + float(ask)) / 2.0
        try:
            iv = cm.black76_iv(mid, float(forward), float(strike), years, float(annual_rate), premium["option_type"])
            greeks = cm.black76_greeks(
                float(forward), float(strike), years, float(annual_rate), iv, premium["option_type"]
            )
        except (ValueError, TypeError, OverflowError) as exc:
            raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_BLACK76_INVERSION_FAILED") from exc
        records.append(
            {
                "instrument_token": token,
                "underlying": premium["underlying"],
                "expiry": expiry_date,
                "expiry_close": _clock(expiry_close).isoformat(),
                "strike": float(strike),
                "option_type": premium["option_type"],
                "bid": float(bid),
                "ask": float(ask),
                "mid": mid,
                "source_time": source_time.isoformat(),
                "received_at": received_at.isoformat(),
                "forward": float(forward),
                "annual_rate": float(annual_rate),
                "time_to_expiry_years_act_365": years,
                "iv": iv,
                **greeks,
                "forward_reference_sha256": _sha(_canonical(forward_row)),
                "rate_reference_sha256": _sha(_canonical(rate)),
                "source_snapshot_pins": snapshot_pin,
                "quality_status": "VALID",
            }
        )
    source_quote_count = len(token_pins)
    excluded_quote_count = source_quote_count - len(records)
    if not records or excluded_quote_count < 0:
        raise ResearchGoldBlack76Rejected("CONTRACT_ANALYTICS_EMPTY_OR_SOURCE_COUNT_INVALID")
    return {
        "version": CONTRACT_ANALYTICS_VERSION,
        "kernel": cm.VERSION,
        "delta_convention": cm.DELTA_CONVENTION,
        "time_basis": "ACT/365_FIXED",
        "premium_selection": "TWO_SIDED_BID_ASK_MID",
        "gamma_units": "discounted_d2_price_d_forward2",
        "vega_units": "currency_per_1_volatility_percentage_point",
        "theta_units": "currency_per_calendar_day",
        "calendar_reference_sha256": _sha(_canonical(calendar)),
        "source_artifact_id": source_artifact_id,
        "source_artifact_sha256": source_artifact_sha256,
        "source_pins": source_pins,
        "as_of": as_of.isoformat(),
        "source_quote_count": source_quote_count,
        "included_quote_count": len(records),
        "excluded_quote_count": excluded_quote_count,
        "quality_status": "VALID" if excluded_quote_count == 0 else "PARTIAL",
        "record_count": len(records),
        "records": records,
        "decision_eligibility_asserted": False,
    }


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
    if not isinstance(snapshot_ts, datetime) or snapshot_ts.tzinfo is None or snapshot_ts.utcoffset() is None:
        raise ResearchGoldBlack76Rejected("AWARE_SNAPSHOT_CLOCK_REQUIRED")
    snapshot_ts = snapshot_ts.astimezone(UTC)
    source_available_at = _clock(artifact.get("available_at"))
    if source_available_at > snapshot_ts:
        raise ResearchGoldBlack76Rejected("RESEARCH_GOLD_SOURCE_NOT_AVAILABLE_AT_SNAPSHOT")
    if not isinstance(policy, dict) or set(policy) != {
        "as_of",
        "max_age_seconds",
        "max_source_gap_seconds",
        "kernel",
        "delta",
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
        or any(not isinstance(row, dict) or set(row) != {"expiry_close", "kind", "evidence"} for row in forward_data)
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
                "batch_id": f"{artifact['artifact_id']}:{snapshot_ts.isoformat()}",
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
    bundle_document = loads(bundle)
    result = bundle_document.get("result")
    if not isinstance(result, dict) or result.get("decision_eligibility_asserted") is not False:
        raise ResearchGoldBlack76Rejected("BLACK76_SURFACE_RESULT_NOT_RESEARCH_ONLY")
    source_pins = artifact.get("source_pins")
    if (
        not isinstance(source_pins, dict)
        or _clock(source_pins.get("source_as_of")) != source_available_at
        or source_pins.get("underlying") != artifact.get("underlying")
        or not isinstance(source_pins.get("snapshots"), list)
    ):
        raise ResearchGoldBlack76Rejected("NATIVE_RESEARCH_SOURCE_PIN_CLOCK_OR_UNDERLYING_MISMATCH")
    source_quote_count = sum(
        len(item.get("instrument_tokens", []))
        for item in source_pins["snapshots"]
        if isinstance(item, dict) and isinstance(item.get("instrument_tokens"), list)
    )
    if (
        type(artifact.get("source_quote_count")) is not int
        or artifact["source_quote_count"] != source_quote_count
        or type(artifact.get("included_quote_count")) is not int
        or artifact["included_quote_count"] != len(artifact["observations"])
        or type(artifact.get("excluded_quote_count")) is not int
        or artifact["excluded_quote_count"] != source_quote_count - len(artifact["observations"])
        or artifact["excluded_quote_count"] < 0
    ):
        raise ResearchGoldBlack76Rejected("NATIVE_RESEARCH_SOURCE_QUOTE_COUNTS_INVALID")
    contract_analytics = _build_contract_analytics(
        bundle_document["evidence"],
        source_pins=source_pins,
        source_artifact_id=artifact["artifact_id"],
        source_artifact_sha256=expected_source_sha256,
    )
    evidence_pins = {
        "source_artifact_id": artifact["artifact_id"],
        "source_artifact_sha256": expected_source_sha256,
        "calendar_sha256": calendar_sha256,
        "forward_sha256": forward_sha256,
        "rate_sha256": rate_sha256,
        "snapshot_ts": snapshot_ts.isoformat(),
    }
    identity = _canonical(
        [
            VERSION,
            evidence_pins,
            policy,
            surface_bundle.sha256(bundle),
            _sha(_canonical(contract_analytics)),
        ]
    )
    return {
        "version": VERSION,
        "artifact_id": _sha(identity),
        "evidence_pins": evidence_pins,
        "policy": policy,
        "bundle_sha256": surface_bundle.sha256(bundle),
        "bundle": bundle_document,
        "contract_analytics": contract_analytics,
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
        or set(document)
        not in (
            {
                "version",
                "artifact_id",
                "evidence_pins",
                "policy",
                "bundle_sha256",
                "bundle",
                "decision_eligibility_asserted",
            },
            {
                "version",
                "artifact_id",
                "evidence_pins",
                "policy",
                "bundle_sha256",
                "bundle",
                "contract_analytics",
                "decision_eligibility_asserted",
            },
        )
        or document["version"] != VERSION
        or document["decision_eligibility_asserted"] is not False
        or not _pin(expected_sha256)
        or _sha(_canonical(document)) != expected_sha256
    ):
        raise ResearchGoldBlack76Rejected("BLACK76_ANALYTICS_ARTIFACT_PIN_INVALID")
    pins = document["evidence_pins"]
    if (
        not isinstance(pins, dict)
        or set(pins)
        != {
            "source_artifact_id",
            "source_artifact_sha256",
            "calendar_sha256",
            "forward_sha256",
            "rate_sha256",
            "snapshot_ts",
        }
        or not _pin(pins.get("source_artifact_id"))
        or not all(
            _pin(pins.get(key))
            for key in (
                "source_artifact_sha256",
                "calendar_sha256",
                "forward_sha256",
                "rate_sha256",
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
        forward_rows = [{key: row[key] for key in ("expiry_close", "kind", "evidence")} for row in evidence["forwards"]]
        rate_rows = {row["expiry_close"]: row["rate"] for row in evidence["forwards"]}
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
    contract_analytics = document.get("contract_analytics")
    if contract_analytics is not None:
        if (
            not isinstance(contract_analytics, dict)
            or contract_analytics.get("source_artifact_id") != pins["source_artifact_id"]
            or contract_analytics.get("source_artifact_sha256") != pins["source_artifact_sha256"]
        ):
            raise ResearchGoldBlack76Rejected("BLACK76_CONTRACT_ANALYTICS_SOURCE_PIN_MISMATCH")
        try:
            expected_contract_analytics = _build_contract_analytics(
                evidence,
                source_pins=contract_analytics["source_pins"],
                source_artifact_id=contract_analytics["source_artifact_id"],
                source_artifact_sha256=pins["source_artifact_sha256"],
            )
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            if isinstance(exc, ResearchGoldBlack76Rejected):
                raise
            raise ResearchGoldBlack76Rejected("BLACK76_CONTRACT_ANALYTICS_REPLAY_FAILED") from exc
        if _canonical(contract_analytics) != _canonical(expected_contract_analytics):
            raise ResearchGoldBlack76Rejected("BLACK76_CONTRACT_ANALYTICS_REPLAY_MISMATCH")
    identity_parts = [
        VERSION,
        pins,
        document["policy"],
        document["bundle_sha256"],
    ]
    if contract_analytics is not None:
        identity_parts.append(_sha(_canonical(contract_analytics)))
    identity = _canonical(identity_parts)
    if _sha(identity) != document["artifact_id"]:
        raise ResearchGoldBlack76Rejected("BLACK76_ANALYTICS_IDENTITY_MISMATCH")
    return result

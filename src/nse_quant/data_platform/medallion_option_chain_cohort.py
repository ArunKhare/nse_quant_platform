"""Immutable multi-expiry option-chain cohort assembly.

A cohort is a deterministic serving envelope over already-published option-chain
Gold v2 revisions. It does not rewrite source revisions or confer decision
eligibility. Every expiry retains its exact Gold/Silver/Bronze lineage pins.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

COHORT_VERSION = "option_chain_cohort@1"


class OptionChainCohortRejected(ValueError):
    """Source revisions cannot form a point-in-time option-chain cohort."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
        default=lambda item: item.isoformat() if isinstance(item, (date, datetime)) else item,
    ).encode("utf-8")


def _sha(value: object) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _aware(value: object, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise OptionChainCohortRejected(f"OPTION_CHAIN_COHORT_{field}_INVALID") from exc
    else:
        raise OptionChainCohortRejected(f"OPTION_CHAIN_COHORT_{field}_INVALID")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise OptionChainCohortRejected(f"OPTION_CHAIN_COHORT_{field}_MUST_BE_AWARE")
    return parsed.astimezone(UTC)


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def assemble_option_chain_cohort(
    revisions: Sequence[Mapping[str, Any]],
    *,
    underlying: str,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Build a deterministic, source-pinned cohort from exact Gold v2 revisions.

    Each input has the shape returned by the decision-context option-chain
    member reader: build_id, version, payload_sha256, source_manifest_sha256,
    job_id, market_as_of, knowledge_cutoff and payload.
    """
    market = _aware(market_as_of, "MARKET_AS_OF")
    knowledge = _aware(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    if market > knowledge:
        raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_CUTOFF_ORDER_INVALID")
    if (
        not isinstance(underlying, str)
        or not underlying
        or underlying != underlying.strip()
        or underlying != underlying.upper()
    ):
        raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_UNDERLYING_INVALID")
    if (
        not isinstance(revisions, Sequence)
        or isinstance(revisions, (str, bytes))
        or not revisions
        or len(revisions) > 32
    ):
        raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_REVISION_COUNT_INVALID")

    expiries: dict[str, dict[str, Any]] = {}
    seen_builds: set[str] = set()
    seen_tokens: set[int] = set()
    cohort_marks: list[dict[str, Any]] = []
    for revision in revisions:
        if not isinstance(revision, Mapping):
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_REVISION_INVALID")
        build_id = revision.get("build_id")
        payload_sha = revision.get("payload_sha256")
        source_sha = revision.get("source_manifest_sha256")
        job_id = revision.get("job_id")
        if (
            not isinstance(build_id, str)
            or not _pin(build_id)
            or not _pin(payload_sha)
            or not _pin(source_sha)
            or not isinstance(job_id, str)
            or not job_id.strip()
            or build_id in seen_builds
            or revision.get("version") != "option_chain_features@2"
            or revision.get("decision_eligibility_asserted") is not False
        ):
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_REVISION_PINS_INVALID")
        seen_builds.add(build_id)
        member_market = _aware(revision.get("market_as_of"), "MEMBER_MARKET_AS_OF")
        member_knowledge = _aware(revision.get("knowledge_cutoff"), "MEMBER_KNOWLEDGE_CUTOFF")
        if member_market > market or member_knowledge > knowledge:
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_MEMBER_OUTSIDE_CUTOFF")
        payload = revision.get("payload")
        if not isinstance(payload, Mapping) or payload.get("version") != "option_chain_features@2":
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_PAYLOAD_INVALID")
        if payload.get("silver_audit_verified") is not True:
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_SILVER_AUDIT_UNVERIFIED")
        bronze = payload.get("bronze_pins")
        feature = payload.get("feature")
        if (
            not isinstance(bronze, Mapping)
            or not isinstance(feature, Mapping)
            or feature.get("underlying") != underlying
            or feature.get("quality_status") != "VALID"
            or feature.get("decision_eligibility_asserted") is not False
            or not _pin(payload.get("silver_context_sha256"))
            or not _pin(bronze.get("recording_fingerprint"))
        ):
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_SOURCE_INVALID")
        try:
            expiry = date.fromisoformat(str(feature["expiry"])).isoformat()
            feature_clock = _aware(feature.get("ts"), "FEATURE_TS")
        except (KeyError, ValueError) as exc:
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_FEATURE_CLOCK_INVALID") from exc
        if feature_clock > market:
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_FEATURE_AFTER_MARKET_CUTOFF")
        marks = feature.get("quote_marks")
        if (
            feature.get("quote_marks_complete") is not True
            or not isinstance(marks, list)
            or not marks
            or len(marks) != feature.get("observation_count")
        ):
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_QUOTE_MARKS_INCOMPLETE")
        if expiry in expiries:
            raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_DUPLICATE_EXPIRY")
        normalized_marks: list[dict[str, Any]] = []
        for mark in marks:
            if not isinstance(mark, Mapping):
                raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_MARK_INVALID")
            try:
                mark_expiry = date.fromisoformat(str(mark["expiry"])).isoformat()
                mark_clock = _aware(mark.get("ts"), "MARK_TS")
                token = mark.get("instrument_token")
                strike = mark.get("strike")
                lot_size = mark.get("lot_size")
                option_type = mark.get("option_type")
                trading_symbol = mark.get("tradingsymbol")
            except (KeyError, ValueError) as exc:
                raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_MARK_INVALID") from exc
            if (
                mark_expiry != expiry
                or mark_clock != feature_clock
                or mark.get("underlying") != underlying
                or mark.get("quality_status") != "VALID"
                or type(token) is not int
                or token <= 0
                or token in seen_tokens
                or type(lot_size) is not int
                or lot_size <= 0
                or isinstance(strike, bool)
                or not isinstance(strike, (int, float))
                or strike <= 0
                or option_type not in {"CE", "PE"}
                or not isinstance(trading_symbol, str)
                or not trading_symbol.strip()
            ):
                raise OptionChainCohortRejected("OPTION_CHAIN_COHORT_MARK_COHERENCE_INVALID")
            seen_tokens.add(token)
            normalized_marks.append(dict(mark))
        source = {
            "build_id": build_id,
            "version": revision["version"],
            "payload_sha256": payload_sha,
            "source_manifest_sha256": source_sha,
            "job_id": job_id,
            "market_as_of": member_market.isoformat(),
            "knowledge_cutoff": member_knowledge.isoformat(),
            "silver_revision_id": payload.get("silver_revision_id"),
            "silver_context_sha256": payload.get("silver_context_sha256"),
            "bronze_pins": dict(bronze),
        }
        expiries[expiry] = {
            "expiry": expiry,
            "feature_ts": feature_clock.isoformat(),
            "source": source,
            "feature": {
                key: feature.get(key)
                for key in (
                    "spot",
                    "atm_strike",
                    "atm_iv",
                    "pcr",
                    "call_oi",
                    "put_oi",
                    "total_volume",
                    "straddle",
                    "expected_move",
                    "observation_count",
                    "quality_status",
                )
            },
            "quote_marks": normalized_marks,
        }
        cohort_marks.extend(normalized_marks)

    ordered = [expiries[key] for key in sorted(expiries)]
    payload = {
        "version": COHORT_VERSION,
        "underlying": underlying,
        "market_as_of": market.isoformat(),
        "knowledge_cutoff": knowledge.isoformat(),
        "expiry_count": len(ordered),
        "quote_mark_count": len(cohort_marks),
        "quote_marks_complete": True,
        "decision_eligibility_asserted": False,
        "expiries": ordered,
    }
    return {
        "cohort_id": _sha(payload),
        "payload_sha256": _sha(payload),
        "payload": payload,
    }

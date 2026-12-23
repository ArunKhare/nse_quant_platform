"""Decision-time contract for replayed native Black-76 constant-maturity IV30.

The provider must return an exact native surface recording after replaying it
against its retained Bronze inputs and audited Silver record. This module
validates the replay envelope and point-in-time/freshness contract; it does not
open stores or confer publication or trading authority.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Any

from nse_quant.analytics.constant_maturity_inputs import VERSION as SURFACE_VERSION
from nse_quant.data_platform.json_codec import is_sha256_hex

MAX_IV30_AGE_SECONDS = 300.0


def _clock(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"iv30_{field}_timestamp_invalid")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"iv30_{field}_timestamp_invalid") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"iv30_{field}_timezone_required")
    return parsed.astimezone(UTC)


def resolve_replayed_internal_iv30(
    envelope: Any,
    *,
    underlying: str,
    decision_as_of: datetime,
    max_age_seconds: float = MAX_IV30_AGE_SECONDS,
) -> tuple[float | None, dict[str, Any]]:
    """Validate an exact, replayed native surface result for a VRP decision.

    Envelope shape:
      result: native_surface_recording.replay result
      observation_id / surface_sha256 / recording_job_id: retained Silver pins
      replayed: literal True, asserted only after native Bronze+Silver replay
    """
    unavailable = {
        "source": "internal_cm",
        "version": SURFACE_VERSION,
        "constant_maturity_days": 30,
        "gate_eligible": False,
        "reason": "native_internal_iv30_unavailable",
    }
    if (
        isinstance(max_age_seconds, bool)
        or not isinstance(max_age_seconds, (int, float))
        or not math.isfinite(float(max_age_seconds))
        or float(max_age_seconds) <= 0
    ):
        return None, {**unavailable, "reason": "native_surface_max_age_invalid"}
    age_limit = float(max_age_seconds)
    if not isinstance(envelope, dict):
        return None, unavailable
    result = envelope.get("result")
    if not isinstance(result, dict):
        return None, {**unavailable, "reason": "native_surface_replay_result_missing"}
    if envelope.get("replayed") is not True:
        return None, {**unavailable, "reason": "native_surface_replay_not_asserted"}
    if not all(is_sha256_hex(envelope.get(field)) for field in ("observation_id", "surface_sha256")):
        return None, {**unavailable, "reason": "native_surface_recording_pins_invalid"}
    job_id = envelope.get("recording_job_id")
    if not isinstance(job_id, str) or not job_id.strip():
        return None, {**unavailable, "reason": "native_surface_audit_job_missing"}
    if (
        result.get("underlying") != underlying
        or result.get("version") != SURFACE_VERSION
        or result.get("iv_source") != "internal_cm"
        or result.get("mode") != "observation"
        or result.get("decision_eligibility_asserted") is not False
    ):
        return None, {**unavailable, "reason": "native_surface_identity_or_contract_mismatch"}
    iv30 = result.get("iv30")
    if not isinstance(iv30, dict) or iv30.get("days") != 30:
        return None, {**unavailable, "reason": "native_surface_iv30_tenor_missing"}
    value = iv30.get("iv")
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or not 0.0 < float(value) < 5.0
    ):
        return None, {**unavailable, "reason": "native_surface_iv30_value_invalid"}
    if not isinstance(decision_as_of, datetime) or decision_as_of.tzinfo is None or decision_as_of.utcoffset() is None:
        return None, {**unavailable, "reason": "decision_as_of_timezone_required"}
    decision_clock = decision_as_of.astimezone(UTC)
    try:
        surface_as_of = _clock(result.get("as_of"), "as_of")
        source_time = _clock(result.get("source_time"), "source")
        received_at = _clock(result.get("received_at"), "received")
        lower_expiry = _clock(iv30.get("lower_expiry"), "lower_expiry")
        upper_expiry = _clock(iv30.get("upper_expiry"), "upper_expiry")
    except ValueError as exc:
        return None, {**unavailable, "reason": str(exc)}
    if not (source_time <= received_at <= surface_as_of <= decision_clock):
        return None, {**unavailable, "reason": "native_surface_iv30_non_causal_timestamps"}
    if (decision_clock - source_time).total_seconds() > age_limit:
        return None, {**unavailable, "reason": "native_surface_iv30_stale"}
    if (decision_clock - surface_as_of).total_seconds() > age_limit:
        return None, {**unavailable, "reason": "native_surface_iv30_observation_stale"}
    target_expiry = surface_as_of + timedelta(days=30)
    if not (surface_as_of < lower_expiry <= target_expiry <= upper_expiry):
        return None, {**unavailable, "reason": "native_surface_iv30_expiry_bracket_invalid"}
    if not is_sha256_hex(result.get("calendar_reference_id")):
        return None, {**unavailable, "reason": "native_surface_calendar_provenance_missing"}
    forward_refs = result.get("forward_reference_ids")
    used_tokens = result.get("used_tokens")
    if (
        not isinstance(forward_refs, (list, tuple))
        or not forward_refs
        or any(not is_sha256_hex(ref) for ref in forward_refs)
        or not isinstance(used_tokens, (list, tuple))
        or not used_tokens
        or any(type(token) is not int or token <= 0 for token in used_tokens)
    ):
        return None, {**unavailable, "reason": "native_surface_market_provenance_missing"}
    weight = iv30.get("upper_weight")
    if (
        isinstance(weight, bool)
        or not isinstance(weight, (int, float))
        or not math.isfinite(float(weight))
        or not 0.0 <= float(weight) <= 1.0
    ):
        return None, {**unavailable, "reason": "native_surface_iv30_interpolation_weight_invalid"}
    if lower_expiry == upper_expiry and weight != 0.0:
        return None, {**unavailable, "reason": "native_surface_iv30_exact_expiry_weight_invalid"}
    metadata = {
        "source": "internal_cm",
        "basis": "black76_30_calendar_day_constant_maturity",
        "constant_maturity_30d": True,
        "version": SURFACE_VERSION,
        "mode": "observation",
        "underlying": underlying,
        "iv": float(value),
        "as_of": surface_as_of.isoformat(),
        "source_time": source_time.isoformat(),
        "received_at": received_at.isoformat(),
        "lower_expiry": lower_expiry.isoformat(),
        "upper_expiry": upper_expiry.isoformat(),
        "upper_weight": float(weight),
        "observation_id": envelope["observation_id"],
        "surface_sha256": envelope["surface_sha256"],
        "recording_job_id": job_id,
        "gate_eligible": True,
        "decision_eligibility_asserted": False,
    }
    return float(value), metadata

"""Deterministic observational IV30 features; no regime, VRP or entry authority."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime
from typing import Any

from nse_quant.analytics import s2_iv30_history as eod
from nse_quant.analytics.s2_iv30_history import canonical, sha
from nse_quant.core.constants import IST
from nse_quant.core.iv_statistics import iv_percentile_and_rank
from nse_quant.data_platform.json_codec import is_sha256_hex

VERSION = "s2-observational-iv30-features@1"
LIVE_VERSION = "kite_india_vix_observation_v1"
MAX_BYTES = 6 * 1024 * 1024
MAX_SAMPLES = 4096
_PROVENANCE_KEYS = frozenset(
    {"observation_id", "materialization_sha256", "revision_id", "materialization_available_at"}
)
_PROVENANCE_PIN_KEYS = _PROVENANCE_KEYS - {"materialization_available_at"}
_LIVE_REQUIRED_FLAGS = (
    "within_regular_time_window",
    "session_calendar_verified",
    "session_is_open",
)

__all__ = [
    "IST",
    "LIVE_VERSION",
    "MAX_BYTES",
    "MAX_SAMPLES",
    "VERSION",
    "build_eod_feature",
    "build_live_feature",
    "canonical",
    "sha",
]


def _time(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("S2_AWARE_FEATURE_CLOCK_REQUIRED")
    at = datetime.fromisoformat(value)
    if at.utcoffset() is None:
        raise ValueError("S2_AWARE_FEATURE_CLOCK_REQUIRED")
    return at.astimezone(UTC)


def _positive(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError("S2_POSITIVE_FINITE_IV_REQUIRED")
    return float(value)


def _provenance(value: dict[str, Any], cutoff: datetime) -> dict[str, Any]:
    if type(value) is not dict or set(value) != _PROVENANCE_KEYS:
        raise ValueError("S2_EXACT_FEATURE_PROVENANCE_REQUIRED")
    if any(not is_sha256_hex(value[key]) for key in _PROVENANCE_PIN_KEYS):
        raise ValueError("S2_EXACT_FEATURE_PINS_REQUIRED")
    if _time(value["materialization_available_at"]) > cutoff:
        raise ValueError("S2_MATERIALIZATION_NOT_YET_AVAILABLE")
    return dict(value)


def _finish(payload: dict[str, Any]) -> bytes:
    result = canonical(
        {
            "version": VERSION,
            **payload,
            "iv30_source": "india_vix",
            "mode": "observation",
            "regime_label": None,
            "publication_asserted": False,
            "decision_eligibility_asserted": False,
            "historical_availability_asserted": False,
            "acquisition_authenticity_verified": False,
            "atomic_cross_database_snapshot_asserted": False,
        }
    )
    if len(result) > MAX_BYTES:
        raise ValueError("S2_FEATURE_BYTE_BOUND")
    return result


def build_eod_feature(
    history: bytes,
    *,
    expected_history_sha256: str,
    provenance: dict[str, Any],
    as_of: str,
    trade_date: str,
    lookback: int = 252,
    minimum_history: int = 120,
    max_age_calendar_days: int = 4,
) -> bytes:
    """EOD research metric, never a substitute for fresh intraday IV30.

    IVP compares selected close with prior available daily rows (strict less).
    IVR uses at most lookback closes INCLUDING selected close; both denominators
    and date ranges are retained. Session completeness is not inferred from rows.
    """
    at = _time(as_of)
    pins = _provenance(provenance, at)
    if type(lookback) is not int or type(minimum_history) is not int or not 120 <= minimum_history <= lookback <= 252:
        raise ValueError("S2_DAILY_HISTORY_POLICY_REQUIRED")
    if type(max_age_calendar_days) is not int or not 1 <= max_age_calendar_days <= 31:
        raise ValueError("S2_BOUNDED_EOD_FRESHNESS_REQUIRED")
    selected_day = date.fromisoformat(trade_date)
    age = (at.astimezone(IST).date() - selected_day).days
    if not 1 <= age <= max_age_calendar_days:
        raise ValueError("S2_STALE_OR_NOT_COMPLETED_EOD")
    doc = eod.replay_history(history, expected_sha256=expected_history_sha256)
    if _time(doc["request"]["as_of"]) > at:
        raise ValueError("S2_FUTURE_HISTORY_POLICY")
    if doc["iv30_source"] != "india_vix":
        raise ValueError("S2_IV_SOURCE_MIXING_FORBIDDEN")

    selected: list[dict[str, Any]] = []
    prior_all: list[dict[str, Any]] = []
    for row in doc["rows"]:
        if _time(row["available_at"]) > at:
            continue
        row_date = row["trade_date"]
        if row_date == trade_date:
            selected.append(row)
        elif row_date < trade_date:
            prior_all.append(row)

    if len(selected) != 1:
        raise ValueError("S2_EXACT_AVAILABLE_EOD_REQUIRED")
    selected_row = selected[0]
    value = _positive(selected_row["iv30"])
    prior = prior_all[-lookback:]
    ivp, ivr, ivr_observation_count = iv_percentile_and_rank(
        [row["iv30"] for row in prior],
        value,
        lookback=lookback,
        minimum_history=minimum_history,
    )
    rank_rows = [*prior[-(lookback - 1) :], selected_row] if lookback > 1 else [selected_row]
    enough = ivp is not None
    reasons: list[str] = []
    if not enough:
        reasons.append("INSUFFICIENT_PRIOR_DAILY_HISTORY")
    elif ivr is None:
        reasons.append("DEGENERATE_IVR_RANGE")
    return _finish(
        {
            "feature_kind": "eod_iv30_statistics",
            "as_of": at.isoformat(),
            "trade_date": trade_date,
            "source_time": None,
            "iv30": value,
            "sampling": "supplied_eod_file_close",
            "age_calendar_days": age,
            "max_age_calendar_days": max_age_calendar_days,
            "lookback": lookback,
            "minimum_history": minimum_history,
            "prior_observation_count": len(prior),
            "prior_range": [prior[0]["trade_date"], prior[-1]["trade_date"]] if prior else None,
            "iv_percentile": ivp,
            "iv_rank": ivr,
            "ivr_observation_count": ivr_observation_count,
            "ivr_range": [rank_rows[0]["trade_date"], rank_rows[-1]["trade_date"]],
            "rank_definition": "prior-strict-less-IVP;inclusive-current-rolling-IVR@1",
            "quality_state": "valid_observation" if enough else "insufficient_history",
            "reason_codes": reasons,
            "session_coverage_verified": False,
            "live_vrp_input_asserted": False,
            "provenance": pins,
            "history_sha256": expected_history_sha256,
        }
    )


def build_live_feature(
    samples: dict[str, dict[str, Any]],
    *,
    provenance: dict[str, Any],
    as_of: str,
    max_age_seconds: float = 300,
) -> bytes:
    """Caller must native-replay every sample; this arithmetic kernel is not proof.

    Reject future dependent samples rather than silently filtering a future-built
    artifact into an earlier historical feature. Never use minute bucket time as
    the actual latest quote timestamp.
    """
    at = _time(as_of)
    pins = _provenance(provenance, at)
    age_limit = _positive(max_age_seconds)
    if (
        type(samples) is not dict
        or not 1 <= len(samples) <= MAX_SAMPLES
        or any(not is_sha256_hex(pin) for pin in samples)
    ):
        raise ValueError("S2_EXACT_LIVE_SAMPLE_SET_REQUIRED")
    selected: list[tuple[datetime, str, dict[str, Any]]] = []
    tokens: set[int] = set()
    times: set[datetime] = set()
    for revision, record in samples.items():
        if (
            type(record) is not dict
            or record.get("quality_state") != "valid_observation"
            or record.get("decision_eligibility_asserted") is not False
        ):
            raise ValueError("S2_VALID_NATIVE_VIX_OBSERVATION_REQUIRED")
        value = record.get("observation")
        if (
            type(value) is not dict
            or value.get("version") != LIVE_VERSION
            or value.get("iv30_source") != "india_vix"
            or value.get("mode") != "observation"
            or value.get("decision_eligibility_asserted") is not False
            or value.get("quote_key") != "NSE:INDIA VIX"
            or any(flag not in value for flag in _LIVE_REQUIRED_FLAGS)
        ):
            raise ValueError("S2_LIVE_VIX_PROFILE_MISMATCH")
        for key in ("raw_payload_sha256", "instrument_reference_sha256"):
            if not is_sha256_hex(value.get(key)):
                raise ValueError("S2_LIVE_VIX_REFERENCE_PIN_REQUIRED")
        token = value.get("instrument_token")
        if type(token) is not int or token <= 0:
            raise ValueError("S2_LIVE_VIX_TOKEN_REQUIRED")
        tokens.add(token)
        stamp, received, observed = (_time(value.get(key)) for key in ("source_time", "received_at", "as_of"))
        if not stamp <= received <= observed <= at:
            raise ValueError("S2_FUTURE_OR_UNORDERED_LIVE_DEPENDENCY")
        if stamp in times:
            raise ValueError("S2_AMBIGUOUS_LIVE_SOURCE_TIME")
        times.add(stamp)
        iv30, percent = _positive(value.get("iv30")), _positive(value.get("value_percent"))
        if not math.isclose(iv30 * 100.0, percent, rel_tol=1e-12, abs_tol=1e-12):
            raise ValueError("S2_LIVE_VIX_UNITS_MISMATCH")
        selected.append((stamp, revision, value))
    if len(tokens) != 1:
        raise ValueError("S2_LIVE_VIX_IDENTITY_CHANGED")
    stamp, revision, value = max(selected, key=lambda item: item[0])
    age = (at - stamp).total_seconds()
    if age > age_limit:
        raise ValueError("S2_STALE_LIVE_IV30")
    return _finish(
        {
            "feature_kind": "live_iv30_observation",
            "as_of": at.isoformat(),
            "iv30": value["iv30"],
            "source_time": stamp.isoformat(),
            "received_at": value["received_at"],
            "age_seconds": age,
            "max_age_seconds": age_limit,
            "selected_revision_id": revision,
            "source_revisions": sorted(samples),
            "instrument_token": value["instrument_token"],
            "raw_payload_sha256": value["raw_payload_sha256"],
            "instrument_reference_sha256": value["instrument_reference_sha256"],
            "within_regular_time_window": value["within_regular_time_window"],
            "session_calendar_verified": value["session_calendar_verified"],
            "session_is_open": value["session_is_open"],
            "quality_state": "valid_observation",
            "provenance": pins,
            "model_suitability_verified": False,
            "vrp_gate_passed": False,
        }
    )

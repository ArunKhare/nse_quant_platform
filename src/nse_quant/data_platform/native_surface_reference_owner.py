"""Owner-side exact-pinned resolution and session freeze for native IV30 inputs.

This workflow is called only by the Medallion owner. It performs no independent
DuckDB writes outside the supplied owner connections and never grants decision
eligibility.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.data_platform.native_surface_reference_normalizers import (
    MatchedForwardNormalizer,
    NSEExpiryCalendarNormalizer,
)
from nse_quant.data_platform.native_surface_reference_pipeline import (
    acquire_and_normalize_kite_matched_forwards,
    acquire_and_normalize_nse_expiry_calendar,
)
from nse_quant.data_platform.native_surface_reference_resolver import (
    SilverAssessmentPin,
    resolve_native_surface_reference_artifacts_with_rbi_proxy,
)
from nse_quant.data_platform.rbi_91day_tbill_proxy import RBI91DayTBillYieldNormalizer
from nse_quant.data_platform.reference_data_silver import read_reference_data_silver

MAX_CALENDAR_LOOKAHEAD_DAYS = 550
IST = ZoneInfo("Asia/Kolkata")


def _pin(result: dict[str, Any]) -> SilverAssessmentPin:
    value = result.get("assessment_pin")
    if not isinstance(value, dict):
        raise ValueError("NATIVE_SURFACE_OWNER_ASSESSMENT_PIN_MISSING")
    return SilverAssessmentPin(
        revision_id=value["revision_id"],
        context_sha256=value["context_sha256"],
    )


def _accepted(assessment: dict[str, Any], *, dataset: str, subject: str) -> list[dict[str, Any]]:
    if (
        assessment.get("dataset") != dataset
        or assessment.get("subject") != subject
        or assessment.get("source_verified") is not True
        or assessment.get("supersession_resolved") is not True
        or assessment.get("decision_eligibility_asserted") is not False
    ):
        raise ValueError("NATIVE_SURFACE_OWNER_ASSESSMENT_CONTRACT_MISMATCH")
    source_rows = assessment.get("records")
    if not isinstance(source_rows, (list, tuple)) or not source_rows:
        raise ValueError("NATIVE_SURFACE_OWNER_NO_SOURCE_RECORDS")
    rows = [row for row in source_rows if row.get("status") == "ACCEPTED" and row.get("reason_code") is None]
    if not rows:
        raise ValueError("NATIVE_SURFACE_OWNER_NO_ACCEPTED_SOURCE_RECORDS")
    if len(rows) != len(source_rows):
        raise ValueError("NATIVE_SURFACE_OWNER_SOURCE_RECORD_QUARANTINED")
    return rows


def _normalized_payload(row: dict[str, Any]) -> dict[str, Any]:
    raw_hex = row.get("normalized_payload_hex")
    if not isinstance(raw_hex, str) or len(raw_hex) > 2_097_152:
        raise ValueError("NATIVE_SURFACE_OWNER_NORMALIZED_PAYLOAD_INVALID")
    try:
        raw = bytes.fromhex(raw_hex)
        value = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise ValueError("NATIVE_SURFACE_OWNER_NORMALIZED_PAYLOAD_INVALID") from exc
    if not isinstance(value, dict):
        raise ValueError("NATIVE_SURFACE_OWNER_NORMALIZED_PAYLOAD_INVALID")
    return value


def acquire_resolve_and_freeze_native_surface_references(
    bronze: Any,
    silver: Any,
    *,
    calendar_provider: Any,
    forward_provider: Any,
    underlying: str,
    session_id: str,
    session_date: date,
    rbi_assessment_pin: SilverAssessmentPin,
    freeze_writer: Callable[..., dict[str, Any]],
    actor_id: str,
    code_revision: str,
    cycle_id: str | None = None,
    session_freeze_at: datetime | None = None,
    include_artifacts: bool = False,
) -> dict[str, Any]:
    """Acquire exact NSE/Kite sources, resolve them with the frozen RBI rate.

    Calendar and RBI inputs remain session-pinned. A supplied cycle_id gives
    each surface evaluation a distinct immutable matched-forward acquisition,
    so a prior quote is never silently reused after its freshness window.
    """
    if (
        not isinstance(underlying, str)
        or not underlying.strip()
        or underlying.strip() != underlying
        or not isinstance(session_id, str)
        or not session_id.strip()
        or not isinstance(session_date, date)
        or isinstance(session_date, datetime)
    ):
        raise ValueError("NATIVE_SURFACE_OWNER_SESSION_IDENTITY_REQUIRED")

    request_start = datetime.combine(session_date, time.min, tzinfo=IST).astimezone(UTC)
    horizon_end = request_start + timedelta(days=MAX_CALENDAR_LOOKAHEAD_DAYS)
    if cycle_id is not None and (
        not isinstance(cycle_id, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,63}", cycle_id) is None
    ):
        raise ValueError("NATIVE_SURFACE_OWNER_CYCLE_ID_INVALID")
    if session_freeze_at is not None and (
        not isinstance(session_freeze_at, datetime)
        or session_freeze_at.tzinfo is None
        or session_freeze_at.utcoffset() is None
    ):
        raise ValueError("NATIVE_SURFACE_OWNER_SESSION_FREEZE_CLOCK_INVALID")
    session_freeze_scope_id = f"KITE:{underlying}:{session_id}"
    forward_acquisition_id = session_freeze_scope_id if cycle_id is None else f"{session_freeze_scope_id}:{cycle_id}"
    calendar_result = acquire_and_normalize_nse_expiry_calendar(
        bronze,
        silver,
        provider=calendar_provider,
        underlying=underlying,
        from_dt=request_start,
        to_dt=horizon_end,
        actor_id=actor_id,
        code_revision=code_revision,
        acquisition_id=f"NSE:{session_id}",
    )
    forward_result = acquire_and_normalize_kite_matched_forwards(
        bronze,
        silver,
        provider=forward_provider,
        underlying=underlying,
        from_dt=request_start,
        to_dt=horizon_end,
        actor_id=actor_id,
        code_revision=code_revision,
        acquisition_id=forward_acquisition_id,
    )

    calendar_pin = _pin(calendar_result)
    forward_pin = _pin(forward_result)
    calendar_assessment = read_reference_data_silver(
        bronze,
        silver,
        allow_shared_catalog=bronze is silver,
        revision_id=calendar_pin.revision_id,
        expected_context_sha256=calendar_pin.context_sha256,
        normalizer=NSEExpiryCalendarNormalizer(),
    )
    forward_assessment = read_reference_data_silver(
        bronze,
        silver,
        allow_shared_catalog=bronze is silver,
        revision_id=forward_pin.revision_id,
        expected_context_sha256=forward_pin.context_sha256,
        normalizer=MatchedForwardNormalizer(),
    )
    rbi_assessment = read_reference_data_silver(
        bronze,
        silver,
        allow_shared_catalog=bronze is silver,
        revision_id=rbi_assessment_pin.revision_id,
        expected_context_sha256=rbi_assessment_pin.context_sha256,
        normalizer=RBI91DayTBillYieldNormalizer(),
    )

    calendar_rows = _accepted(calendar_assessment, dataset="expiry_calendar", subject=underlying)
    if len(calendar_rows) != 1:
        raise ValueError("NATIVE_SURFACE_OWNER_CALENDAR_SOURCE_AMBIGUOUS")
    calendar_source_record_id = calendar_rows[0]["source_record_id"]

    forward_rows = _accepted(forward_assessment, dataset="forward_observation", subject=underlying)
    forward_source_record_ids: dict[str, str] = {}
    forward_receipt_clocks: list[datetime] = []
    for row in forward_rows:
        payload = _normalized_payload(row)
        expiry_close = payload.get("expiry_close")
        evidence = payload.get("evidence")
        if (
            not isinstance(expiry_close, str)
            or not isinstance(evidence, dict)
            or not isinstance(evidence.get("received_at"), str)
        ):
            raise ValueError("NATIVE_SURFACE_OWNER_FORWARD_RECORD_INVALID")
        if expiry_close in forward_source_record_ids:
            raise ValueError("NATIVE_SURFACE_OWNER_FORWARD_EXPIRY_AMBIGUOUS")
        try:
            received_at = datetime.fromisoformat(evidence["received_at"])
        except ValueError as exc:
            raise ValueError("NATIVE_SURFACE_OWNER_FORWARD_RECEIPT_CLOCK_INVALID") from exc
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            raise ValueError("NATIVE_SURFACE_OWNER_FORWARD_RECEIPT_CLOCK_INVALID")
        forward_receipt_clocks.append(received_at.astimezone(UTC))
        forward_source_record_ids[expiry_close] = row["source_record_id"]
    if not forward_source_record_ids:
        raise ValueError("NATIVE_SURFACE_OWNER_NO_ACCEPTED_MATCHED_FORWARDS")
    as_of = max(forward_receipt_clocks)
    freeze_at = max(forward_receipt_clocks) if session_freeze_at is None else session_freeze_at.astimezone(UTC)
    if freeze_at > as_of:
        raise ValueError("NATIVE_SURFACE_OWNER_SESSION_FREEZE_AFTER_AS_OF")

    rbi_rows = _accepted(rbi_assessment, dataset="risk_free_rate_proxy", subject="INR")
    if len(rbi_rows) != 1:
        raise ValueError("NATIVE_SURFACE_OWNER_RBI_SOURCE_AMBIGUOUS")
    rbi_source_record_id = rbi_rows[0]["source_record_id"]

    resolved = resolve_native_surface_reference_artifacts_with_rbi_proxy(
        bronze,
        silver,
        underlying=underlying,
        calendar_subject=underlying,
        as_of=as_of,
        session_start=freeze_at,
        session_id=session_id,
        calendar_pin=calendar_pin,
        calendar_source_record_id=calendar_source_record_id,
        forward_pin=forward_pin,
        forward_source_record_ids=forward_source_record_ids,
        rbi_proxy_pin=rbi_assessment_pin,
        rbi_proxy_source_record_id=rbi_source_record_id,
        calendar_normalizer=NSEExpiryCalendarNormalizer(),
    )
    if resolved.get("decision_eligibility_asserted") is not False:
        raise ValueError("NATIVE_SURFACE_OWNER_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
    frozen = freeze_writer(
        metadata=resolved["rate_metadata"],
        rate=resolved["artifacts"]["rate"],
    )
    return {
        "status": "SESSION_RATE_FROZEN",
        "underlying": underlying,
        "session_id": session_id,
        "session_freeze_at": freeze_at.isoformat(),
        "as_of": as_of.isoformat(),
        "calendar_assessment_pin": calendar_result["assessment_pin"],
        "forward_assessment_pin": forward_result["assessment_pin"],
        "rbi_assessment_pin": {
            "revision_id": rbi_assessment_pin.revision_id,
            "context_sha256": rbi_assessment_pin.context_sha256,
        },
        "calendar_source_record_id": calendar_source_record_id,
        "forward_source_record_ids": forward_source_record_ids,
        "rbi_source_record_id": rbi_source_record_id,
        "session_freeze": frozen,
        "rate_metadata": resolved["rate_metadata"],
        "calendar_artifact_sha256": resolved["artifacts"]["calendar"][1],
        "forward_artifact_sha256": resolved["artifacts"]["forward"][1],
        "rate_artifact_sha256": resolved["artifacts"]["rate"][1],
        "decision_eligibility_asserted": False,
        **({"artifacts": resolved["artifacts"]} if include_artifacts else {}),
    }

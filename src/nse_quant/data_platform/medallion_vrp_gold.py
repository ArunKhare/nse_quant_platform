"""Native point-in-time VRP Gold from exact internal-CM IV30 and calibrated HAR-RV.

The builder consumes only an exact-pinned native Silver surface recording,
replayed against retained Bronze, and a calibrated HAR-RV Gold build. It never
selects a latest surface, falls back to India VIX/ATM IV, or grants decision
eligibility. The existing VRP evaluator remains the single calculation/gate
kernel.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any

from nse_quant.analytics import internal_cm_iv30_contract
from nse_quant.data_platform import native_surface_recording
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.medallion_har_rv_gold import read_har_rv_gold
from nse_quant.research.har_realized_volatility import (
    CALIBRATION_MINIMUM_SAMPLES,
    HAR_RV_CALIBRATION_VERSION,
    HAR_RV_HORIZON_DAYS,
    HAR_RV_MEASURE,
    HAR_RV_METHOD,
    HAR_RV_VERSION,
)
from nse_quant.research.variance_risk_premium import (
    VRP_CALCULATION_VERSION,
    evaluate_variance_risk_premium,
)

VERSION = "medallion-vrp-gold@1"
COMMAND = "medallion.publish_vrp_gold@1"
SCHEMA_VERSION = 1
MAX_IV30_AGE_SECONDS = 300.0
MAX_DAILY_CLOSE_AGE_DAYS = 5


class VRPGoldRejected(ValueError):
    """Native VRP Gold cannot be built, published, read or replayed."""


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _finite(value: object, field: str, *, minimum: float | None = None) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or (minimum is not None and float(value) < minimum)
    ):
        raise VRPGoldRejected(f"VRP_{field}_INVALID")
    return float(value)


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError as exc:
            raise VRPGoldRejected(f"VRP_{field}_CLOCK_INVALID") from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise VRPGoldRejected(f"VRP_{field}_CLOCK_INVALID")
    return value.astimezone(UTC)


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def initialize_vrp_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."vrp_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "gold"."vrp_schema_versions"').fetchall()
    if versions and versions != [(SCHEMA_VERSION, VERSION)]:
        raise VRPGoldRejected("VRP_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."vrp_builds" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            underlying VARCHAR NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            iv30_observation_id VARCHAR NOT NULL,
            iv30_surface_sha256 VARCHAR NOT NULL,
            iv30_recording_job_id VARCHAR NOT NULL,
            har_rv_build_id VARCHAR NOT NULL,
            har_rv_payload_sha256 VARCHAR NOT NULL,
            configured_minimum_vrp DOUBLE NOT NULL,
            effective_minimum_vrp DOUBLE NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            publication_asserted BOOLEAN NOT NULL DEFAULT FALSE,
            decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE
        )
        """
    )
    expected = (
        "build_id",
        "version",
        "underlying",
        "market_as_of",
        "as_of",
        "knowledge_cutoff",
        "evaluated_at",
        "iv30_observation_id",
        "iv30_surface_sha256",
        "iv30_recording_job_id",
        "har_rv_build_id",
        "har_rv_payload_sha256",
        "configured_minimum_vrp",
        "effective_minimum_vrp",
        "payload",
        "payload_sha256",
        "job_id",
        "published_at",
        "publication_asserted",
        "decision_eligibility_asserted",
    )
    actual = tuple(str(row[1]) for row in conn.execute("PRAGMA table_info('gold.vrp_builds')").fetchall())
    if actual != expected:
        raise VRPGoldRejected("VRP_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."vrp_builds" LIMIT 1').fetchone():
            raise VRPGoldRejected("VRP_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "gold"."vrp_schema_versions" VALUES (?, ?)',
            [SCHEMA_VERSION, VERSION],
        )


def _read_internal_iv30(
    conn: Any,
    *,
    observation_id: str,
    expected_sha256: str,
    underlying: str,
    as_of: datetime,
    max_age_seconds: float,
) -> tuple[dict[str, Any], datetime, dict[str, Any], str, datetime]:
    """Replay the exact native Silver recording against retained Bronze on owner connection."""
    if not _pin(observation_id) or not _pin(expected_sha256):
        raise VRPGoldRejected("VRP_EXACT_IV30_SURFACE_PINS_REQUIRED")
    try:
        _, recording_job_id = native_surface_recording.read_recording_metadata_owner(
            conn,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
        )
        result = native_surface_recording.replay_medallion_owner(
            conn,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
        )
    except (ValueError, TypeError, KeyError) as exc:
        raise VRPGoldRejected("VRP_IV30_NATIVE_SURFACE_EXACT_REPLAY_FAILED") from exc
    envelope = {
        "result": result,
        "replayed": True,
        "observation_id": observation_id,
        "surface_sha256": expected_sha256,
        "recording_job_id": recording_job_id,
    }
    iv_value, metadata = internal_cm_iv30_contract.resolve_replayed_internal_iv30(
        envelope,
        underlying=underlying,
        decision_as_of=as_of,
        max_age_seconds=max_age_seconds,
    )
    if iv_value is None or metadata.get("gate_eligible") is not True:
        raise VRPGoldRejected("VRP_NATIVE_INTERNAL_IV30_INELIGIBLE:" + str(metadata.get("reason", "unknown"))[:256])
    surface_as_of = _clock(metadata.get("as_of"), "IV30_AS_OF")
    availability_rows = conn.execute(
        """
        SELECT recorded_at FROM medallion_audit.job_events
        WHERE job_id=? AND state='SUCCEEDED'
        """,
        [recording_job_id],
    ).fetchall()
    if len(availability_rows) != 1:
        raise VRPGoldRejected("VRP_IV30_RECORDING_AVAILABILITY_AUDIT_INVALID")
    recorded_at = _clock(availability_rows[0][0], "IV30_RECORDING_AVAILABLE_AT")
    if recorded_at > as_of:
        raise VRPGoldRejected("VRP_IV30_RECORDING_NOT_AVAILABLE_AS_OF")
    if recording_job_id != metadata.get("recording_job_id"):
        raise VRPGoldRejected("VRP_IV30_RECORDING_JOB_ID_MISMATCH")
    return result, surface_as_of, metadata, recording_job_id, recorded_at


def _build_document(
    *,
    underlying: str,
    iv30_result: dict[str, Any],
    iv30_metadata: dict[str, Any],
    iv30_surface_as_of: datetime,
    iv30_available_at: datetime,
    iv30_observation_id: str,
    iv30_surface_sha256: str,
    iv30_recording_job_id: str,
    har_rv_record: dict[str, Any],
    as_of: datetime,
    configured_minimum_vrp: float,
    max_iv30_age_seconds: float,
    max_daily_close_age_days: int,
) -> tuple[dict[str, Any], datetime, datetime, float]:
    if (
        not isinstance(underlying, str)
        or not underlying
        or underlying != underlying.strip()
        or underlying != underlying.upper()
    ):
        raise VRPGoldRejected("VRP_UNDERLYING_INVALID")
    payload = har_rv_record.get("payload")
    if not isinstance(payload, dict):
        raise VRPGoldRejected("VRP_HAR_RV_PAYLOAD_INVALID")
    if (
        payload.get("version") != "medallion-har-rv-gold@2"
        or payload.get("instrument") != f"NSE:{underlying}"
        or payload.get("decision_eligibility_asserted") is not False
    ):
        raise VRPGoldRejected("VRP_HAR_RV_SOURCE_CONTRACT_INVALID")
    har_as_of = _clock(har_rv_record.get("as_of"), "HAR_RV_AS_OF")
    har_market_as_of = _clock(har_rv_record.get("market_as_of"), "HAR_RV_MARKET_AS_OF")
    har_knowledge_cutoff = _clock(har_rv_record.get("knowledge_cutoff"), "HAR_RV_KNOWLEDGE_CUTOFF")
    har_published_at = _clock(har_rv_record.get("published_at"), "HAR_RV_PUBLISHED_AT")
    if har_as_of > as_of or har_knowledge_cutoff > as_of or har_market_as_of > as_of or har_published_at > as_of:
        raise VRPGoldRejected("VRP_HAR_RV_NOT_AVAILABLE_AS_OF")
    if (as_of - har_market_as_of).total_seconds() > max_daily_close_age_days * 86400:
        raise VRPGoldRejected("VRP_HAR_RV_DAILY_CLOSE_STALE")
    forecast = payload.get("har_rv_forecast")
    calibration = payload.get("calibration")
    if not isinstance(forecast, dict) or not isinstance(calibration, dict):
        raise VRPGoldRejected("VRP_HAR_RV_FORECAST_OR_CALIBRATION_MISSING")
    if (
        forecast.get("method") != HAR_RV_METHOD
        or forecast.get("version") != HAR_RV_VERSION
        or forecast.get("horizon_days") != HAR_RV_HORIZON_DAYS
        or forecast.get("diagnostic_only") is not True
        or forecast.get("gate_eligible") is not False
    ):
        raise VRPGoldRejected("VRP_HAR_RV_FORECAST_CONTRACT_INVALID")
    if (
        calibration.get("version") != HAR_RV_CALIBRATION_VERSION
        or calibration.get("gate_margin_eligible") is not True
        or calibration.get("diagnostic_only") is not False
        or type(calibration.get("samples")) is not int
        or calibration["samples"] < CALIBRATION_MINIMUM_SAMPLES
    ):
        raise VRPGoldRejected("VRP_HAR_RV_CALIBRATION_NOT_ELIGIBLE")
    forecast_volatility = _finite(forecast.get("forecast_annualized_volatility"), "HAR_RV_FORECAST", minimum=0.0)
    if forecast_volatility <= 0.0:
        raise VRPGoldRejected("VRP_HAR_RV_FORECAST_INVALID")
    forecast_error_margin = _finite(calibration.get("absolute_error_p90"), "HAR_RV_CALIBRATION_MARGIN", minimum=0.0)
    configured_minimum = _finite(configured_minimum_vrp, "CONFIGURED_MINIMUM", minimum=0.0)
    effective_minimum = configured_minimum + forecast_error_margin
    if not math.isfinite(effective_minimum):
        raise VRPGoldRejected("VRP_EFFECTIVE_MINIMUM_NONFINITE")
    iv_value = _finite(iv30_result.get("iv30", {}).get("iv"), "IV30", minimum=0.0)
    if iv_value <= 0.0 or not math.isclose(
        iv_value,
        _finite(iv30_metadata.get("iv"), "IV30_METADATA", minimum=0.0),
        rel_tol=0.0,
        abs_tol=1e-12,
    ):
        raise VRPGoldRejected("VRP_IV30_VALUE_INVALID")

    gate = evaluate_variance_risk_premium(
        implied_volatility=iv_value,
        expected_realized_volatility=forecast_volatility,
        minimum_vrp=effective_minimum,
        configured_minimum_vrp=configured_minimum,
        expected_realized_volatility_method=HAR_RV_METHOD,
        expected_realized_volatility_version=HAR_RV_VERSION,
        expected_realized_volatility_horizon_days=HAR_RV_HORIZON_DAYS,
        expected_realized_volatility_measure=HAR_RV_MEASURE,
        expected_realized_volatility_is_forecast=True,
        expected_realized_volatility_calibration_is_eligible=True,
        expected_realized_volatility_calibration_version=HAR_RV_CALIBRATION_VERSION,
        expected_realized_volatility_calibration_samples=int(calibration["samples"]),
        expected_realized_volatility_calibration_margin=forecast_error_margin,
        implied_volatility_source="internal_cm",
        implied_volatility_is_30d_constant_maturity=True,
    )
    if (
        gate.calculation_version != VRP_CALCULATION_VERSION
        or gate.available is not True
        or gate.details.get("estimator_gate_eligible") is not True
        or gate.details.get("implied_volatility_gate_eligible") is not True
    ):
        raise VRPGoldRejected("VRP_EVALUATOR_INPUT_ELIGIBILITY_MISMATCH")
    if (
        iv30_metadata.get("source") != "internal_cm"
        or iv30_metadata.get("constant_maturity_30d") is not True
        or iv30_metadata.get("observation_id") != iv30_observation_id
        or iv30_metadata.get("surface_sha256") != iv30_surface_sha256
        or iv30_metadata.get("recording_job_id") != iv30_recording_job_id
    ):
        raise VRPGoldRejected("VRP_IV30_NATIVE_RECORDING_METADATA_MISMATCH")
    har_build_id = har_rv_record.get("build_id")
    har_payload_sha = har_rv_record.get("payload_sha256")
    har_manifest_sha = har_rv_record.get("source_manifest_sha256")
    if not _pin(har_build_id) or not _pin(har_payload_sha) or not _pin(har_manifest_sha):
        raise VRPGoldRejected("VRP_HAR_RV_EXACT_PINS_INVALID")
    market_as_of = max(har_market_as_of, iv30_surface_as_of)
    knowledge_cutoff = max(har_knowledge_cutoff, har_published_at, iv30_available_at)
    document = {
        "version": VERSION,
        "underlying": underlying,
        "market_as_of": market_as_of.isoformat(),
        "as_of": as_of.isoformat(),
        "knowledge_cutoff": knowledge_cutoff.isoformat(),
        "policy": {
            "max_iv30_age_seconds": max_iv30_age_seconds,
            "max_daily_close_age_days": max_daily_close_age_days,
            "configured_minimum_vrp": configured_minimum,
        },
        "iv30": {
            "source": "internal_cm",
            "kernel": iv30_metadata["version"],
            "basis": iv30_metadata["basis"],
            "days": 30,
            "iv": iv_value,
            "observation_id": iv30_observation_id,
            "surface_sha256": iv30_surface_sha256,
            "recording_job_id": iv30_recording_job_id,
            "source_time": iv30_metadata["source_time"],
            "received_at": iv30_metadata["received_at"],
            "surface_as_of": iv30_surface_as_of.isoformat(),
            "available_at": iv30_available_at.isoformat(),
            "lower_expiry": iv30_metadata["lower_expiry"],
            "upper_expiry": iv30_metadata["upper_expiry"],
            "upper_weight": iv30_metadata["upper_weight"],
        },
        "har_rv": {
            "build_id": har_build_id,
            "payload_sha256": har_payload_sha,
            "source_manifest_sha256": har_manifest_sha,
            "method": HAR_RV_METHOD,
            "version": HAR_RV_VERSION,
            "measure": HAR_RV_MEASURE,
            "horizon_days": HAR_RV_HORIZON_DAYS,
            "forecast_annualized_volatility": forecast_volatility,
            "calibration_version": HAR_RV_CALIBRATION_VERSION,
            "calibration_samples": int(calibration["samples"]),
            "forecast_error_margin": forecast_error_margin,
            "market_as_of": har_market_as_of.isoformat(),
            "knowledge_cutoff": har_knowledge_cutoff.isoformat(),
            "published_at": har_published_at.isoformat(),
        },
        "gate": {
            "calculation_version": gate.calculation_version,
            "available": gate.available,
            "passed": gate.passed,
            "variance_risk_premium": gate.variance_risk_premium,
            "implied_volatility": gate.implied_volatility,
            "expected_realized_variance": gate.expected_realized_variance,
            "configured_minimum_vrp": configured_minimum,
            "effective_minimum_vrp": effective_minimum,
            "reasons": gate.reasons,
            "details": gate.details,
        },
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
    }
    return document, market_as_of, knowledge_cutoff, effective_minimum


def publish_vrp_gold(
    conn: Any,
    *,
    underlying: str,
    iv30_observation_id: str,
    iv30_surface_sha256: str,
    har_rv_build_id: str,
    as_of: datetime,
    evaluated_at: datetime,
    configured_minimum_vrp: float,
    actor_id: str,
    code_revision: str,
    max_iv30_age_seconds: float = MAX_IV30_AGE_SECONDS,
    max_daily_close_age_days: int = MAX_DAILY_CLOSE_AGE_DAYS,
    _persist: bool = True,
) -> dict[str, Any]:
    """Build and immutably publish VRP from exact-pinned internal-CM IV30 and HAR-RV."""
    cutoff = _clock(as_of, "AS_OF")
    evaluated = _clock(evaluated_at, "EVALUATED_AT")
    if evaluated < cutoff:
        raise VRPGoldRejected("VRP_EVALUATION_PRECEDES_AS_OF")
    if type(max_daily_close_age_days) is not int or not 1 <= max_daily_close_age_days <= 30:
        raise VRPGoldRejected("VRP_DAILY_CLOSE_AGE_POLICY_INVALID")
    max_age = _finite(max_iv30_age_seconds, "IV30_MAX_AGE", minimum=0.0)
    configured_minimum_vrp = _finite(configured_minimum_vrp, "CONFIGURED_MINIMUM", minimum=0.0)
    if max_age <= 0.0 or max_age > MAX_IV30_AGE_SECONDS:
        raise VRPGoldRejected("VRP_IV30_MAX_AGE_POLICY_INVALID")
    if (
        not isinstance(actor_id, str)
        or not actor_id.strip()
        or not isinstance(code_revision, str)
        or len(code_revision) != 40
        or any(character not in "0123456789abcdef" for character in code_revision)
    ):
        raise VRPGoldRejected("VRP_AUDIT_IDENTITY_INVALID")
    if _persist:
        initialize_vrp_gold(conn)

    (
        iv_result,
        iv_surface_as_of,
        iv_metadata,
        iv_recording_job_id,
        iv_available_at,
    ) = _read_internal_iv30(
        conn,
        observation_id=iv30_observation_id,
        expected_sha256=iv30_surface_sha256,
        underlying=underlying,
        as_of=cutoff,
        max_age_seconds=max_age,
    )
    try:
        har_record = read_har_rv_gold(conn, build_id=har_rv_build_id)
    except (ValueError, TypeError, KeyError) as exc:
        raise VRPGoldRejected("VRP_HAR_RV_EXACT_RETRIEVAL_FAILED") from exc
    document, market_as_of, knowledge_cutoff, effective_minimum = _build_document(
        underlying=underlying,
        iv30_result=iv_result,
        iv30_metadata=iv_metadata,
        iv30_surface_as_of=iv_surface_as_of,
        iv30_available_at=iv_available_at,
        iv30_observation_id=iv30_observation_id,
        iv30_surface_sha256=iv30_surface_sha256,
        iv30_recording_job_id=iv_recording_job_id,
        har_rv_record=har_record,
        as_of=cutoff,
        configured_minimum_vrp=configured_minimum_vrp,
        max_iv30_age_seconds=max_age,
        max_daily_close_age_days=max_daily_close_age_days,
    )
    payload = _canonical(document)
    payload_sha = _sha(payload)
    har_payload_sha = str(har_record["payload_sha256"])
    build_id = _sha(
        _canonical(
            [
                VERSION,
                underlying,
                cutoff.isoformat(),
                knowledge_cutoff.isoformat(),
                iv30_observation_id,
                iv30_surface_sha256,
                iv_recording_job_id,
                har_rv_build_id,
                har_payload_sha,
                configured_minimum_vrp,
                max_age,
                max_daily_close_age_days,
                payload_sha,
            ]
        )
    )
    if not _persist:
        return {
            "status": "BUILT_FOR_REPLAY",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "decision_eligibility_asserted": False,
        }
    existing = conn.execute(
        'SELECT payload_sha256 FROM "gold"."vrp_builds" WHERE build_id=?',
        [build_id],
    ).fetchall()
    if existing:
        if existing != [(payload_sha,)]:
            raise VRPGoldRejected("VRP_IMMUTABLE_BUILD_CONFLICT")
        return {
            "status": "ALREADY_PUBLISHED",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "gate_passed": document["gate"]["passed"],
            "decision_eligibility_asserted": False,
        }
    job_id = AuditLedger(conn).plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref=f"NSE:{underlying}:{cutoff.isoformat()}",
        code_revision=code_revision,
        config_hash=payload_sha,
    )
    with AuditLedger(conn).execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                """
                INSERT INTO "gold"."vrp_builds" VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE, FALSE
                )
                """,
                [
                    build_id,
                    VERSION,
                    underlying,
                    market_as_of,
                    cutoff,
                    knowledge_cutoff,
                    evaluated,
                    iv30_observation_id,
                    iv30_surface_sha256,
                    iv_recording_job_id,
                    har_rv_build_id,
                    har_payload_sha,
                    configured_minimum_vrp,
                    effective_minimum,
                    payload,
                    payload_sha,
                    job_id,
                    datetime.now(UTC),
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "PUBLISHED",
        "build_id": build_id,
        "payload_sha256": payload_sha,
        "market_as_of": market_as_of,
        "knowledge_cutoff": knowledge_cutoff,
        "gate_available": document["gate"]["available"],
        "gate_passed": document["gate"]["passed"],
        "variance_risk_premium": document["gate"]["variance_risk_premium"],
        "configured_minimum_vrp": configured_minimum_vrp,
        "effective_minimum_vrp": effective_minimum,
        "job_id": job_id,
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
    }


def _verify_audit(
    conn: Any,
    *,
    job_id: str,
    underlying: str,
    as_of: datetime,
    digest: str,
    published_at: datetime,
) -> None:
    jobs = conn.execute(
        """
        SELECT command_name, scope_ref, code_revision, config_hash,
               parent_job_id, created_at
        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    events = conn.execute(
        """
        SELECT event_index, state, recorded_at, reason_code
        FROM medallion_audit.job_events
        WHERE job_id=? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    if len(jobs) != 1:
        raise VRPGoldRejected("VRP_PUBLICATION_AUDIT_INVALID")
    job = jobs[0]
    if (
        job[0] != COMMAND
        or job[1] != f"NSE:{underlying}:{as_of.isoformat()}"
        or not isinstance(job[2], str)
        or len(job[2]) != 40
        or any(character not in "0123456789abcdef" for character in job[2])
        or job[3] != digest
        or job[4] is not None
        or [(row[0], row[1], row[3]) for row in events]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise VRPGoldRejected("VRP_PUBLICATION_AUDIT_INVALID")
    clocks = [job[5], events[0][2], events[1][2], published_at, events[2][2]]
    if any(
        not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None for value in clocks
    ) or clocks != sorted(clocks):
        raise VRPGoldRejected("VRP_PUBLICATION_AUDIT_CLOCK_INVALID")


def read_vrp_gold(conn: Any, *, build_id: str) -> dict[str, Any]:
    if not _pin(build_id):
        raise VRPGoldRejected("VRP_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, underlying, market_as_of, as_of, knowledge_cutoff,
               evaluated_at, iv30_observation_id, iv30_surface_sha256,
               iv30_recording_job_id, har_rv_build_id, har_rv_payload_sha256,
               configured_minimum_vrp,
               effective_minimum_vrp, payload, payload_sha256, job_id, published_at,
               publication_asserted, decision_eligibility_asserted
        FROM "gold"."vrp_builds" WHERE build_id=?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise VRPGoldRejected("VRP_BUILD_NOT_FOUND")
    (
        version,
        underlying,
        market_as_of,
        as_of,
        knowledge_cutoff,
        evaluated_at,
        iv_id,
        iv_sha,
        iv_job,
        har_id,
        har_sha,
        configured_minimum,
        effective_minimum,
        raw_value,
        digest,
        job_id,
        published_at,
        publication,
        eligible,
    ) = row
    raw = bytes(raw_value)
    if version != VERSION or publication is not False or eligible is not False or _sha(raw) != digest:
        raise VRPGoldRejected("VRP_GOLD_INTEGRITY_FAILURE")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise VRPGoldRejected("VRP_GOLD_PAYLOAD_INVALID") from exc
    market_clock = _clock(market_as_of, "MARKET_AS_OF")
    as_of_clock = _clock(as_of, "AS_OF")
    knowledge_clock = _clock(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    evaluated_clock = _clock(evaluated_at, "EVALUATED_AT")
    iv30_document = document.get("iv30")
    har_document = document.get("har_rv")
    gate_document = document.get("gate")
    policy_document = document.get("policy")
    if not all(isinstance(item, dict) for item in (iv30_document, har_document, gate_document, policy_document)):
        raise VRPGoldRejected("VRP_GOLD_SEMANTIC_DOCUMENT_INVALID")
    max_age = _finite(policy_document.get("max_iv30_age_seconds"), "IV30_MAX_AGE", minimum=0.0)
    if max_age <= 0.0 or max_age > MAX_IV30_AGE_SECONDS:
        raise VRPGoldRejected("VRP_GOLD_POLICY_INVALID")
    max_daily_age = policy_document.get("max_daily_close_age_days")
    if type(max_daily_age) is not int or not 1 <= max_daily_age <= 30:
        raise VRPGoldRejected("VRP_GOLD_POLICY_INVALID")
    iv_value = _finite(iv30_document.get("iv"), "IV30", minimum=0.0)
    rv_value = _finite(har_document.get("forecast_annualized_volatility"), "HAR_RV_FORECAST", minimum=0.0)
    margin = _finite(har_document.get("forecast_error_margin"), "HAR_RV_MARGIN", minimum=0.0)
    configured = _finite(
        policy_document.get("configured_minimum_vrp"),
        "CONFIGURED_MINIMUM",
        minimum=0.0,
    )
    effective = configured + margin
    if not math.isfinite(effective) or iv_value <= 0.0 or iv_value >= 5.0 or rv_value <= 0.0:
        raise VRPGoldRejected("VRP_GOLD_SEMANTIC_INPUT_INVALID")
    vrp_value = _finite(gate_document.get("variance_risk_premium"), "VRP_VALUE")
    iv_surface_clock = _clock(iv30_document.get("surface_as_of"), "IV30_SURFACE_AS_OF")
    iv_available_clock = _clock(iv30_document.get("available_at"), "IV30_AVAILABLE_AT")
    iv_source_clock = _clock(iv30_document.get("source_time"), "IV30_SOURCE_TIME")
    iv_received_clock = _clock(iv30_document.get("received_at"), "IV30_RECEIVED_AT")
    iv_lower_expiry = _clock(iv30_document.get("lower_expiry"), "IV30_LOWER_EXPIRY")
    iv_upper_expiry = _clock(iv30_document.get("upper_expiry"), "IV30_UPPER_EXPIRY")
    iv_upper_weight = _finite(iv30_document.get("upper_weight"), "IV30_UPPER_WEIGHT", minimum=0.0)
    har_market_clock = _clock(har_document.get("market_as_of"), "HAR_RV_MARKET_AS_OF")
    har_knowledge_clock = _clock(har_document.get("knowledge_cutoff"), "HAR_RV_KNOWLEDGE_CUTOFF")
    har_published_clock = _clock(har_document.get("published_at"), "HAR_RV_PUBLISHED_AT")
    if (
        iv30_document.get("source") != "internal_cm"
        or iv30_document.get("kernel") != internal_cm_iv30_contract.SURFACE_VERSION
        or iv30_document.get("days") != 30
        or not _pin(iv30_document.get("observation_id"))
        or not _pin(iv30_document.get("surface_sha256"))
        or not isinstance(iv30_document.get("recording_job_id"), str)
        or not iv30_document["recording_job_id"]
        or iv_value >= 5.0
        or not (iv_source_clock <= iv_received_clock <= iv_surface_clock <= iv_available_clock <= as_of_clock)
        or (as_of_clock - iv_source_clock).total_seconds() > max_age
        or (as_of_clock - iv_surface_clock).total_seconds() > max_age
        or not (iv_surface_clock < iv_lower_expiry <= iv_surface_clock + timedelta(days=30) <= iv_upper_expiry)
        or iv_upper_weight > 1.0
        or not _pin(har_document.get("source_manifest_sha256"))
        or har_document.get("method") != HAR_RV_METHOD
        or har_document.get("version") != HAR_RV_VERSION
        or har_document.get("measure") != HAR_RV_MEASURE
        or har_document.get("horizon_days") != HAR_RV_HORIZON_DAYS
        or har_document.get("calibration_version") != HAR_RV_CALIBRATION_VERSION
        or type(har_document.get("calibration_samples")) is not int
        or har_document["calibration_samples"] < CALIBRATION_MINIMUM_SAMPLES
        or not math.isclose(
            effective,
            _finite(gate_document.get("effective_minimum_vrp"), "EFFECTIVE_MINIMUM"),
            rel_tol=0.0,
            abs_tol=1e-12,
        )
        or gate_document.get("calculation_version") != VRP_CALCULATION_VERSION
        or gate_document.get("available") is not True
        or type(gate_document.get("passed")) is not bool
        or not math.isclose(vrp_value, iv_value**2 - rv_value**2, rel_tol=1e-12, abs_tol=1e-15)
        or not math.isclose(
            _finite(gate_document.get("implied_volatility"), "GATE_IMPLIED_VOLATILITY"),
            iv_value,
            rel_tol=1e-12,
            abs_tol=1e-15,
        )
        or not math.isclose(
            _finite(
                gate_document.get("expected_realized_variance"),
                "EXPECTED_REALIZED_VARIANCE",
            ),
            rv_value**2,
            rel_tol=1e-12,
            abs_tol=1e-15,
        )
        or not isinstance(gate_document.get("details"), dict)
        or gate_document["details"].get("estimator_gate_eligible") is not True
        or gate_document["details"].get("implied_volatility_gate_eligible") is not True
        or gate_document["details"].get("calibration_margin_applied") is not True
        or gate_document["details"].get("minimum_vrp") != effective
        or gate_document["details"].get("configured_minimum_vrp") != configured
        or gate_document["details"].get("expected_realized_volatility_method") != HAR_RV_METHOD
        or gate_document["details"].get("expected_realized_volatility_version") != HAR_RV_VERSION
        or gate_document["details"].get("expected_realized_volatility_horizon_days") != HAR_RV_HORIZON_DAYS
        or gate_document["details"].get("expected_realized_volatility_measure") != HAR_RV_MEASURE
        or gate_document["details"].get("expected_realized_volatility_calibration_version")
        != HAR_RV_CALIBRATION_VERSION
        or gate_document["details"].get("expected_realized_volatility_calibration_samples")
        != har_document.get("calibration_samples")
        or gate_document["details"].get("expected_realized_volatility_calibration_margin") != margin
        or gate_document["details"].get("implied_volatility_source") != "internal_cm"
        or gate_document["details"].get("implied_volatility_is_30d_constant_maturity") is not True
        or iv_available_clock > as_of_clock
        or har_published_clock > as_of_clock
        or (as_of_clock - har_market_clock).total_seconds() > max_daily_age * 86400
        or max(har_knowledge_clock, har_published_clock, iv_available_clock) != knowledge_clock
        or max(har_market_clock, iv_surface_clock) != market_clock
    ):
        raise VRPGoldRejected("VRP_GOLD_SEMANTIC_CONTEXT_MISMATCH")
    if (
        _canonical(document) != raw
        or document.get("version") != VERSION
        or document.get("underlying") != underlying
        or document.get("market_as_of") != market_clock.isoformat()
        or document.get("as_of") != as_of_clock.isoformat()
        or document.get("knowledge_cutoff") != knowledge_clock.isoformat()
        or knowledge_clock > as_of_clock
        or market_clock > as_of_clock
        or evaluated_clock < as_of_clock
        or document.get("publication_asserted") is not False
        or document.get("decision_eligibility_asserted") is not False
        or document.get("iv30", {}).get("observation_id") != iv_id
        or document.get("iv30", {}).get("surface_sha256") != iv_sha
        or document.get("iv30", {}).get("recording_job_id") != iv_job
        or document.get("har_rv", {}).get("build_id") != har_id
        or document.get("har_rv", {}).get("payload_sha256") != har_sha
        or document.get("gate", {}).get("configured_minimum_vrp") != configured_minimum
        or document.get("gate", {}).get("effective_minimum_vrp") != effective_minimum
        or document.get("policy", {}).get("configured_minimum_vrp") != configured_minimum
    ):
        raise VRPGoldRejected("VRP_GOLD_CONTEXT_MISMATCH")
    policy = document.get("policy")
    if not isinstance(policy, dict):
        raise VRPGoldRejected("VRP_GOLD_POLICY_MISSING")
    max_age = _finite(policy.get("max_iv30_age_seconds"), "IV30_MAX_AGE", minimum=0.0)
    max_daily_age = policy.get("max_daily_close_age_days")
    if (
        max_age <= 0.0
        or max_age > MAX_IV30_AGE_SECONDS
        or type(max_daily_age) is not int
        or not 1 <= max_daily_age <= 30
    ):
        raise VRPGoldRejected("VRP_GOLD_POLICY_INVALID")
    expected_id = _sha(
        _canonical(
            [
                VERSION,
                underlying,
                as_of_clock.isoformat(),
                knowledge_clock.isoformat(),
                iv_id,
                iv_sha,
                iv_job,
                har_id,
                har_sha,
                configured_minimum,
                max_age,
                max_daily_age,
                digest,
            ]
        )
    )
    if expected_id != build_id or not isinstance(job_id, str) or not job_id:
        raise VRPGoldRejected("VRP_GOLD_IDENTITY_INVALID")
    _verify_audit(
        conn,
        job_id=job_id,
        underlying=underlying,
        as_of=as_of_clock,
        digest=digest,
        published_at=_clock(published_at, "PUBLISHED_AT"),
    )
    return {
        "build_id": build_id,
        "payload": document,
        "payload_sha256": digest,
        "market_as_of": market_clock,
        "as_of": as_of_clock,
        "knowledge_cutoff": knowledge_clock,
        "evaluated_at": evaluated_clock,
        "iv30_observation_id": iv_id,
        "iv30_surface_sha256": iv_sha,
        "iv30_recording_job_id": iv_job,
        "har_rv_build_id": har_id,
        "har_rv_payload_sha256": har_sha,
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def replay_vrp_gold(
    conn: Any,
    *,
    build_id: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    stored = read_vrp_gold(conn, build_id=build_id)
    payload = stored["payload"]
    if not isinstance(payload, dict):
        raise VRPGoldRejected("VRP_GOLD_CONTEXT_INVALID")
    result = publish_vrp_gold(
        conn,
        underlying=str(payload["underlying"]),
        iv30_observation_id=str(stored["iv30_observation_id"]),
        iv30_surface_sha256=str(stored["iv30_surface_sha256"]),
        har_rv_build_id=str(stored["har_rv_build_id"]),
        as_of=_clock(stored["as_of"], "AS_OF"),
        evaluated_at=_clock(stored["evaluated_at"], "EVALUATED_AT"),
        configured_minimum_vrp=float(payload["gate"]["configured_minimum_vrp"]),
        actor_id=actor_id,
        code_revision=code_revision,
        max_iv30_age_seconds=float(payload["policy"]["max_iv30_age_seconds"]),
        max_daily_close_age_days=int(payload["policy"]["max_daily_close_age_days"]),
        _persist=False,
    )
    if result.get("build_id") != build_id or result.get("payload_sha256") != stored["payload_sha256"]:
        raise VRPGoldRejected("VRP_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "decision_eligibility_asserted": False,
    }

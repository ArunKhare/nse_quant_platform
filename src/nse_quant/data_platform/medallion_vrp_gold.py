"""Native point-in-time VRP Gold from exact internal-CM IV30 and calibrated HAR-RV.

The builder consumes only exact-pinned immutable Gold artifacts. It never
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

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import research_gold_black76, research_gold_black76_store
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
from nse_quant.research.variance_risk_premium import evaluate_variance_risk_premium

VERSION = "medallion-vrp-gold@1"
COMMAND = "medallion.publish_vrp_gold@1"
TABLE = "vrp_builds"
SCHEMA_VERSION = 1
MAX_IV30_AGE_SECONDS = 300.0
MAX_DAILY_CLOSE_AGE_DAYS = 5


class VRPGoldRejected(ValueError):
    """Native VRP Gold cannot be built, published, read or replayed."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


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
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def initialize_vrp_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."vrp_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute(
        'SELECT version, definition FROM "gold"."vrp_schema_versions"'
    ).fetchall()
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
            iv30_artifact_id VARCHAR NOT NULL,
            iv30_artifact_sha256 VARCHAR NOT NULL,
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
        "build_id", "version", "underlying", "market_as_of", "as_of",
        "knowledge_cutoff", "evaluated_at", "iv30_artifact_id",
        "iv30_artifact_sha256", "har_rv_build_id", "har_rv_payload_sha256",
        "configured_minimum_vrp", "effective_minimum_vrp", "payload",
        "payload_sha256", "job_id", "published_at", "publication_asserted",
        "decision_eligibility_asserted",
    )
    actual = tuple(
        str(row[1]) for row in conn.execute("PRAGMA table_info('gold.vrp_builds')").fetchall()
    )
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
    artifact_id: str,
    expected_sha256: str,
    underlying: str,
    as_of: datetime,
    max_age_seconds: float,
) -> tuple[dict[str, Any], dict[str, Any], datetime]:
    if not _pin(artifact_id) or not _pin(expected_sha256):
        raise VRPGoldRejected("VRP_EXACT_IV30_ARTIFACT_PINS_REQUIRED")
    rows = conn.execute(
        """
        SELECT artifact_sha256, payload, available_at, recorded_at, job_id
        FROM "gold"."research_black76_surface_artifacts"
        WHERE artifact_id = ?
        """,
        [artifact_id],
    ).fetchall()
    if len(rows) != 1:
        raise VRPGoldRejected("VRP_IV30_ARTIFACT_NOT_FOUND_OR_CONFLICTED")
    digest, raw_value, available_at, recorded_at, job_id = rows[0]
    raw = bytes(raw_value)
    if digest != expected_sha256 or _sha(raw) != digest:
        raise VRPGoldRejected("VRP_IV30_ARTIFACT_HASH_MISMATCH")
    available_clock = _clock(available_at, "IV30_AVAILABLE_AT")
    recorded_clock = _clock(recorded_at, "IV30_RECORDED_AT")
    if available_clock > as_of or recorded_clock > as_of:
        raise VRPGoldRejected("VRP_IV30_ARTIFACT_NOT_AVAILABLE_AS_OF")
    research_gold_black76_store._verify_audit(
        conn,
        job_id=str(job_id),
        artifact_id=artifact_id,
        digest=digest,
        recorded_at=recorded_at,
    )
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise VRPGoldRejected("VRP_IV30_ARTIFACT_MALFORMED") from exc
    if (
        not isinstance(document, dict)
        or research_gold_black76._canonical(document) != raw
        or document.get("version") != research_gold_black76.VERSION
        or document.get("artifact_id") != artifact_id
        or document.get("decision_eligibility_asserted") is not False
    ):
        raise VRPGoldRejected("VRP_IV30_ARTIFACT_CONTRACT_INVALID")
    try:
        result = research_gold_black76.replay_research_gold_black76_bundle(
            document, expected_sha256=digest
        )
    except (ValueError, TypeError, KeyError) as exc:
        raise VRPGoldRejected("VRP_IV30_EXACT_REPLAY_FAILED") from exc
    if (
        not isinstance(result, dict)
        or result.get("underlying") != underlying
        or result.get("version") != cm.VERSION
        or result.get("iv_source") != "internal_cm"
        or result.get("mode") != "observation"
        or result.get("decision_eligibility_asserted") is not False
    ):
        raise VRPGoldRejected("VRP_IV30_SOURCE_OR_UNDERLYING_MISMATCH")
    iv30 = result.get("iv30")
    if not isinstance(iv30, dict) or iv30.get("days") != 30:
        raise VRPGoldRejected("VRP_IV30_CONSTANT_MATURITY_TENOR_REQUIRED")
    iv_value = _finite(iv30.get("iv"), "IV30", minimum=0.0)
    if iv_value <= 0.0:
        raise VRPGoldRejected("VRP_IV30_VALUE_INVALID")
    surface_as_of = _clock(result.get("as_of"), "IV30_AS_OF")
    source_time = _clock(result.get("source_time"), "IV30_SOURCE_TIME")
    received_at = _clock(result.get("received_at"), "IV30_RECEIVED_AT")
    if not source_time <= received_at <= surface_as_of <= as_of:
        raise VRPGoldRejected("VRP_IV30_CAUSAL_CLOCK_ORDER_INVALID")
    if (as_of - source_time).total_seconds() > max_age_seconds:
        raise VRPGoldRejected("VRP_IV30_SOURCE_STALE")
    if surface_as_of != available_clock:
        raise VRPGoldRejected("VRP_IV30_GOLD_AVAILABILITY_CLOCK_MISMATCH")
    if (as_of - surface_as_of).total_seconds() > max_age_seconds:
        raise VRPGoldRejected("VRP_IV30_OBSERVATION_STALE")
    target_expiry = surface_as_of + timedelta(days=30)
    lower_expiry = _clock(iv30.get("lower_expiry"), "IV30_LOWER_EXPIRY")
    upper_expiry = _clock(iv30.get("upper_expiry"), "IV30_UPPER_EXPIRY")
    if not surface_as_of < lower_expiry <= target_expiry <= upper_expiry:
        raise VRPGoldRejected("VRP_IV30_EXPIRY_BRACKET_INVALID")
    if (
        not _pin(result.get("calendar_reference_id"))
        or not isinstance(result.get("forward_reference_ids"), (list, tuple))
        or not result["forward_reference_ids"]
        or any(not _pin(item) for item in result["forward_reference_ids"])
        or not isinstance(result.get("used_tokens"), (list, tuple))
        or not result["used_tokens"]
        or any(type(token) is not int or token <= 0 for token in result["used_tokens"])
    ):
        raise VRPGoldRejected("VRP_IV30_REFERENCE_LINEAGE_INVALID")
    _finite(iv30.get("upper_weight"), "IV30_INTERPOLATION_WEIGHT", minimum=0.0)
    if float(iv30["upper_weight"]) > 1.0:
        raise VRPGoldRejected("VRP_IV30_INTERPOLATION_WEIGHT_INVALID")
    return document, result, surface_as_of


def _build_document(
    *,
    underlying: str,
    iv30_document: dict[str, Any],
    iv30_result: dict[str, Any],
    iv30_available_at: datetime,
    iv30_artifact_id: str,
    iv30_artifact_sha256: str,
    har_rv_record: dict[str, Any],
    as_of: datetime,
    evaluated_at: datetime,
    configured_minimum_vrp: float,
    max_iv30_age_seconds: float,
    max_daily_close_age_days: int,
) -> tuple[dict[str, Any], datetime, datetime, float]:
    if not isinstance(underlying, str) or not underlying or underlying != underlying.strip() or underlying != underlying.upper():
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
    if har_as_of > as_of or har_knowledge_cutoff > as_of or har_market_as_of > as_of:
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
    forecast_volatility = _finite(
        forecast.get("forecast_annualized_volatility"), "HAR_RV_FORECAST", minimum=0.0
    )
    if forecast_volatility <= 0.0:
        raise VRPGoldRejected("VRP_HAR_RV_FORECAST_INVALID")
    forecast_error_margin = _finite(
        calibration.get("absolute_error_p90"), "HAR_RV_CALIBRATION_MARGIN", minimum=0.0
    )
    configured_minimum = _finite(
        configured_minimum_vrp, "CONFIGURED_MINIMUM", minimum=0.0
    )
    effective_minimum = configured_minimum + forecast_error_margin
    if not math.isfinite(effective_minimum):
        raise VRPGoldRejected("VRP_EFFECTIVE_MINIMUM_NONFINITE")
    iv_value = _finite(iv30_result.get("iv30", {}).get("iv"), "IV30", minimum=0.0)
    if iv_value <= 0.0:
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
    if gate.details.get("estimator_gate_eligible") is not True or gate.details.get("implied_volatility_gate_eligible") is not True:
        raise VRPGoldRejected("VRP_EVALUATOR_INPUT_ELIGIBILITY_MISMATCH")
    iv_pins = iv30_document.get("evidence_pins")
    if not isinstance(iv_pins, dict):
        raise VRPGoldRejected("VRP_IV30_EVIDENCE_PINS_MISSING")
    source_artifact_id = iv_pins.get("source_artifact_id")
    source_artifact_sha = iv_pins.get("source_artifact_sha256")
    if not _pin(source_artifact_id) or not _pin(source_artifact_sha):
        raise VRPGoldRejected("VRP_IV30_NATIVE_SOURCE_PINS_INVALID")
    har_build_id = har_rv_record.get("build_id")
    har_payload_sha = har_rv_record.get("payload_sha256")
    har_manifest_sha = har_rv_record.get("source_manifest_sha256")
    if not _pin(har_build_id) or not _pin(har_payload_sha) or not _pin(har_manifest_sha):
        raise VRPGoldRejected("VRP_HAR_RV_EXACT_PINS_INVALID")
    market_as_of = max(har_market_as_of, iv30_available_at)
    knowledge_cutoff = max(har_knowledge_cutoff, _clock(iv_pins.get("snapshot_ts"), "IV30_SNAPSHOT"))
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
            "kernel": cm.VERSION,
            "days": 30,
            "iv": iv_value,
            "artifact_id": iv30_artifact_id,
            "artifact_sha256": iv30_artifact_sha256,
            "source_artifact_id": source_artifact_id,
            "source_artifact_sha256": source_artifact_sha,
            "snapshot_ts": iv_pins["snapshot_ts"],
            "surface_as_of": iv30_available_at.isoformat(),
            "calendar_sha256": iv_pins.get("calendar_sha256"),
            "forward_sha256": iv_pins.get("forward_sha256"),
            "rate_sha256": iv_pins.get("rate_sha256"),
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
    iv30_artifact_id: str,
    iv30_expected_sha256: str,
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
    if type(max_daily_close_age_days) is not int or max_daily_close_age_days < 1:
        raise VRPGoldRejected("VRP_DAILY_CLOSE_AGE_POLICY_INVALID")
    max_age = _finite(max_iv30_age_seconds, "IV30_MAX_AGE", minimum=0.0)
    configured_minimum_vrp = _finite(
        configured_minimum_vrp, "CONFIGURED_MINIMUM", minimum=0.0
    )
    if max_age <= 0.0 or max_age > MAX_IV30_AGE_SECONDS:
        raise VRPGoldRejected("VRP_IV30_MAX_AGE_POLICY_INVALID")
    if (
        not isinstance(actor_id, str) or not actor_id.strip()
        or not isinstance(code_revision, str)
        or len(code_revision) != 40
        or any(character not in "0123456789abcdef" for character in code_revision)
    ):
        raise VRPGoldRejected("VRP_AUDIT_IDENTITY_INVALID")
    initialize_vrp_gold(conn)
    iv_document, iv_result, iv_available_at = _read_internal_iv30(
        conn,
        artifact_id=iv30_artifact_id,
        expected_sha256=iv30_expected_sha256,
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
        iv30_document=iv_document,
        iv30_result=iv_result,
        iv30_available_at=iv_available_at,
        iv30_artifact_id=iv30_artifact_id,
        iv30_artifact_sha256=iv30_expected_sha256,
        har_rv_record=har_record,
        as_of=cutoff,
        evaluated_at=evaluated,
        configured_minimum_vrp=configured_minimum_vrp,
        max_iv30_age_seconds=max_age,
        max_daily_close_age_days=max_daily_close_age_days,
    )
    payload = _canonical(document)
    payload_sha = _sha(payload)
    har_payload_sha = str(har_record["payload_sha256"])
    build_id = _sha(_canonical([
        VERSION, underlying, cutoff.isoformat(), knowledge_cutoff.isoformat(),
        iv30_artifact_id, iv30_expected_sha256, har_rv_build_id,
        har_payload_sha, configured_minimum_vrp, max_age, max_daily_close_age_days,
        payload_sha,
    ]))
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
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE, FALSE
                )
                """,
                [
                    build_id, VERSION, underlying, market_as_of, cutoff,
                    knowledge_cutoff, evaluated, iv30_artifact_id,
                    iv30_expected_sha256, har_rv_build_id, har_payload_sha,
                    configured_minimum_vrp, effective_minimum, payload,
                    payload_sha, job_id, datetime.now(UTC),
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
    build_id: str,
    underlying: str,
    as_of: datetime,
    digest: str,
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
    if (
        len(jobs) != 1
        or jobs[0][:5] != (
            COMMAND, f"NSE:{underlying}:{as_of.isoformat()}",
            jobs[0][2], digest, None,
        )
        or not isinstance(jobs[0][2], str)
        or len(jobs[0][2]) != 40
        or any(character not in "0123456789abcdef" for character in jobs[0][2])
        or [(row[0], row[1], row[3]) for row in events]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise VRPGoldRejected("VRP_PUBLICATION_AUDIT_INVALID")
    clocks = [jobs[0][5], *(row[2] for row in events)]
    if any(
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        for value in clocks
    ) or clocks != sorted(clocks):
        raise VRPGoldRejected("VRP_PUBLICATION_AUDIT_CLOCK_INVALID")


def read_vrp_gold(conn: Any, *, build_id: str) -> dict[str, Any]:
    if not _pin(build_id):
        raise VRPGoldRejected("VRP_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, underlying, market_as_of, as_of, knowledge_cutoff,
               evaluated_at, iv30_artifact_id, iv30_artifact_sha256,
               har_rv_build_id, har_rv_payload_sha256, configured_minimum_vrp,
               effective_minimum_vrp, payload, payload_sha256, job_id,
               publication_asserted, decision_eligibility_asserted
        FROM "gold"."vrp_builds" WHERE build_id=?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise VRPGoldRejected("VRP_BUILD_NOT_FOUND")
    (
        version, underlying, market_as_of, as_of, knowledge_cutoff,
        evaluated_at, iv_id, iv_sha, har_id, har_sha, configured_minimum,
        effective_minimum, raw_value, digest, job_id, publication, eligible,
    ) = row
    raw = bytes(raw_value)
    if (
        version != VERSION or publication is not False or eligible is not False
        or _sha(raw) != digest
    ):
        raise VRPGoldRejected("VRP_GOLD_INTEGRITY_FAILURE")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise VRPGoldRejected("VRP_GOLD_PAYLOAD_INVALID") from exc
    market_clock = _clock(market_as_of, "MARKET_AS_OF")
    as_of_clock = _clock(as_of, "AS_OF")
    knowledge_clock = _clock(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    evaluated_clock = _clock(evaluated_at, "EVALUATED_AT")
    if (
        _canonical(document) != raw
        or document.get("version") != VERSION
        or document.get("underlying") != underlying
        or document.get("market_as_of") != market_clock.isoformat()
        or document.get("as_of") != as_of_clock.isoformat()
        or document.get("knowledge_cutoff") != knowledge_clock.isoformat()
        or knowledge_clock > as_of_clock or market_clock > as_of_clock
        or evaluated_clock < as_of_clock
        or document.get("publication_asserted") is not False
        or document.get("decision_eligibility_asserted") is not False
        or document.get("iv30", {}).get("artifact_id") != iv_id
        or document.get("iv30", {}).get("artifact_sha256") != iv_sha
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
        max_age <= 0.0 or max_age > MAX_IV30_AGE_SECONDS
        or type(max_daily_age) is not int or max_daily_age < 1
    ):
        raise VRPGoldRejected("VRP_GOLD_POLICY_INVALID")
    expected_id = _sha(_canonical([
        VERSION, underlying, as_of_clock.isoformat(), knowledge_clock.isoformat(),
        iv_id, iv_sha, har_id, har_sha, configured_minimum,
        max_age, max_daily_age, digest,
    ]))
    if expected_id != build_id or not isinstance(job_id, str) or not job_id:
        raise VRPGoldRejected("VRP_GOLD_IDENTITY_INVALID")
    _verify_audit(
        conn,
        job_id=job_id,
        build_id=build_id,
        underlying=underlying,
        as_of=as_of_clock,
        digest=digest,
    )
    return {
        "build_id": build_id,
        "payload": document,
        "payload_sha256": digest,
        "market_as_of": market_clock,
        "as_of": as_of_clock,
        "knowledge_cutoff": knowledge_clock,
        "evaluated_at": evaluated_clock,
        "iv30_artifact_id": iv_id,
        "iv30_artifact_sha256": iv_sha,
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
        iv30_artifact_id=str(stored["iv30_artifact_id"]),
        iv30_expected_sha256=str(stored["iv30_artifact_sha256"]),
        har_rv_build_id=str(stored["har_rv_build_id"]),
        as_of=_clock(stored["as_of"], "AS_OF"),
        evaluated_at=_clock(stored["evaluated_at"], "EVALUATED_AT"),
        configured_minimum_vrp=float(payload["gate"]["configured_minimum_vrp"]),
        actor_id=actor_id,
        code_revision=code_revision,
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

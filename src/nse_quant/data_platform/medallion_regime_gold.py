"""Immutable, exact-replayable institutional-regime v5 Gold observations.

This is a persistence/replay boundary, not a source assembler or eligibility gate.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from enum import Enum
from typing import Any

from nse_quant.core.regime_registry import IvState, Skew
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.research.institutional_regime_v5 import (
    VERSION as CLASSIFIER_VERSION,
)
from nse_quant.research.institutional_regime_v5 import (
    DailyValue,
    PriceDiagnostics,
    classify,
)

VERSION = "medallion-institutional-regime-gold@1"
COMMAND = "medallion.publish_institutional_regime_gold@1"
PIN_KEYS = {"native_surface_recording", "india_vix_history_file", "daily_candle_manifest", "rr25_history_manifest"}


class InstitutionalRegimeGoldRejected(ValueError):
    """Regime Gold input, publication or replay was rejected."""


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError as exc:
            raise InstitutionalRegimeGoldRejected(f"REGIME_{field}_INVALID") from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise InstitutionalRegimeGoldRejected(f"REGIME_{field}_INVALID")
    return value.astimezone(UTC)


def _plain(value: object) -> object:
    if isinstance(value, DailyValue):
        return {"session": value.session.isoformat(), "value": value.value, "source": value.source}
    if isinstance(value, PriceDiagnostics):
        return {
            "session": value.session.isoformat(),
            "adx14": value.adx14,
            "er20": value.er20,
            "chop14": value.chop14,
            "atr_percentile": value.atr_percentile,
            "bandwidth_percentile": value.bandwidth_percentile,
            "range_position": value.range_position,
            "change20": value.change20,
            "sma20_slope": value.sma20_slope,
            "di_difference": value.di_difference,
        }
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise InstitutionalRegimeGoldRejected("REGIME_INPUT_CLOCK_NAIVE")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_plain(v) for v in value]
    return value


def _daily(row: object) -> DailyValue:
    if not isinstance(row, dict) or set(row) != {"session", "value", "source"}:
        raise InstitutionalRegimeGoldRejected("REGIME_DAILY_VALUE_SHAPE_INVALID")
    try:
        return DailyValue(date.fromisoformat(row["session"]), float(row["value"]), str(row["source"]))
    except (TypeError, ValueError) as exc:
        raise InstitutionalRegimeGoldRejected("REGIME_DAILY_VALUE_INVALID") from exc


def _price(row: object) -> PriceDiagnostics:
    keys = (
        "adx14",
        "er20",
        "chop14",
        "atr_percentile",
        "bandwidth_percentile",
        "range_position",
        "change20",
        "sma20_slope",
        "di_difference",
    )
    if not isinstance(row, dict) or set(row) != {"session", *keys}:
        raise InstitutionalRegimeGoldRejected("REGIME_PRICE_DIAGNOSTICS_SHAPE_INVALID")
    try:
        return PriceDiagnostics(date.fromisoformat(row["session"]), *(float(row[k]) for k in keys))
    except (TypeError, ValueError) as exc:
        raise InstitutionalRegimeGoldRejected("REGIME_PRICE_DIAGNOSTICS_INVALID") from exc


def _inputs(value: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    required = {
        "as_of",
        "surface_time",
        "iv30",
        "iv90",
        "iv30_source",
        "eod_iv_close",
        "eod_iv_history",
        "rr25",
        "rr25_source",
        "rr25_history",
        "previous_close",
        "latest_close",
    }
    optional = {"previous_iv_state", "previous_skew", "minimum_confidence", "max_surface_age_seconds"}
    if not isinstance(value, dict) or not required <= set(value) or set(value) - required - optional:
        raise InstitutionalRegimeGoldRejected("REGIME_CLASSIFIER_INPUT_FIELDS_INVALID")
    plain_value = _plain(value)
    if not isinstance(plain_value, dict):
        raise InstitutionalRegimeGoldRejected("REGIME_CLASSIFIER_INPUTS_INVALID")
    plain: dict[str, Any] = plain_value
    cutoff = _clock(plain["as_of"], "AS_OF")
    surface_time = _clock(plain["surface_time"], "SURFACE_TIME")
    if surface_time > cutoff:
        raise InstitutionalRegimeGoldRejected("REGIME_SURFACE_AFTER_AS_OF")
    typed: dict[str, Any] = {
        **plain,
        "as_of": cutoff,
        "surface_time": surface_time,
        "eod_iv_close": _daily(plain["eod_iv_close"]),
        "eod_iv_history": tuple(_daily(x) for x in plain["eod_iv_history"]),
        "rr25_history": tuple(_daily(x) for x in plain["rr25_history"]),
        "previous_close": _price(plain["previous_close"]),
        "latest_close": _price(plain["latest_close"]),
    }
    try:
        if plain.get("previous_iv_state") is not None:
            typed["previous_iv_state"] = IvState(plain["previous_iv_state"])
        if plain.get("previous_skew") is not None:
            typed["previous_skew"] = Skew(plain["previous_skew"])
    except ValueError as exc:
        raise InstitutionalRegimeGoldRejected("REGIME_HYSTERESIS_STATE_INVALID") from exc
    return plain, typed


def _pins(value: object) -> dict[str, str]:
    if not isinstance(value, dict) or set(value) != PIN_KEYS or any(not _pin(x) for x in value.values()):
        raise InstitutionalRegimeGoldRejected("REGIME_SOURCE_PINS_INVALID")
    return dict(sorted(value.items()))


def initialize(conn: Any) -> None:
    AuditLedger(conn).initialize()
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."institutional_regime_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version,definition FROM "gold"."institutional_regime_schema_versions"').fetchall()
    if versions and versions != [(1, VERSION)]:
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS "gold"."institutional_regime_builds" (
            build_id VARCHAR PRIMARY KEY, version VARCHAR NOT NULL, classifier_version VARCHAR NOT NULL,
            underlying VARCHAR NOT NULL, market_as_of TIMESTAMPTZ NOT NULL, as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL, evaluated_at TIMESTAMPTZ NOT NULL,
            source_manifest_sha256 VARCHAR NOT NULL, source_pins BLOB NOT NULL,
            classifier_inputs BLOB NOT NULL, payload BLOB NOT NULL, payload_sha256 VARCHAR NOT NULL,
            available BOOLEAN NOT NULL, regime_label VARCHAR, job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL, publication_asserted BOOLEAN NOT NULL DEFAULT FALSE,
            decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)
    """)
    expected = (
        "build_id",
        "version",
        "classifier_version",
        "underlying",
        "market_as_of",
        "as_of",
        "knowledge_cutoff",
        "evaluated_at",
        "source_manifest_sha256",
        "source_pins",
        "classifier_inputs",
        "payload",
        "payload_sha256",
        "available",
        "regime_label",
        "job_id",
        "published_at",
        "publication_asserted",
        "decision_eligibility_asserted",
    )
    actual = tuple(r[1] for r in conn.execute("PRAGMA table_info('gold.institutional_regime_builds')").fetchall())
    if actual != expected:
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."institutional_regime_builds" LIMIT 1').fetchone():
            raise InstitutionalRegimeGoldRejected("REGIME_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute('INSERT INTO "gold"."institutional_regime_schema_versions" VALUES (1,?)', [VERSION])


def publish(
    conn: Any,
    *,
    underlying: str,
    inputs: dict[str, Any],
    source_pins: dict[str, str],
    market_as_of: datetime,
    knowledge_cutoff: datetime,
    evaluated_at: datetime,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Classify, pin and immutably persist one v5 observation."""
    if (
        not isinstance(underlying, str)
        or not underlying
        or underlying != underlying.strip()
        or underlying != underlying.upper()
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_UNDERLYING_INVALID")
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise InstitutionalRegimeGoldRejected("REGIME_ACTOR_INVALID")
    if (
        not isinstance(code_revision, str)
        or len(code_revision) != 40
        or any(char not in "0123456789abcdef" for char in code_revision)
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_CODE_REVISION_INVALID")
    plain, typed = _inputs(inputs)
    cutoff = typed["as_of"]
    market = _clock(market_as_of, "MARKET_AS_OF")
    knowledge = _clock(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    evaluated = _clock(evaluated_at, "EVALUATED_AT")
    if market > cutoff or knowledge > cutoff or evaluated < cutoff:
        raise InstitutionalRegimeGoldRejected("REGIME_POINT_IN_TIME_ORDER_INVALID")
    pin_doc = _pins(source_pins)
    classifier_result = classify(**typed)
    if (
        classifier_result.get("classifier_version") != CLASSIFIER_VERSION
        or classifier_result.get("decision_eligibility_asserted") is not False
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_CLASSIFIER_OUTPUT_INVALID")
    result = _plain(classifier_result)
    if not isinstance(result, dict):
        raise InstitutionalRegimeGoldRejected("REGIME_CLASSIFIER_OUTPUT_INVALID")
    pin_raw, input_raw = _json(pin_doc), _json(plain)
    manifest = _sha(pin_raw)
    payload = _json(
        {
            "version": VERSION,
            "classifier_version": CLASSIFIER_VERSION,
            "underlying": underlying,
            "market_as_of": market.isoformat(),
            "as_of": cutoff.isoformat(),
            "knowledge_cutoff": knowledge.isoformat(),
            "source_manifest_sha256": manifest,
            "source_pins": pin_doc,
            "classifier_inputs": json.loads(input_raw),
            "result": result,
            "publication_asserted": False,
            "decision_eligibility_asserted": False,
        }
    )
    payload_sha = _sha(payload)
    build_id = _sha(
        _json(
            [
                VERSION,
                underlying,
                market.isoformat(),
                cutoff.isoformat(),
                knowledge.isoformat(),
                manifest,
                _sha(input_raw),
                payload_sha,
            ]
        )
    )
    initialize(conn)
    old = conn.execute(
        'SELECT payload_sha256,source_manifest_sha256 FROM "gold"."institutional_regime_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if old is not None:
        if old != (payload_sha, manifest):
            raise InstitutionalRegimeGoldRejected("REGIME_GOLD_IMMUTABLE_BUILD_CONFLICT")
        replay(conn, build_id=build_id)
        return {
            "status": "ALREADY_PUBLISHED",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "available": bool(result["available"]),
            "regime_label": result.get("regime_label"),
            "decision_eligibility_asserted": False,
        }
    ledger = AuditLedger(conn)
    job = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref=f"NSE:{underlying}:{cutoff.isoformat()}",
        code_revision=code_revision,
        config_hash=manifest,
    )
    with ledger.execution(job):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."institutional_regime_builds" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                [
                    build_id,
                    VERSION,
                    CLASSIFIER_VERSION,
                    underlying,
                    market,
                    cutoff,
                    knowledge,
                    evaluated,
                    manifest,
                    pin_raw,
                    input_raw,
                    payload,
                    payload_sha,
                    bool(result["available"]),
                    result.get("regime_label"),
                    job,
                    datetime.now(UTC),
                    False,
                    False,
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
        "available": bool(result["available"]),
        "regime_label": result.get("regime_label"),
        "reason": result.get("reason"),
        "job_id": job,
        "decision_eligibility_asserted": False,
    }


def read(conn: Any, *, build_id: str) -> dict[str, Any]:
    """Read and verify immutable payload, source pins, build identity and audit."""
    if not _pin(build_id):
        raise InstitutionalRegimeGoldRejected("REGIME_BUILD_ID_INVALID")
    row = conn.execute(
        "SELECT version,classifier_version,underlying,market_as_of,as_of,knowledge_cutoff,"
        "source_manifest_sha256,source_pins,classifier_inputs,payload,payload_sha256,available,regime_label,"
        "job_id,published_at,publication_asserted,decision_eligibility_asserted "
        'FROM "gold"."institutional_regime_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if row is None:
        raise InstitutionalRegimeGoldRejected("REGIME_BUILD_NOT_FOUND")
    (
        version,
        classifier,
        underlying,
        market,
        cutoff,
        knowledge,
        manifest,
        pins_v,
        inputs_v,
        payload_v,
        payload_sha,
        available,
        label,
        job,
        published,
        publication,
        eligible,
    ) = row
    pins, inputs, payload = bytes(pins_v), bytes(inputs_v), bytes(payload_v)
    if (
        version != VERSION
        or classifier != CLASSIFIER_VERSION
        or publication is not False
        or eligible is not False
        or _sha(pins) != manifest
        or _sha(payload) != payload_sha
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_INTEGRITY_FAILURE")
    try:
        pdoc, idoc, doc = json.loads(pins), json.loads(inputs), json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_DOCUMENT_MALFORMED") from exc
    if (
        _json(pdoc) != pins
        or _json(idoc) != inputs
        or _json(doc) != payload
        or doc.get("version") != VERSION
        or doc.get("underlying") != underlying
        or doc.get("source_pins") != pdoc
        or doc.get("classifier_inputs") != idoc
        or doc.get("source_manifest_sha256") != manifest
        or doc.get("publication_asserted") is not False
        or doc.get("decision_eligibility_asserted") is not False
        or doc.get("result", {}).get("available") is not available
        or doc.get("result", {}).get("regime_label") != label
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_CONTEXT_MISMATCH")
    expected = _sha(
        _json(
            [
                VERSION,
                underlying,
                _clock(market, "MARKET_AS_OF").isoformat(),
                _clock(cutoff, "AS_OF").isoformat(),
                _clock(knowledge, "KNOWLEDGE_CUTOFF").isoformat(),
                manifest,
                _sha(inputs),
                payload_sha,
            ]
        )
    )
    if expected != build_id:
        raise InstitutionalRegimeGoldRejected("REGIME_BUILD_ID_MISMATCH")
    jobs = conn.execute(
        "SELECT command_name,actor_id,scope_ref,config_hash FROM medallion_audit.jobs WHERE job_id=? LIMIT 2", [job]
    ).fetchall()
    events = conn.execute(
        "SELECT state FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index", [job]
    ).fetchall()
    expected_scope = f"NSE:{underlying}:{_clock(cutoff, 'AS_OF').isoformat()}"
    if (
        len(jobs) != 1
        or jobs[0][0] != COMMAND
        or not jobs[0][1]
        or jobs[0][2] != expected_scope
        or jobs[0][3] != manifest
        or not events
        or events[-1][0] != "SUCCEEDED"
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_GOLD_AUDIT_INVALID")
    return {
        "build_id": build_id,
        "payload": doc,
        "payload_sha256": payload_sha,
        "job_id": job,
        "published_at": published,
        "available": available,
        "regime_label": label,
        "decision_eligibility_asserted": False,
    }


def replay(conn: Any, *, build_id: str) -> dict[str, Any]:
    """Reconstruct typed inputs and rerun the exact v5 classifier."""
    stored = read(conn, build_id=build_id)
    plain, typed = _inputs(stored["payload"]["classifier_inputs"])
    replayed_result = _plain(classify(**typed))
    if _json(plain) != _json(stored["payload"]["classifier_inputs"]) or _json(replayed_result) != _json(
        stored["payload"]["result"]
    ):
        raise InstitutionalRegimeGoldRejected("REGIME_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "decision_eligibility_asserted": False,
    }

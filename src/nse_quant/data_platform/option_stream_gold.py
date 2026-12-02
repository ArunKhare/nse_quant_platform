"""Deterministic option-chain Gold features derived only from Silver observations.

Feature set v2 publishes chain-level aggregates and an exact, source-linked
quote-mark projection for paper-position valuation. Missing inputs remain NULL.
No gap filling, decision eligibility, publication, or live trading authority is
asserted.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from datetime import UTC, datetime
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy

VERSION = "option_chain_features@2"
COMMAND = "build.option_chain_features@2"
FEATURE_SETS = "option_chain_feature_sets"
FEATURE_OBSERVATIONS = "option_chain_feature_observations"
FEATURE_ATTEMPTS = "option_chain_feature_attempts"
REQUIRED_OBSERVATION_COLUMNS = {
    "revision_id",
    "source_ordinal",
    "ts",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "tradingsymbol",
    "instrument_token",
    "lot_size",
    "delta",
    "gamma",
    "vega",
    "theta",
    "quote_status",
    "spot",
    "ltp",
    "bid",
    "ask",
    "volume",
    "oi",
    "iv",
    "quality_status",
    "bronze_snapshot_id",
    "bronze_capture_event_id",
    "bronze_envelope_hash",
    "bronze_recording_fingerprint",
    "bronze_source_label",
}
REQUIRED_REVISION_COLUMNS = {
    "revision_id",
    "bronze_snapshot_id",
    "bronze_capture_event_id",
    "bronze_envelope_hash",
    "bronze_recording_fingerprint",
    "bronze_source_label",
    "context_sha256",
    "observation_count",
    "quarantined_count",
    "recorded_at",
}


GOLD_CONTRACT = DatasetContract(
    "gold.option_chain_features",
    "2",
    Layer.GOLD,
    WritePolicy.VERSIONED_BUILDS,
    ("build_id",),
    (
        "build_id",
        "event_ts",
        "published_at",
        "feature_version",
        "silver_revision_id",
        "silver_context_sha256",
        "bronze_snapshot_id",
        "bronze_capture_event_id",
        "bronze_envelope_hash",
        "bronze_recording_fingerprint",
        "bronze_source_label",
    ),
    "option_chain_features",
)


def _json_default(value: object) -> str:
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            raise ValueError("NAIVE_DATETIME_NOT_ALLOWED")
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    raise TypeError(f"UNSUPPORTED_JSON_TYPE:{type(value).__name__}")


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
        default=_json_default,
    ).encode("utf-8")


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _pin(value: object) -> bool:
    return type(value) is str and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _schema(conn: duckdb.DuckDBPyConnection) -> None:
    obs = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='silver' AND table_name='option_stream_observations'"
        ).fetchall()
    }
    rev = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='silver' AND table_name='option_stream_revisions'"
        ).fetchall()
    }
    if not obs >= REQUIRED_OBSERVATION_COLUMNS or not rev >= REQUIRED_REVISION_COLUMNS:
        raise ValueError("SILVER_OPTION_STREAM_SCHEMA_MISMATCH")


def _verify_silver_audit(
    silver: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    revision_id: str,
    context_sha256: str,
) -> bool:
    """Verify the exact audited Silver build before deriving Gold."""
    jobs = silver.execute(
        "SELECT command_name,scope_ref,config_hash,code_revision,parent_job_id,created_at "
        "FROM medallion_audit.jobs WHERE job_id=? LIMIT 2",
        [job_id],
    ).fetchall()
    if len(jobs) != 1:
        raise ValueError("SILVER_ORIGINAL_AUDIT_JOB_MISSING")
    command, scope_ref, config_hash, code_revision, parent_job_id, created_at = jobs[0]
    if (
        command != "normalize.option_stream_silver@2"
        or scope_ref != "sha256:" + revision_id
        or config_hash != context_sha256
        or not _pin(config_hash)
        or not isinstance(code_revision, str)
        or len(code_revision) != 40
        or any(character not in "0123456789abcdef" for character in code_revision)
        or parent_job_id is not None
    ):
        raise ValueError("SILVER_ORIGINAL_AUDIT_BINDING_MISMATCH")
    history = silver.execute(
        "SELECT event_index,state,recorded_at FROM medallion_audit.job_events "
        "WHERE job_id=? ORDER BY event_index",
        [job_id],
    ).fetchall()
    if [(row[0], row[1]) for row in history] != [
        (1, "PLANNED"),
        (2, "RUNNING"),
        (3, "SUCCEEDED"),
    ]:
        raise ValueError("SILVER_ORIGINAL_AUDIT_NOT_SUCCEEDED")
    planned, running, succeeded = (row[2] for row in history)
    if not created_at <= planned <= running <= succeeded:
        raise ValueError("SILVER_ORIGINAL_AUDIT_CLOCK_ORDER_INVALID")
    attempts = silver.execute(
        "SELECT job_id,recorded_at FROM silver.option_stream_attempts "
        "WHERE revision_id=? LIMIT 2",
        [revision_id],
    ).fetchall()
    revisions = silver.execute(
        "SELECT job_id,recorded_at FROM silver.option_stream_revisions "
        "WHERE revision_id=? LIMIT 2",
        [revision_id],
    ).fetchall()
    if (
        len(attempts) != 1
        or len(revisions) != 1
        or attempts[0][0] != job_id
        or revisions[0][0] != job_id
        or not running <= revisions[0][1] <= succeeded
        or not running <= attempts[0][1] <= succeeded
    ):
        raise ValueError("SILVER_ORIGINAL_AUDIT_RECORDING_MISMATCH")
    return True


def _catalog(conn: duckdb.DuckDBPyConnection) -> str:
    row = conn.execute("SELECT current_catalog()").fetchone()
    if row is None:
        raise ValueError("CURRENT_CATALOG_UNAVAILABLE")
    return str(row[0])


def _qualify(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> str:
    return f'"{_catalog(conn)}"."{schema}"."{table}"'


def initialize_option_chain_gold(target: duckdb.DuckDBPyConnection) -> None:
    AuditLedger(target).initialize()
    catalog = _catalog(target)
    schema = f'"{catalog}"."gold"'
    target.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    sets_table = _qualify(target, "gold", FEATURE_SETS)
    observations_table = _qualify(target, "gold", FEATURE_OBSERVATIONS)
    attempts_table = _qualify(target, "gold", FEATURE_ATTEMPTS)
    target.execute(
        f"CREATE TABLE IF NOT EXISTS {sets_table} ("
        "feature_revision_id VARCHAR PRIMARY KEY,"
        "silver_revision_id VARCHAR NOT NULL UNIQUE,"
        "feature_context BLOB NOT NULL,"
        "feature_context_sha256 VARCHAR NOT NULL,"
        "recorded_at TIMESTAMPTZ NOT NULL)"
    )
    target.execute(
        f"CREATE TABLE IF NOT EXISTS {observations_table} ("
        "feature_revision_id VARCHAR NOT NULL,"
        "feature_ordinal BIGINT NOT NULL,"
        "feature_record BLOB NOT NULL,"
        "recorded_at TIMESTAMPTZ NOT NULL,"
        "PRIMARY KEY(feature_revision_id,feature_ordinal))"
    )
    target.execute(
        f"CREATE TABLE IF NOT EXISTS {attempts_table} ("
        "feature_revision_id VARCHAR PRIMARY KEY,"
        "job_id VARCHAR NOT NULL,"
        "recorded_at TIMESTAMPTZ NOT NULL)"
    )


def _feature_record(row: dict[str, Any]) -> dict[str, Any]:
    calls = [r for r in row["observations"] if r["option_type"] == "CE"]
    puts = [r for r in row["observations"] if r["option_type"] == "PE"]
    spot = row["spot"]
    atm_call = None
    atm_put = None
    if spot is not None:

        def nearest(items: list[dict[str, Any]]) -> dict[str, Any] | None:
            usable = [r for r in items if r["strike"] is not None]
            return min(usable, key=lambda r: abs(r["strike"] - spot)) if usable else None

        atm_call = nearest(calls)
        atm_put = nearest(puts)
    call_oi = sum(r["oi"] or 0 for r in calls)
    put_oi = sum(r["oi"] or 0 for r in puts)
    pcr = put_oi / call_oi if call_oi else None
    atm_iv = None
    if atm_call and atm_call["iv"] is not None:
        atm_iv = atm_call["iv"]
    elif atm_put and atm_put["iv"] is not None:
        atm_iv = atm_put["iv"]
    straddle = None
    expected_move = None
    if atm_call and atm_put and atm_call["ltp"] is not None and atm_put["ltp"] is not None:
        straddle = atm_call["ltp"] + atm_put["ltp"]
        if spot:
            expected_move = straddle / spot

    # This is a versioned Gold serving projection of exact normalized Silver
    # marks, not a replacement for Bronze/Silver source observations.
    quote_marks: list[dict[str, Any]] = []
    for observation in row["observations"]:
        token = observation.get("instrument_token")
        lot_size = observation.get("lot_size")
        tradingsymbol = observation.get("tradingsymbol")
        strike = observation.get("strike")
        expiry = observation.get("expiry")
        option_type = observation.get("option_type")
        if (
            type(token) is not int
            or token <= 0
            or type(lot_size) is not int
            or lot_size <= 0
            or not isinstance(tradingsymbol, str)
            or not tradingsymbol
            or not isinstance(expiry, dt.date)
            or not isinstance(strike, (int, float))
            or isinstance(strike, bool)
            or option_type not in {"CE", "PE"}
        ):
            continue
        quote_marks.append(
            {
                "ts": observation["ts"],
                "underlying": observation["underlying"],
                "expiry": expiry,
                "strike": float(strike),
                "option_type": option_type,
                "tradingsymbol": tradingsymbol,
                "instrument_token": token,
                "lot_size": lot_size,
                "spot": observation["spot"],
                "ltp": observation["ltp"],
                "bid": observation["bid"],
                "ask": observation["ask"],
                "volume": observation["volume"],
                "oi": observation["oi"],
                "iv": observation["iv"],
                "delta": observation["delta"],
                "gamma": observation["gamma"],
                "vega": observation["vega"],
                "theta": observation["theta"],
                "quote_status": observation["quote_status"],
                "quality_status": observation["quality_status"],
            }
        )
    return {
        "version": VERSION,
        "ts": row["ts"],
        "underlying": row["underlying"],
        "expiry": row["expiry"],
        "spot": spot,
        "atm_strike": atm_call["strike"] if atm_call else (atm_put["strike"] if atm_put else None),
        "atm_iv": atm_iv,
        "pcr": pcr,
        "call_oi": call_oi,
        "put_oi": put_oi,
        "total_volume": sum(r["volume"] or 0 for r in row["observations"]),
        "straddle": straddle,
        "expected_move": expected_move,
        "observation_count": len(row["observations"]),
        "quote_marks": quote_marks,
        "quote_marks_complete": len(quote_marks) == len(row["observations"]) and bool(quote_marks),
        "quality_status": row["quality_status"],
        "decision_eligibility_asserted": False,
    }


def build_option_chain_features(
    silver: duckdb.DuckDBPyConnection,
    target: duckdb.DuckDBPyConnection,
    *,
    actor_id: str,
    code_revision: str,
    start_date: str | None = None,
    end_date: str | None = None,
    revision_ids: list[str] | None = None,
) -> dict[str, Any]:
    if not actor_id.strip() or not code_revision.strip():
        raise ValueError("ACTOR_AND_CODE_REVISION_REQUIRED")
    _schema(silver)
    rev_table = _qualify(silver, "silver", "option_stream_revisions")
    obs_table = _qualify(silver, "silver", "option_stream_observations")
    sets_table = _qualify(target, "gold", FEATURE_SETS)
    feat_obs_table = _qualify(target, "gold", FEATURE_OBSERVATIONS)
    attempts_table = _qualify(target, "gold", FEATURE_ATTEMPTS)
    filters = []
    params: list[object] = []
    if start_date:
        filters.append("CAST(r.recorded_at AT TIME ZONE 'Asia/Kolkata' AS DATE) >= ?")
        params.append(start_date)
    if end_date:
        filters.append("CAST(r.recorded_at AT TIME ZONE 'Asia/Kolkata' AS DATE) <= ?")
        params.append(end_date)
    if revision_ids is not None:
        if (
            not revision_ids
            or len(revision_ids) > 500
            or any(not isinstance(value, str) or not value for value in revision_ids)
            or len(set(revision_ids)) != len(revision_ids)
        ):
            raise ValueError("INVALID_GOLD_SOURCE_REVISION_SELECTION")
        placeholders = ", ".join("?" for _ in revision_ids)
        filters.append(f"r.revision_id IN ({placeholders})")
        params.extend(revision_ids)
    where = ("WHERE " + " AND ".join(filters)) if filters else ""
    revision_columns = {
        row[0]
        for row in silver.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='silver' AND table_name='option_stream_revisions'"
        ).fetchall()
    }
    has_silver_job_id = "job_id" in revision_columns
    job_column = ", job_id" if has_silver_job_id else ""
    revisions = silver.execute(
        f"""
        SELECT revision_id, bronze_snapshot_id, bronze_capture_event_id,
               bronze_envelope_hash, bronze_recording_fingerprint, bronze_source_label,
               context_sha256, observation_count, quarantined_count, recorded_at{job_column}
        FROM {rev_table} r
        {where}
        ORDER BY recorded_at, revision_id
        """,
        params,
    ).fetchall()
    if revision_ids is not None and len(revisions) != len(revision_ids):
        raise ValueError("GOLD_SOURCE_SILVER_REVISION_MISSING")
    built = 0
    ledger = AuditLedger(target)
    print(f"Gold build started: silver_revisions={len(revisions)}", flush=True)
    for revision_index, revision in enumerate(revisions, start=1):
        (
            revision_id,
            snapshot_id,
            capture_event_id,
            envelope_hash,
            recording_fingerprint,
            source_label,
            context_sha256,
            observation_count,
            quarantined_count,
            recorded_at,
        ) = revision[:10]
        silver_job_id = revision[10] if has_silver_job_id else None
        silver_audit_verified = (
            _verify_silver_audit(
                silver,
                job_id=silver_job_id,
                revision_id=revision_id,
                context_sha256=context_sha256,
            )
            if silver_job_id is not None
            else False
        )
        feature_revision_id = _sha(
            _canonical(
                [
                    VERSION,
                    revision_id,
                    context_sha256,
                    recording_fingerprint,
                ]
            )
        )
        existing = target.execute(
            f"SELECT 1 FROM {sets_table} WHERE silver_revision_id=? LIMIT 1",
            [revision_id],
        ).fetchone()
        if existing:
            continue
        observations = silver.execute(
            f"""
            SELECT source_ordinal, ts, underlying, expiry, strike, option_type,
                   tradingsymbol, instrument_token, lot_size, spot, ltp, bid, ask,
                   volume, oi, iv, delta, gamma, vega, theta, quote_status, quality_status
            FROM {obs_table}
            WHERE revision_id=?
            ORDER BY source_ordinal
            """,
            [revision_id],
        ).fetchall()
        if len(observations) != observation_count:
            raise ValueError("SILVER_OBSERVATION_COUNT_MISMATCH")
        names = [
            "source_ordinal",
            "ts",
            "underlying",
            "expiry",
            "strike",
            "option_type",
            "tradingsymbol",
            "instrument_token",
            "lot_size",
            "spot",
            "ltp",
            "bid",
            "ask",
            "volume",
            "oi",
            "iv",
            "delta",
            "gamma",
            "vega",
            "theta",
            "quote_status",
            "quality_status",
        ]
        rows = [dict(zip(names, row, strict=True)) for row in observations]
        feature = _feature_record(
            {
                "observations": rows,
                "spot": rows[0]["spot"] if rows else None,
                "ts": rows[0]["ts"] if rows else None,
                "underlying": rows[0]["underlying"] if rows else None,
                "expiry": rows[0]["expiry"] if rows else None,
                "quality_status": "VALID" if quarantined_count == 0 else "QUARANTINED",
            }
        )
        context = _canonical(
            {
                "version": VERSION,
                "silver_revision_id": revision_id,
                "silver_context_sha256": context_sha256,
                "silver_audit_job_id": silver_job_id,
                "silver_audit_verified": silver_audit_verified,
                "bronze_pins": {
                    "snapshot_id": snapshot_id,
                    "capture_event_id": capture_event_id,
                    "envelope_hash": envelope_hash,
                    "recording_fingerprint": recording_fingerprint,
                    "source_label": source_label,
                },
                "feature": feature,
            }
        )
        job = ledger.plan_job(
            command_name=COMMAND,
            actor_id=actor_id,
            code_revision=code_revision,
            scope_ref="sha256:" + feature_revision_id,
            config_hash=_sha(context),
        )
        with ledger.execution(job):
            target.execute("BEGIN TRANSACTION")
            try:
                target.execute(
                    f"INSERT INTO {sets_table} VALUES (?,?,?,?,?)",
                    [feature_revision_id, revision_id, context, _sha(context), datetime.now(UTC)],
                )
                target.execute(
                    f"INSERT INTO {feat_obs_table} VALUES (?,?,?,?)",
                    [feature_revision_id, 0, context, datetime.now(UTC)],
                )
                target.execute(
                    f"INSERT INTO {attempts_table} VALUES (?,?,?)",
                    [feature_revision_id, job, datetime.now(UTC)],
                )
                target.execute("COMMIT")
            except BaseException:
                target.execute("ROLLBACK")
                raise
        built += 1
        if revision_index % 250 == 0 or revision_index == len(revisions):
            print(
                f"Gold build progress: processed={revision_index} built={built}",
                flush=True,
            )
    print(
        f"Gold build complete: processed={len(revisions)} built={built}",
        flush=True,
    )
    return {"built": built, "total_silver_revisions": len(revisions), "feature_set": VERSION}


def register_option_chain_gold_contract(target: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Register the missing Gold dataset contract without rebuilding feature data."""
    AuditLedger(target).initialize()
    registered = AuditLedger(target).register_contract(GOLD_CONTRACT)
    return {
        "contract": GOLD_CONTRACT.name,
        "contract_version": GOLD_CONTRACT.version,
        "registered": registered,
        "feature_set": VERSION,
    }

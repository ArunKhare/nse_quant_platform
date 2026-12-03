"""Read-only Medallion research preflight; never authorizes research or execution."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_instrument_registry import INGEST_COMMAND, NORMALIZE_COMMAND
from nse_quant.data_platform.medallion_native_option_chain_bronze import read_recording_owner
from nse_quant.data_platform.medallion_native_option_chain_silver import (
    COMMAND as NATIVE_OPTION_CHAIN_NORMALIZE_COMMAND,
)
from nse_quant.data_platform.medallion_native_option_chain_silver import (
    PREVIOUS_VERSION as NATIVE_OPTION_CHAIN_PREVIOUS_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import derive_records

REPORT_VERSION = "medallion-research-preflight@2"
MAX_SESSION_COUNT = 1_000
MAX_CANDLE_ROWS = 2_000_000
MAX_OPTION_CHAIN_SNAPSHOTS = 20_000
MAX_OPTION_CHAIN_QUOTES = 2_000_000

# Counts are diagnostic observations only. They are not proof of completeness.
GOLD_FAMILY_TABLES: dict[str, tuple[str, str | None, str]] = {
    "spot_features": ("spot_feature_builds", "symbol", "session_date"),
    "multi_timeframe": ("multi_timeframe_builds", "symbol", "market_as_of"),
    "har_rv": ("har_rv_builds_v2", "symbol", "market_as_of"),
    "vrp": ("vrp_builds", "underlying", "market_as_of"),
    "institutional_regime": ("institutional_regime_builds", "underlying", "market_as_of"),
    "option_chain": ("option_chain_feature_sets", None, "recorded_at"),
}


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _table_exists(conn: Any, schema: str, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=? AND table_name=? LIMIT 1",
            [schema, table],
        ).fetchone()
        is not None
    )


def _columns(conn: Any, schema: str, table: str) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema=? AND table_name=?",
            [schema, table],
        ).fetchall()
    }


def _gold_observations(conn: Any, *, underlying: str, start_date: date, end_date: date) -> dict[str, dict[str, Any]]:
    start_at = datetime.combine(start_date, time.min, tzinfo=IST).astimezone(UTC)
    end_at = datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=IST).astimezone(UTC)
    result: dict[str, dict[str, Any]] = {}
    for family, (table, scope_column, time_column) in GOLD_FAMILY_TABLES.items():
        present = _table_exists(conn, "gold", table)
        item: dict[str, Any] = {
            "table": f"gold.{table}",
            "table_present": present,
            "scope_bound": scope_column is not None,
            "count_is_completeness_proof": False,
        }
        if not present:
            item.update(observation_count=0, reason="GOLD_FAMILY_TABLE_NOT_PRESENT")
            result[family] = item
            continue
        columns = _columns(conn, "gold", table)
        required = {time_column} | ({scope_column} if scope_column else set())
        if not required.issubset(columns):
            item.update(observation_count=None, schema_compatible=False, reason="GOLD_FAMILY_TABLE_SCHEMA_MISMATCH")
            result[family] = item
            continue
        params: list[object]
        if time_column == "session_date":
            where = [f'"{time_column}">=?', f'"{time_column}"<?']
            params = [start_date, end_date + timedelta(days=1)]
        else:
            where = [f'"{time_column}">=?', f'"{time_column}"<?']
            params = [start_at, end_at]
        if scope_column:
            where.append(f'"{scope_column}"=?')
            params.append(underlying)
        if "decision_eligibility_asserted" in columns:
            where.append('"decision_eligibility_asserted"=FALSE')
        row = conn.execute(
            f'SELECT count(*),min("{time_column}"),max("{time_column}") '
            f'FROM "gold"."{table}" WHERE {" AND ".join(where)}',
            params,
        ).fetchone()
        item.update(
            observation_count=int(row[0]) if row else 0,
            first_observed=str(row[1]) if row and row[1] is not None else None,
            last_observed=str(row[2]) if row and row[2] is not None else None,
            schema_compatible=True,
            reason=None,
        )
        result[family] = item
    return result


def _latest_gold_coverage(conn: Any, underlying: str) -> dict[str, Any]:
    table = "gold_coverage_checks"
    if not _table_exists(conn, "medallion_audit", table):
        return {"table_present": False, "reason": "GOLD_COVERAGE_AUDIT_NOT_PRESENT"}
    columns = _columns(conn, "medallion_audit", table)
    required = {"coverage_id", "symbol", "checked_at", "status", "member_pins_json", "decision_eligibility_asserted"}
    if not required.issubset(columns):
        return {"table_present": True, "schema_compatible": False}
    row = conn.execute(
        """
        SELECT checked_at,status,member_pins_json,decision_eligibility_asserted
        FROM medallion_audit.gold_coverage_checks
        WHERE symbol=? ORDER BY checked_at DESC,coverage_id DESC LIMIT 1
        """,
        [underlying],
    ).fetchone()
    if row is None:
        return {"table_present": True, "latest_check_present": False}
    try:
        pins = json.loads(row[2])
        families = sorted(pins) if isinstance(pins, dict) else []
    except (TypeError, json.JSONDecodeError):
        families = []
    return {
        "table_present": True,
        "latest_check_present": True,
        "checked_at": row[0].isoformat() if isinstance(row[0], datetime) else str(row[0]),
        "status": str(row[1]),
        "pinned_families": families,
        "decision_eligibility_asserted": row[3],
        "historical_coverage_proven": False,
    }


def _candle_coverage(
    conn: Any,
    *,
    underlying: str,
    instrument_token: int | None,
    sessions: list[Any],
    as_of: datetime,
) -> dict[str, Any]:
    schema, table = "silver", "market_candles_1m"
    if not _table_exists(conn, schema, table):
        return {
            "source_table_present": False,
            "complete_for_requested_window": False,
            "reason": "SILVER_MARKET_CANDLES_1M_NOT_PRESENT",
            "sessions": [],
        }
    required = {
        "source_observation_id",
        "revision_id",
        "job_id",
        "symbol",
        "instrument_token",
        "source",
        "origin_kind",
        "interval",
        "candle_ts",
        "recorded_at",
        "publication_asserted",
        "decision_eligibility_asserted",
    }
    if not required.issubset(_columns(conn, schema, table)):
        return {
            "source_table_present": True,
            "schema_compatible": False,
            "complete_for_requested_window": False,
            "reason": "SILVER_MARKET_CANDLES_1M_SCHEMA_MISMATCH",
            "sessions": [],
        }

    first_open = sessions[0].opens_at.astimezone(UTC)
    last_close = sessions[-1].closes_at.astimezone(UTC)
    raw_tokens = conn.execute(
        """
        SELECT instrument_token,count(*)
        FROM silver.market_candles_1m
        WHERE symbol=? AND "interval"='1m'
          AND source='kite_rest_historical' AND origin_kind='historical_import'
          AND publication_asserted=FALSE AND decision_eligibility_asserted=FALSE
          AND candle_ts>=? AND candle_ts<? AND recorded_at<=?
        GROUP BY instrument_token ORDER BY instrument_token
        """,
        [underlying, first_open, last_close, as_of.astimezone(UTC)],
    ).fetchall()
    candidate_count = sum(int(row[1]) for row in raw_tokens)
    tokens = [int(row[0]) for row in raw_tokens]
    if instrument_token is None:
        if len(tokens) > 1:
            return {
                "source_table_present": True,
                "schema_compatible": True,
                "candidate_row_count": candidate_count,
                "instrument_tokens": tokens,
                "complete_for_requested_window": False,
                "reason": "INSTRUMENT_TOKEN_AMBIGUOUS_SUPPLY_EXPLICIT_TOKEN",
                "sessions": [],
            }
        if not tokens:
            return {
                "source_table_present": True,
                "schema_compatible": True,
                "candidate_row_count": 0,
                "instrument_tokens": [],
                "complete_for_requested_window": False,
                "reason": "NO_SOURCE_OBSERVATIONS_IN_REQUESTED_WINDOW",
                "sessions": [],
            }
        instrument_token = tokens[0]
    elif instrument_token <= 0:
        raise ValueError("instrument_token_must_be_positive")
    elif instrument_token not in tokens:
        return {
            "source_table_present": True,
            "schema_compatible": True,
            "candidate_row_count": candidate_count,
            "instrument_token": instrument_token,
            "instrument_tokens": tokens,
            "complete_for_requested_window": False,
            "reason": "EXPLICIT_INSTRUMENT_TOKEN_HAS_NO_SOURCE_OBSERVATIONS",
            "sessions": [],
        }

    if not (_table_exists(conn, "medallion_audit", "jobs") and _table_exists(conn, "medallion_audit", "job_events")):
        return {
            "source_table_present": True,
            "schema_compatible": True,
            "candidate_row_count": candidate_count,
            "instrument_token": instrument_token,
            "complete_for_requested_window": False,
            "reason": "MEDALLION_AUDIT_LINEAGE_TABLES_NOT_PRESENT",
            "sessions": [],
        }

    rows = conn.execute(
        """
        WITH successful_ingestion_jobs AS (
            SELECT ingestion.job_id
            FROM medallion_audit.jobs ingestion
            WHERE ingestion.command_name=?
              AND (SELECT event.state FROM medallion_audit.job_events event
                   WHERE event.job_id=ingestion.job_id
                   ORDER BY event.event_index DESC LIMIT 1)='SUCCEEDED'
        ),
        successful_normalization_jobs AS (
            SELECT normalization.job_id
            FROM medallion_audit.jobs normalization
            WHERE normalization.command_name=?
              AND (SELECT event.state FROM medallion_audit.job_events event
                   WHERE event.job_id=normalization.job_id
                   ORDER BY event.event_index DESC LIMIT 1)='SUCCEEDED'
              AND normalization.parent_job_id IN (SELECT job_id FROM successful_ingestion_jobs)
        )
        SELECT source_observation_id,revision_id,candle_ts
        FROM silver.market_candles_1m
        WHERE symbol=? AND instrument_token=? AND "interval"='1m'
          AND source='kite_rest_historical' AND origin_kind='historical_import'
          AND publication_asserted=FALSE AND decision_eligibility_asserted=FALSE
          AND candle_ts>=? AND candle_ts<? AND recorded_at<=?
          AND job_id IN (SELECT job_id FROM successful_normalization_jobs)
        QUALIFY row_number() OVER (
            PARTITION BY symbol,instrument_token,source_observation_id
            ORDER BY recorded_at DESC,revision_id DESC
        )=1
        ORDER BY candle_ts,source_observation_id
        LIMIT ?
        """,
        [
            INGEST_COMMAND,
            NORMALIZE_COMMAND,
            underlying,
            instrument_token,
            first_open,
            last_close,
            as_of.astimezone(UTC),
            MAX_CANDLE_ROWS + 1,
        ],
    ).fetchall()
    if len(rows) > MAX_CANDLE_ROWS:
        return {
            "source_table_present": True,
            "schema_compatible": True,
            "candidate_row_count": candidate_count,
            "instrument_token": instrument_token,
            "complete_for_requested_window": False,
            "reason": "CANDLE_COVERAGE_QUERY_ROW_BOUND_EXCEEDED",
            "sessions": [],
        }

    expected: dict[date, set[datetime]] = {}
    for session in sessions:
        opened, closed = session.opens_at.astimezone(UTC), session.closes_at.astimezone(UTC)
        seconds = (closed - opened).total_seconds()
        if seconds <= 0 or seconds % 60:
            raise ValueError("GOVERNED_NSE_SESSION_GRID_INVALID")
        expected[session.session_date] = {opened + timedelta(minutes=index) for index in range(int(seconds // 60))}

    actual: dict[date, list[datetime]] = defaultdict(list)
    out_of_session = 0
    for _source_id, _revision_id, candle_ts in rows:
        if not isinstance(candle_ts, datetime) or candle_ts.tzinfo is None or candle_ts.utcoffset() is None:
            raise ValueError("SILVER_CANDLE_TIMESTAMP_MUST_BE_AWARE")
        stamp = candle_ts.astimezone(UTC)
        day = stamp.astimezone(IST).date()
        if day not in expected or stamp not in expected[day]:
            out_of_session += 1
        else:
            actual[day].append(stamp)

    session_reports: list[dict[str, Any]] = []
    complete_count = 0
    for day, expected_stamps in expected.items():
        observed = actual.get(day, [])
        counts = Counter(observed)
        unique = set(observed)
        missing = sorted(expected_stamps - unique)
        duplicates = sum(count - 1 for count in counts.values() if count > 1)
        complete = not missing and duplicates == 0
        complete_count += int(complete)
        session_reports.append(
            {
                "session": day.isoformat(),
                "expected_candles": len(expected_stamps),
                "observed_unique_candles": len(unique),
                "missing_candles": len(missing),
                "duplicate_timestamps": duplicates,
                "first_observed": min(unique).isoformat() if unique else None,
                "last_observed": max(unique).isoformat() if unique else None,
                "missing_timestamp_samples": [stamp.isoformat() for stamp in missing[:5]],
                "complete": complete,
            }
        )

    complete_window = complete_count == len(sessions) and out_of_session == 0
    reasons: list[str] = []
    if not rows and candidate_count:
        reasons.append("NO_SUCCESSFUL_AUDITED_NORMALIZATION_OBSERVATIONS")
    elif not rows:
        reasons.append("NO_SOURCE_OBSERVATIONS_IN_REQUESTED_WINDOW")
    if complete_count != len(sessions):
        reasons.append("ONE_OR_MORE_GOVERNED_SESSIONS_HAVE_MISSING_OR_DUPLICATE_CANDLES")
    if out_of_session:
        reasons.append("OUT_OF_SESSION_CANDLE_OBSERVATIONS_PRESENT")
    return {
        "source_table_present": True,
        "schema_compatible": True,
        "candidate_row_count": candidate_count,
        "verified_candle_count": len(rows),
        "validation_scope": {
            "governed_regular_session_timestamp_grid": True,
            "successful_ingestion_and_normalization_job_lineage": True,
            "source_revision_payload_hash_replay": False,
            "ohlcv_value_integrity_revalidated": False,
        },
        "instrument_token": instrument_token,
        "instrument_tokens": tokens,
        "session_count": len(sessions),
        "complete_session_count": complete_count,
        "incomplete_session_count": len(sessions) - complete_count,
        "out_of_session_observation_count": out_of_session,
        "complete_for_requested_window": complete_window,
        "reason": None if complete_window else ";".join(reasons) or "HISTORICAL_CANDLE_COVERAGE_INCOMPLETE",
        "sessions": session_reports,
    }


def _option_chain_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
) -> dict[str, Any]:
    """Measure native option-chain observations with exact Bronze/Silver replay.

    Missing capture sessions are reported as observations only: the stream's
    capture cadence is not a universal per-session completeness contract.
    """
    required_tables = {
        ("silver", "native_option_chain_snapshots"),
        ("silver", "native_option_chain_session_receipts"),
        ("silver", "native_option_quotes"),
        ("bronze", "event_variants"),
        ("bronze", "ingest_batches"),
        ("bronze", "input_artifacts"),
        ("medallion_audit", "capture_session_receipts"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
    }
    missing_tables = sorted(
        f"{schema}.{table}" for schema, table in required_tables if not _table_exists(conn, schema, table)
    )
    if missing_tables:
        return {
            "source_available": False,
            "schema_compatible": False,
            "all_observed_snapshots_replay_verified": False,
            "capture_completeness_asserted": False,
            "missing_tables": missing_tables,
            "reason": "OPTION_CHAIN_SOURCE_OR_AUDIT_TABLES_UNAVAILABLE",
            "sessions": [],
        }

    snapshot_columns = _columns(conn, "silver", "native_option_chain_snapshots")
    receipt_columns = _columns(conn, "silver", "native_option_chain_session_receipts")
    quote_columns = _columns(conn, "silver", "native_option_quotes")
    required_snapshot_columns = {
        "capture_event_id",
        "source_observation_id",
        "revision_id",
        "envelope_hash",
        "payload_hash",
        "recording_fingerprint",
        "capture_session_id",
        "snapshot_id",
        "source_label",
        "snapshot_ts",
        "underlying",
        "expiry",
        "source_payload",
        "recorded_at",
        "job_id",
        "publication_asserted",
        "decision_eligibility_asserted",
    }
    required_receipt_columns = {
        "capture_session_id",
        "parent_job_id",
        "job_id",
        "lineage_sha256",
        "source_snapshots",
        "source_observations",
        "publication_asserted",
        "decision_eligibility_asserted",
    }
    required_quote_columns = {
        "source_observation_id",
        "revision_id",
        "capture_event_id",
        "underlying",
        "expiry",
        "snapshot_ts",
        "recorded_at",
        "job_id",
        "publication_asserted",
        "decision_eligibility_asserted",
    }
    if (
        not required_snapshot_columns <= snapshot_columns
        or not required_receipt_columns <= receipt_columns
        or not required_quote_columns <= quote_columns
    ):
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_snapshots_replay_verified": False,
            "capture_completeness_asserted": False,
            "reason": "OPTION_CHAIN_SILVER_SCHEMA_MISMATCH",
            "sessions": [],
        }

    bronze_event_columns = _columns(conn, "bronze", "event_variants")
    bronze_batch_columns = _columns(conn, "bronze", "ingest_batches")
    bronze_artifact_columns = _columns(conn, "bronze", "input_artifacts")
    capture_receipt_columns = _columns(conn, "medallion_audit", "capture_session_receipts")
    audit_job_columns = _columns(conn, "medallion_audit", "jobs")
    audit_event_columns = _columns(conn, "medallion_audit", "job_events")
    required_bronze_event_columns = {
        "capture_event_id",
        "envelope_hash",
        "ingest_sequence",
        "source",
        "capture_session_id",
        "source_record_id",
        "received_at",
        "recorded_at",
        "exchange_ts",
        "payload",
        "payload_hash",
        "payload_format",
        "origin_kind",
        "envelope_json",
        "first_batch_key",
        "first_job_id",
    }
    required_bronze_batch_columns = {
        "batch_key",
        "batch_fingerprint",
        "input_file_hash",
        "input_events",
        "inserted_variants",
        "exact_retries",
        "conflict_variants",
        "last_sequence",
        "job_id",
        "committed_at",
    }
    required_bronze_artifact_columns = {"artifact_hash", "artifact_bytes", "first_job_id", "recorded_at"}
    required_capture_receipt_columns = {
        "capture_session_id",
        "ingestion_job_id",
        "manifest_sha256",
        "segment_count",
        "record_count",
        "ingested_at",
    }
    required_audit_job_columns = {
        "job_id",
        "parent_job_id",
        "command_name",
        "actor_id",
        "scope_ref",
        "code_revision",
        "config_hash",
        "created_at",
    }
    required_audit_event_columns = {"job_id", "event_index", "state", "recorded_at", "reason_code"}
    incompatible = []
    for label, columns, required in (
        ("bronze.event_variants", bronze_event_columns, required_bronze_event_columns),
        ("bronze.ingest_batches", bronze_batch_columns, required_bronze_batch_columns),
        ("bronze.input_artifacts", bronze_artifact_columns, required_bronze_artifact_columns),
        ("medallion_audit.capture_session_receipts", capture_receipt_columns, required_capture_receipt_columns),
        ("medallion_audit.jobs", audit_job_columns, required_audit_job_columns),
        ("medallion_audit.job_events", audit_event_columns, required_audit_event_columns),
    ):
        if not required <= columns:
            incompatible.append(label)
    if incompatible:
        return {
            "source_available": True,
            "schema_compatible": False,
            "incompatible_tables": incompatible,
            "all_observed_snapshots_replay_verified": False,
            "capture_completeness_asserted": False,
            "reason": "OPTION_CHAIN_BRONZE_OR_AUDIT_SCHEMA_MISMATCH",
            "sessions": [],
        }

    migrated_artifacts = (
        conn.execute(
            """
        SELECT 1
        FROM bronze.event_variants event
        WHERE event.source='native_option_chain_snapshot_artifact'
          AND event.capture_event_id IN (
              SELECT capture_event_id FROM silver.native_option_chain_snapshots
              WHERE underlying=? AND recorded_at<=?
          )
        LIMIT 1
        """,
            [underlying, as_of.astimezone(UTC)],
        ).fetchone()
        is not None
    )
    if migrated_artifacts:
        migration_table = "native_iv30_bronze_migrations"
        if not _table_exists(conn, "medallion_audit", migration_table):
            return {
                "source_available": True,
                "schema_compatible": False,
                "all_observed_snapshots_replay_verified": False,
                "capture_completeness_asserted": False,
                "missing_tables": [f"medallion_audit.{migration_table}"],
                "reason": "OPTION_CHAIN_MIGRATION_RECEIPT_TABLE_NOT_PRESENT",
                "sessions": [],
            }
        migration_columns = _columns(conn, "medallion_audit", migration_table)
        required_migration_columns = {
            "source_capture_event_id",
            "source_envelope_hash",
            "source_database_sha256",
            "source_recording_fingerprint",
            "source_batch_fingerprint",
            "target_batch_key",
            "target_batch_fingerprint",
            "target_first_job_id",
            "migration_job_id",
            "status",
        }
        if not required_migration_columns <= migration_columns:
            return {
                "source_available": True,
                "schema_compatible": False,
                "all_observed_snapshots_replay_verified": False,
                "capture_completeness_asserted": False,
                "incompatible_tables": [f"medallion_audit.{migration_table}"],
                "reason": "OPTION_CHAIN_MIGRATION_RECEIPT_SCHEMA_MISMATCH",
                "sessions": [],
            }

    start_at = datetime.combine(sessions[0].session_date, time.min, tzinfo=IST).astimezone(UTC)
    end_at = datetime.combine(sessions[-1].session_date + timedelta(days=1), time.min, tzinfo=IST).astimezone(UTC)
    rows = conn.execute(
        """
        SELECT capture_event_id, source_observation_id, revision_id, envelope_hash,
               payload_hash, recording_fingerprint, capture_session_id, snapshot_id,
               source_label, snapshot_ts, underlying, expiry, source_payload,
               recorded_at, job_id, publication_asserted, decision_eligibility_asserted
        FROM silver.native_option_chain_snapshots
        WHERE underlying=? AND snapshot_ts>=? AND snapshot_ts<?
          AND recorded_at<=? AND publication_asserted=FALSE
          AND decision_eligibility_asserted=FALSE
        ORDER BY snapshot_ts, capture_session_id, capture_event_id
        LIMIT ?
        """,
        [underlying, start_at, end_at, as_of.astimezone(UTC), MAX_OPTION_CHAIN_SNAPSHOTS + 1],
    ).fetchall()
    if len(rows) > MAX_OPTION_CHAIN_SNAPSHOTS:
        return {
            "source_available": True,
            "schema_compatible": True,
            "snapshot_query_bounded": False,
            "all_observed_snapshots_replay_verified": False,
            "capture_completeness_asserted": False,
            "reason": "OPTION_CHAIN_SNAPSHOT_QUERY_BOUND_EXCEEDED",
            "sessions": [],
        }

    expected_days = {session.session_date for session in sessions}
    by_day: dict[date, dict[str, Any]] = {
        day: {
            "snapshot_count": 0,
            "quote_count": 0,
            "verified_snapshot_count": 0,
            "failed_snapshot_count": 0,
            "capture_session_ids": set(),
            "reasons": [],
        }
        for day in expected_days
    }
    _by_session: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
    quote_rows = conn.execute(
        """
        SELECT capture_event_id, source_observation_id, revision_id, job_id
        FROM silver.native_option_quotes
        WHERE underlying=? AND snapshot_ts>=? AND snapshot_ts<?
          AND recorded_at<=? AND publication_asserted=FALSE
          AND decision_eligibility_asserted=FALSE
        ORDER BY capture_event_id, source_observation_id
        LIMIT ?
        """,
        [underlying, start_at, end_at, as_of.astimezone(UTC), MAX_OPTION_CHAIN_QUOTES + 1],
    ).fetchall()
    if len(quote_rows) > MAX_OPTION_CHAIN_QUOTES:
        return {
            "source_available": True,
            "schema_compatible": True,
            "snapshot_query_bounded": True,
            "quote_query_bounded": False,
            "all_observed_snapshots_replay_verified": False,
            "capture_completeness_asserted": False,
            "reason": "OPTION_CHAIN_QUOTE_QUERY_BOUND_EXCEEDED",
            "sessions": [],
        }
    total_quotes = len(quote_rows)
    quotes_by_event: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
    for quote in quote_rows:
        quotes_by_event[str(quote[0])].append(quote)
    snapshot_event_ids = {str(row[0]) for row in rows}
    unmatched_quote_count = sum(
        len(items) for event_id, items in quotes_by_event.items() if event_id not in snapshot_event_ids
    )

    verified_snapshots = 0
    failed_snapshots = 0
    verified_quotes = 0
    for row in rows:
        (
            event_id,
            source_observation_id,
            revision_id,
            envelope_hash,
            payload_hash,
            recording_fingerprint,
            capture_session_id,
            snapshot_id,
            source_label,
            snapshot_ts,
            row_underlying,
            _expiry,
            source_payload,
            _recorded_at,
            job_id,
            publication_asserted,
            eligibility,
        ) = row
        if not isinstance(snapshot_ts, datetime) or snapshot_ts.tzinfo is None:
            raise ValueError("OPTION_CHAIN_SNAPSHOT_TIMESTAMP_MUST_BE_AWARE")
        day = snapshot_ts.astimezone(IST).date()
        if day not in by_day:
            continue
        report = by_day[day]
        report["snapshot_count"] += 1
        report["capture_session_ids"].add(str(capture_session_id))
        report["quote_count"] += len(quotes_by_event.get(str(event_id), []))
        try:
            if (
                row_underlying != underlying
                or publication_asserted is not False
                or eligibility is not False
                or not isinstance(source_payload, (bytes, bytearray))
                or hashlib.sha256(bytes(source_payload)).hexdigest() != payload_hash
                or snapshot_id != payload_hash
                or source_observation_id
                != hashlib.sha256(_canonical([NATIVE_OPTION_CHAIN_PREVIOUS_VERSION, event_id])).hexdigest()
                or revision_id
                != hashlib.sha256(
                    _canonical([NATIVE_OPTION_CHAIN_PREVIOUS_VERSION, event_id, envelope_hash, payload_hash])
                ).hexdigest()
            ):
                raise ValueError("OPTION_CHAIN_SILVER_SNAPSHOT_IDENTITY_INVALID")
            fingerprint, bronze_payload = read_recording_owner(
                conn,
                source_label=str(source_label),
                snapshot_id=str(snapshot_id),
                capture_event_id=str(event_id),
                envelope_hash=str(envelope_hash),
            )
            if fingerprint != recording_fingerprint or bronze_payload != bytes(source_payload):
                raise ValueError("OPTION_CHAIN_BRONZE_SILVER_PIN_MISMATCH")
            derived = derive_records(
                bronze_payload,
                snapshot_id=str(snapshot_id),
                capture_event_id=str(event_id),
                envelope_hash=str(envelope_hash),
            )
            expected_quote_ids: set[tuple[str, str]] = set()
            for raw_record in derived:
                record = json.loads(raw_record)
                ordinal = record["source_ordinal"]
                expected_quote_ids.add(
                    (
                        hashlib.sha256(
                            _canonical([NATIVE_OPTION_CHAIN_PREVIOUS_VERSION, event_id, ordinal])
                        ).hexdigest(),
                        hashlib.sha256(
                            _canonical(
                                [
                                    NATIVE_OPTION_CHAIN_PREVIOUS_VERSION,
                                    event_id,
                                    envelope_hash,
                                    payload_hash,
                                    ordinal,
                                ]
                            )
                        ).hexdigest(),
                    )
                )
            actual_quotes = quotes_by_event.get(str(event_id), [])
            actual_quote_ids = {(str(item[1]), str(item[2])) for item in actual_quotes}
            if actual_quote_ids != expected_quote_ids or any(str(item[3]) != str(job_id) for item in actual_quotes):
                raise ValueError("OPTION_CHAIN_SILVER_QUOTE_REVISION_SET_MISMATCH")
            receipt = conn.execute(
                """
                SELECT parent_job_id, job_id, lineage_sha256, source_snapshots,
                       source_observations, publication_asserted, decision_eligibility_asserted
                FROM silver.native_option_chain_session_receipts
                WHERE capture_session_id=?
                """,
                [capture_session_id],
            ).fetchall()
            if len(receipt) != 1:
                raise ValueError("OPTION_CHAIN_SESSION_RECEIPT_MISSING_OR_AMBIGUOUS")
            (
                parent_job_id,
                receipt_job_id,
                lineage_sha,
                source_snapshots,
                source_observations,
                receipt_publication,
                receipt_eligibility,
            ) = receipt[0]
            if (
                receipt_job_id != job_id
                or receipt_publication is not False
                or receipt_eligibility is not False
                or not isinstance(lineage_sha, str)
                or len(lineage_sha) != 64
                or source_snapshots < 1
                or source_observations < 1
            ):
                raise ValueError("OPTION_CHAIN_SESSION_RECEIPT_INVALID")
            job = conn.execute(
                """
                SELECT command_name, parent_job_id
                FROM medallion_audit.jobs WHERE job_id=?
                """,
                [job_id],
            ).fetchall()
            events = conn.execute(
                """
                SELECT event_index, state, reason_code
                FROM medallion_audit.job_events WHERE job_id=?
                ORDER BY event_index
                """,
                [job_id],
            ).fetchall()
            if (
                len(job) != 1
                or job[0] != (NATIVE_OPTION_CHAIN_NORMALIZE_COMMAND, parent_job_id)
                or [(item[0], item[1], item[2]) for item in events]
                != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
            ):
                raise ValueError("OPTION_CHAIN_NORMALIZATION_AUDIT_NOT_SUCCEEDED")
            verified_snapshots += 1
            verified_quotes += len(expected_quote_ids)
            report["verified_snapshot_count"] += 1
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            failed_snapshots += 1
            report["failed_snapshot_count"] += 1
            report["reasons"].append(str(exc)[:160])

    for _day, report in by_day.items():
        report["capture_session_ids"] = sorted(report["capture_session_ids"])
        report["reasons"] = sorted(set(report["reasons"]))
        report["all_observed_snapshots_verified"] = (
            report["snapshot_count"] > 0
            and report["failed_snapshot_count"] == 0
            and report["verified_snapshot_count"] == report["snapshot_count"]
        )
    missing_days = [day.isoformat() for day, item in sorted(by_day.items()) if item["snapshot_count"] == 0]
    return {
        "source_available": True,
        "schema_compatible": True,
        "snapshot_query_bounded": True,
        "quote_query_bounded": True,
        "underlying": underlying,
        "session_count": len(sessions),
        "sessions_with_snapshots": sum(item["snapshot_count"] > 0 for item in by_day.values()),
        "sessions_without_snapshots": missing_days,
        "missing_session_count": len(missing_days),
        "snapshot_count": len(rows),
        "quote_count": total_quotes,
        "unmatched_quote_count": unmatched_quote_count,
        "verified_snapshot_count": verified_snapshots,
        "verified_quote_count": verified_quotes,
        "failed_snapshot_count": failed_snapshots,
        "all_observed_snapshots_replay_verified": (
            bool(rows) and failed_snapshots == 0 and verified_snapshots == len(rows) and unmatched_quote_count == 0
        ),
        "capture_completeness_asserted": False,
        "missing_sessions_are_diagnostic_only": True,
        "validation_scope": {
            "exact_bronze_snapshot_replay": True,
            "bronze_recording_fingerprint_match": True,
            "silver_snapshot_identity_and_revision": True,
            "silver_quote_revision_set_matches_bronze": True,
            "successful_normalization_audit_lineage": True,
            "decision_eligibility_asserted": False,
        },
        "reason": (
            None
            if rows and failed_snapshots == 0 and unmatched_quote_count == 0
            else "NO_NATIVE_OPTION_CHAIN_OBSERVATIONS"
            if not rows and total_quotes == 0
            else "NATIVE_OPTION_QUOTES_WITHOUT_MATCHING_SILVER_SNAPSHOT"
            if unmatched_quote_count
            else "ONE_OR_MORE_NATIVE_OPTION_CHAIN_SNAPSHOTS_FAILED_REPLAY_OR_LINEAGE"
        ),
        "sessions": [
            {
                "session": day.isoformat(),
                "snapshot_count": item["snapshot_count"],
                "quote_count": item["quote_count"],
                "verified_snapshot_count": item["verified_snapshot_count"],
                "failed_snapshot_count": item["failed_snapshot_count"],
                "all_observed_snapshots_verified": item["all_observed_snapshots_verified"],
                "capture_session_ids": item["capture_session_ids"],
                "reasons": item["reasons"],
            }
            for day, item in sorted(by_day.items())
        ],
    }


def build_research_preflight_report(
    conn: Any,
    *,
    settings: Any,
    strategy_id: str,
    underlying: str,
    start_date: date,
    end_date: date,
    instrument_token: int | None = None,
    as_of: datetime | None = None,
) -> dict[str, Any]:
    """Inspect source/configuration state with SELECT-only queries."""
    if not isinstance(strategy_id, str) or not strategy_id or strategy_id != strategy_id.strip():
        raise ValueError("strategy_id_required")
    if (
        not isinstance(underlying, str)
        or not underlying
        or underlying != underlying.strip()
        or underlying != underlying.upper()
    ):
        raise ValueError("underlying_must_be_canonical_uppercase_symbol")
    if end_date < start_date:
        raise ValueError("end_date_must_not_precede_start_date")
    cutoff = as_of or datetime.now(UTC)
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError("as_of_must_be_timezone_aware")

    calendar = NSETradingCalendar.from_settings(settings.trading_calendar)
    sessions = calendar.sessions_between(start_date, end_date, include_special=False)
    if not sessions:
        raise ValueError("requested_window_contains_no_governed_regular_nse_sessions")
    if len(sessions) > MAX_SESSION_COUNT:
        raise ValueError(f"requested_window_exceeds_session_query_bound:{MAX_SESSION_COUNT}")

    try:
        profile = settings.get_strategy_profile(strategy_id)
        document = profile.model_dump(mode="json")
        declared = sorted(getattr(profile, "model_fields_set", set()))
        all_fields = getattr(type(profile), "model_fields", {})
        profile_report = {
            "profile_found": True,
            "settings_model_validation_passed": True,
            "strategy_id": strategy_id,
            "strategy_type": document.get("strategy_type"),
            "enabled": document.get("enabled") is True,
            "underlyings": document.get("underlyings", []),
            "underlying_applicable": underlying in document.get("underlyings", []),
            "configured_profile_sha256": _sha(_canonical(document)),
            "configured_fields": declared,
            "defaulted_fields": sorted(set(all_fields) - set(declared)),
            "required_timeframes": (
                document.get("timing_filter", {}).get("required_timeframes", [])
                if isinstance(document.get("timing_filter"), dict)
                else []
            ),
            "immutable_strategy_approval_verified": False,
            "approval_reason": "CONFIGURED_PROFILE_IDENTITY_IS_NOT_A_STRATEGY_APPROVAL_RECORD",
        }
    except (AttributeError, TypeError, ValueError) as exc:
        profile_report = {
            "profile_found": False,
            "settings_model_validation_passed": False,
            "strategy_id": strategy_id,
            "reason": f"{type(exc).__name__}:{str(exc)[:240]}",
            "immutable_strategy_approval_verified": False,
        }

    candles = _candle_coverage(
        conn,
        underlying=underlying,
        instrument_token=instrument_token,
        sessions=sessions,
        as_of=cutoff,
    )
    option_chain = _option_chain_coverage(
        conn,
        underlying=underlying,
        sessions=sessions,
        as_of=cutoff,
    )
    reasons = [
        "IMMUTABLE_STRATEGY_APPROVAL_NOT_VERIFIED",
        "IMMUTABLE_EXPERIMENT_DEFINITION_NOT_VERIFIED",
        "GOLD_BUILD_COUNTS_ARE_OBSERVATIONS_NOT_HISTORICAL_COMPLETENESS_PROOF",
    ]
    if not profile_report.get("profile_found"):
        reasons.append("CONFIGURED_STRATEGY_PROFILE_NOT_FOUND_OR_INVALID")
    elif not profile_report.get("enabled"):
        reasons.append("CONFIGURED_STRATEGY_PROFILE_DISABLED")
    if not profile_report.get("underlying_applicable", False):
        reasons.append("STRATEGY_PROFILE_NOT_CONFIGURED_FOR_REQUESTED_UNDERLYING")
    if not candles.get("complete_for_requested_window", False):
        reasons.append(str(candles.get("reason") or "HISTORICAL_CANDLE_COVERAGE_NOT_COMPLETE"))
    if not option_chain.get("all_observed_snapshots_replay_verified", False):
        reasons.append(str(option_chain.get("reason") or "NATIVE_OPTION_CHAIN_HISTORY_NOT_VERIFIED"))

    return {
        "report_version": REPORT_VERSION,
        "generated_at": cutoff.astimezone(UTC).isoformat(),
        "scope": {
            "strategy_id": strategy_id,
            "underlying": underlying,
            "instrument_token_requested": instrument_token,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "calendar": "configured NSE regular sessions; special sessions excluded",
            "session_count": len(sessions),
        },
        "historical_canonical_1m_coverage": candles,
        "historical_option_chain_coverage": option_chain,
        "gold_family_build_observations": _gold_observations(
            conn,
            underlying=underlying,
            start_date=start_date,
            end_date=end_date,
        ),
        "latest_point_in_time_gold_coverage": _latest_gold_coverage(conn, underlying),
        "strategy_profile": profile_report,
        "experiment_definition": {
            "immutable_definition_verified": False,
            "reason": (
                "CURRENT_EXPERIMENT_REGISTRY_RECORDS_COMPLETED_RUN_RESULTS; "
                "IT_DOES_NOT_ESTABLISH_AN_APPROVED_IMMUTABLE_EXPERIMENT_DEFINITION"
            ),
        },
        "research_execution_permitted": False,
        "backtest_execution_attempted": False,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
        "blocking_reasons": list(dict.fromkeys(reasons)),
    }

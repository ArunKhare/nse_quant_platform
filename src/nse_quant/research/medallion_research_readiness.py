"""Read-only Medallion research preflight; never authorizes research or execution."""

from __future__ import annotations

import hashlib
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import (
    medallion_evidence_registry,
    medallion_har_rv_gold,
    medallion_india_vix_history,
    medallion_multi_timeframe_gold,
    medallion_regime_assembler,
    medallion_regime_gold,
    medallion_spot_features_gold,
    native_surface_recording,
    rbi_session_freeze_store,
)
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    loads,
)
from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes as _canonical,
)
from nse_quant.data_platform.json_codec import (
    sha256_hex as _sha,
)
from nse_quant.data_platform.medallion_instrument_registry import INGEST_COMMAND, NORMALIZE_COMMAND
from nse_quant.data_platform.medallion_native_option_chain_bronze import read_recording_owner
from nse_quant.data_platform.medallion_native_option_chain_silver import (
    COMMAND as NATIVE_OPTION_CHAIN_NORMALIZE_COMMAND,
)
from nse_quant.data_platform.medallion_native_option_chain_silver import (
    PREVIOUS_VERSION as NATIVE_OPTION_CHAIN_PREVIOUS_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import derive_records, replay_snapshot
from nse_quant.research.decision_evidence_audit import (
    audit_backtest_artifacts,
    audit_decision_store,
)
from nse_quant.research.institutional_regime_v5 import DailyValue
from nse_quant.research.oos_outcome_cohorts import (
    assess_oos_fold_feasibility,
    audit_backtest_cost_schedule,
)

REPORT_VERSION = "medallion-research-preflight@9"
MAX_SESSION_COUNT = 1_000
MAX_CANDLE_ROWS = 2_000_000
MAX_OPTION_CHAIN_SNAPSHOTS = 20_000
MAX_OPTION_CHAIN_QUOTES = 2_000_000
MAX_NATIVE_IV30_SURFACES = 20_000
MAX_INSTITUTIONAL_REGIME_BUILDS = 5_000

# Counts are diagnostic observations only. They are not proof of completeness.
GOLD_FAMILY_TABLES: dict[str, tuple[str, str | None, str]] = {
    "spot_features": ("spot_feature_builds", "symbol", "session_date"),
    "multi_timeframe": ("multi_timeframe_builds", "symbol", "market_as_of"),
    "har_rv": ("har_rv_builds_v2", "symbol", "market_as_of"),
    "vrp": ("vrp_builds", "underlying", "market_as_of"),
    "institutional_regime": ("institutional_regime_builds", "underlying", "market_as_of"),
    "option_chain": ("option_chain_feature_sets", None, "recorded_at"),
}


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
        pins = loads(row[2])
        families = sorted(pins) if isinstance(pins, dict) else []
    except (TypeError, JSONDecodeError):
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
                record = loads(raw_record)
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
        except (ValueError, TypeError, KeyError, JSONDecodeError) as exc:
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


def _native_iv30_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
) -> dict[str, Any]:
    """Replay historical native S2 surfaces and their pinned RBI session rates.

    Surface rows are immutable Silver evidence. This inspection is SELECT-only;
    it does not publish Gold, create freezes, or infer a capture cadence.
    """
    required_tables = {
        ("silver", "s2_surface_variants"),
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
            "all_observed_surfaces_replay_verified": False,
            "surface_completeness_asserted": False,
            "missing_tables": missing_tables,
            "reason": "NATIVE_IV30_SURFACE_OR_BRONZE_AUDIT_TABLES_UNAVAILABLE",
            "sessions": [],
        }

    required_columns = {
        ("bronze", "event_variants"): {
            "capture_event_id",
            "envelope_hash",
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
            "ingest_sequence",
        },
        ("bronze", "ingest_batches"): {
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
        },
        ("bronze", "input_artifacts"): {"artifact_hash", "artifact_bytes", "first_job_id", "recorded_at"},
        ("medallion_audit", "jobs"): {
            "job_id",
            "parent_job_id",
            "command_name",
            "actor_id",
            "scope_ref",
            "code_revision",
            "config_hash",
            "created_at",
        },
        ("medallion_audit", "job_events"): {
            "job_id",
            "event_index",
            "state",
            "recorded_at",
            "reason_code",
        },
    }
    incompatible_tables = sorted(
        f"{schema}.{table}"
        for (schema, table), expected in required_columns.items()
        if not expected <= _columns(conn, schema, table)
    )
    if incompatible_tables:
        return {
            "source_available": True,
            "schema_compatible": False,
            "incompatible_tables": incompatible_tables,
            "all_observed_surfaces_replay_verified": False,
            "surface_completeness_asserted": False,
            "reason": "NATIVE_IV30_BRONZE_OR_AUDIT_SCHEMA_MISMATCH",
            "sessions": [],
        }

    surface_columns = _columns(conn, "silver", "s2_surface_variants")
    required_surface_columns = {"scope", "digest", "body", "job_id"}
    if not required_surface_columns <= surface_columns:
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_surfaces_replay_verified": False,
            "surface_completeness_asserted": False,
            "reason": "NATIVE_IV30_SURFACE_SCHEMA_MISMATCH",
            "sessions": [],
        }

    freeze_table_present = _table_exists(conn, "silver", "rbi_session_rate_freezes")
    required_freeze_columns = {
        "session_freeze_id",
        "underlying",
        "session_id",
        "methodology_id",
        "session_frozen_at",
        "record_sha256",
        "record_bytes",
        "audit_job_id",
        "recorded_at",
    }
    freeze_schema_compatible = freeze_table_present and required_freeze_columns <= _columns(
        conn, "silver", "rbi_session_rate_freezes"
    )
    receipt_table_present = _table_exists(conn, "medallion_audit", "native_iv30_surface_migrations")
    receipt_schema_compatible = False
    if receipt_table_present:
        receipt_schema_compatible = {
            "source_silver_database_sha256",
            "source_observation_id",
            "source_surface_sha256",
            "source_job_id",
            "target_surface_sha256",
            "target_job_id",
            "status",
        } <= _columns(conn, "medallion_audit", "native_iv30_surface_migrations")

    total = conn.execute("SELECT count(*) FROM silver.s2_surface_variants").fetchone()
    total_count = int(total[0]) if total else 0
    if total_count > MAX_NATIVE_IV30_SURFACES:
        return {
            "source_available": True,
            "schema_compatible": True,
            "surface_query_bounded": False,
            "candidate_surface_count": total_count,
            "max_surface_count": MAX_NATIVE_IV30_SURFACES,
            "all_observed_surfaces_replay_verified": False,
            "surface_completeness_asserted": False,
            "reason": "NATIVE_IV30_SURFACE_QUERY_ROW_BOUND_EXCEEDED",
            "sessions": [],
        }

    rows = conn.execute(
        "SELECT scope,digest,body,job_id FROM silver.s2_surface_variants ORDER BY scope,digest"
    ).fetchall()
    session_days = {item.session_date for item in sessions}
    by_day: dict[date, dict[str, Any]] = {
        day: {
            "surface_count": 0,
            "verified_surface_count": 0,
            "failed_surface_count": 0,
            "rbi_proxy_surface_count": 0,
            "verified_rbi_freeze_count": 0,
            "failed_rbi_freeze_count": 0,
            "surface_ids": [],
            "reasons": [],
        }
        for day in sorted(session_days)
    }
    observed = 0
    verified = 0
    failed = 0
    rbi_proxy_count = 0
    verified_freezes = 0
    failed_freezes = 0
    unrelated_or_malformed = 0
    migration_receipt_failures = 0
    cutoff = as_of.astimezone(UTC)

    for scope, digest, body_value, stored_job_id in rows:
        current_report: dict[str, Any] | None = None
        try:
            if not isinstance(body_value, (bytes, bytearray)):
                raise ValueError("NATIVE_IV30_SURFACE_BODY_INVALID")
            raw = bytes(body_value)
            document = loads(raw)
            if not isinstance(document, dict):
                raise ValueError("NATIVE_IV30_SURFACE_DOCUMENT_INVALID")
            bundle_document = document.get("bundle")
            if not isinstance(bundle_document, dict):
                raise ValueError("NATIVE_IV30_SURFACE_BUNDLE_INVALID")
            evidence = bundle_document.get("evidence")
            if not isinstance(evidence, dict):
                raise ValueError("NATIVE_IV30_SURFACE_EVIDENCE_INVALID")
            premiums = evidence.get("premiums")
            policy = document.get("policy")
            if not isinstance(premiums, list) or not premiums or not isinstance(policy, dict):
                raise ValueError("NATIVE_IV30_SURFACE_SCOPE_METADATA_INVALID")
            first_premium = premiums[0]
            if not isinstance(first_premium, dict):
                raise ValueError("NATIVE_IV30_SURFACE_PREMIUM_INVALID")
            row_underlying = first_premium.get("underlying")
            as_of_text = policy.get("as_of")
            if not isinstance(as_of_text, str):
                raise ValueError("NATIVE_IV30_SURFACE_AS_OF_MISSING")
            surface_as_of = datetime.fromisoformat(as_of_text)
            if surface_as_of.tzinfo is None or surface_as_of.utcoffset() is None:
                raise ValueError("NATIVE_IV30_SURFACE_AS_OF_NOT_AWARE")
            surface_day = surface_as_of.astimezone(IST).date()
            if (
                row_underlying != underlying
                or surface_day not in session_days
                or surface_as_of.astimezone(UTC) > cutoff
            ):
                continue
            if (
                not isinstance(scope, str)
                or not isinstance(digest, str)
                or not isinstance(stored_job_id, str)
                or hashlib.sha256(raw).hexdigest() != digest
            ):
                raise ValueError("NATIVE_IV30_SURFACE_ROW_IDENTITY_INVALID")

            observed += 1
            report = by_day[surface_day]
            current_report = report
            report["surface_count"] += 1
            report["surface_ids"].append(f"{scope}:{digest}")
            session_freeze = document.get("session_freeze")
            artifacts = document.get("artifacts")
            if not isinstance(artifacts, dict):
                raise ValueError("NATIVE_IV30_SURFACE_ARTIFACTS_INVALID")
            rate_artifact = artifacts.get("rate")
            if not isinstance(rate_artifact, list) or len(rate_artifact) != 2:
                raise ValueError("NATIVE_IV30_RATE_ARTIFACT_PIN_MISSING")
            rate_raw = bytes.fromhex(rate_artifact[0])
            rate_digest = str(rate_artifact[1])
            if _sha(rate_raw) != rate_digest:
                raise ValueError("NATIVE_IV30_RATE_ARTIFACT_HASH_MISMATCH")
            rate_document = loads(rate_raw)
            if (
                not isinstance(rate_document, dict)
                or rate_document.get("kind") != "rate"
                or not isinstance(rate_document.get("data"), dict)
                or not rate_document["data"]
            ):
                raise ValueError("NATIVE_IV30_RATE_ARTIFACT_INVALID")
            rate_sources = {item.get("source") for item in rate_document["data"].values() if isinstance(item, dict)}
            uses_rbi_proxy = bool(rate_sources) and all(
                isinstance(source, str) and source.startswith("RBI_91D_TBILL_PRIMARY_AUCTION:")
                for source in rate_sources
            )
            if (
                any(
                    not isinstance(source, str) or source.startswith("RBI_91D_TBILL_PRIMARY_AUCTION:")
                    for source in rate_sources
                )
                and not uses_rbi_proxy
            ):
                raise ValueError("NATIVE_IV30_RATE_SOURCE_FAMILY_MIXED_OR_INVALID")

            # This call checks the exact Silver body, digest and successful audit job.
            retained_document, surface_job_id = native_surface_recording.read_recording_metadata_owner(
                conn,
                observation_id=str(scope),
                expected_sha256=str(digest),
            )
            if retained_document != document or surface_job_id != stored_job_id:
                raise ValueError("NATIVE_IV30_SURFACE_AUDIT_OR_BODY_PIN_MISMATCH")

            snapshots = document.get("snapshots")
            if not isinstance(snapshots, list) or not snapshots:
                raise ValueError("NATIVE_IV30_SURFACE_SNAPSHOT_PINS_MISSING")
            snapshot_underlyings: set[str] = set()
            for pin in snapshots:
                if not isinstance(pin, dict):
                    raise ValueError("NATIVE_IV30_SNAPSHOT_PIN_INVALID")
                event_source_rows = conn.execute(
                    "SELECT source FROM bronze.event_variants WHERE capture_event_id=?",
                    [pin["capture_event_id"]],
                ).fetchall()
                if len(event_source_rows) != 1:
                    raise ValueError("NATIVE_IV30_BRONZE_EVENT_MISSING_OR_AMBIGUOUS")
                if event_source_rows[0][0] == "native_option_chain_snapshot_artifact":
                    if not _table_exists(conn, "medallion_audit", "native_iv30_bronze_migrations"):
                        raise ValueError("NATIVE_IV30_BRONZE_MIGRATION_RECEIPTS_MISSING")
                    migration_columns = _columns(conn, "medallion_audit", "native_iv30_bronze_migrations")
                    if (
                        not {
                            "source_database_sha256",
                            "source_capture_event_id",
                            "source_envelope_hash",
                            "source_recording_fingerprint",
                            "source_batch_key",
                            "source_batch_fingerprint",
                            "source_first_job_id",
                            "source_recorded_at",
                            "source_ingest_sequence",
                            "source_batch_committed_at",
                            "target_batch_key",
                            "target_batch_fingerprint",
                            "target_first_job_id",
                            "migration_job_id",
                            "status",
                            "migrated_at",
                        }
                        <= migration_columns
                    ):
                        raise ValueError("NATIVE_IV30_BRONZE_MIGRATION_RECEIPT_SCHEMA_MISMATCH")
                else:
                    if not _table_exists(conn, "medallion_audit", "capture_session_receipts"):
                        raise ValueError("NATIVE_IV30_CAPTURE_SESSION_RECEIPTS_MISSING")
                    capture_columns = _columns(conn, "medallion_audit", "capture_session_receipts")
                    if (
                        not {
                            "capture_session_id",
                            "ingestion_job_id",
                            "manifest_sha256",
                            "segment_count",
                            "record_count",
                            "ingested_at",
                        }
                        <= capture_columns
                    ):
                        raise ValueError("NATIVE_IV30_CAPTURE_SESSION_RECEIPT_SCHEMA_MISMATCH")
                fingerprint, payload = read_recording_owner(
                    conn,
                    source_label=str(pin["source_label"]),
                    snapshot_id=str(pin["snapshot_id"]),
                    capture_event_id=str(pin["capture_event_id"]),
                    envelope_hash=str(pin["envelope_hash"]),
                )
                if fingerprint != pin.get("expected_recording_fingerprint"):
                    raise ValueError("NATIVE_IV30_BRONZE_RECORDING_FINGERPRINT_MISMATCH")
                snapshot_document = replay_snapshot(
                    payload,
                    expected_snapshot_id=str(pin["snapshot_id"]),
                )
                snapshot_value = snapshot_document.get("snapshot")
                snapshot_underlying = snapshot_value.get("underlying") if isinstance(snapshot_value, dict) else None
                if not isinstance(snapshot_underlying, str):
                    raise ValueError("NATIVE_IV30_BRONZE_SNAPSHOT_UNDERLYING_MISSING")
                snapshot_underlyings.add(snapshot_underlying)
            if snapshot_underlyings != {underlying}:
                raise ValueError("NATIVE_IV30_SURFACE_UNDERLYING_MISMATCH")

            # Rebuild the complete surface from the exact Bronze pins and compare bytes.
            replayed_result = native_surface_recording.replay_medallion(
                conn,
                observation_id=str(scope),
                expected_sha256=str(digest),
            )
            if (
                replayed_result != bundle_document.get("result")
                or replayed_result.get("decision_eligibility_asserted") is not False
            ):
                raise ValueError("NATIVE_IV30_SURFACE_RESULT_REPLAY_OR_AUTHORITY_MISMATCH")

            # A migration receipt is required only when the migrated-surface ledger
            # contains a row for this exact surface. Native owner-created surfaces
            # legitimately have no sidecar migration receipt.
            if receipt_table_present:
                if not receipt_schema_compatible:
                    raise ValueError("NATIVE_IV30_SURFACE_MIGRATION_RECEIPT_SCHEMA_MISMATCH")
                receipts = conn.execute(
                    """
                    SELECT source_silver_database_sha256,source_job_id,
                           target_surface_sha256,target_job_id,status
                    FROM medallion_audit.native_iv30_surface_migrations
                    WHERE source_observation_id=? AND source_surface_sha256=?
                    """,
                    [scope, digest],
                ).fetchall()
                if len(receipts) > 1:
                    migration_receipt_failures += 1
                    raise ValueError("NATIVE_IV30_SURFACE_MIGRATION_RECEIPT_AMBIGUOUS")
                if receipts:
                    source_db_sha, source_job, target_sha, target_job, status = receipts[0]
                    if (
                        not isinstance(source_db_sha, str)
                        or len(source_db_sha) != 64
                        or any(char not in "0123456789abcdef" for char in source_db_sha)
                        or not isinstance(source_job, str)
                        or target_sha != digest
                        or target_job != surface_job_id
                        or status != "MIGRATED"
                    ):
                        migration_receipt_failures += 1
                        raise ValueError("NATIVE_IV30_SURFACE_MIGRATION_RECEIPT_INVALID")

            if uses_rbi_proxy:
                rbi_proxy_count += 1
                report["rbi_proxy_surface_count"] += 1
                if not isinstance(session_freeze, dict):
                    failed_freezes += 1
                    report["failed_rbi_freeze_count"] += 1
                    raise ValueError("NATIVE_IV30_RBI_SESSION_FREEZE_NOT_PINNED")
                if not freeze_schema_compatible:
                    failed_freezes += 1
                    report["failed_rbi_freeze_count"] += 1
                    raise ValueError("NATIVE_IV30_RBI_SESSION_FREEZE_TABLE_UNAVAILABLE_OR_INCOMPATIBLE")
                freeze_session = session_freeze.get("session_id")
                if freeze_session != surface_day.isoformat():
                    failed_freezes += 1
                    report["failed_rbi_freeze_count"] += 1
                    raise ValueError("NATIVE_IV30_RBI_SESSION_FREEZE_SESSION_MISMATCH")
                try:
                    freeze = rbi_session_freeze_store.replay(
                        conn,
                        underlying=underlying,
                        session_id=str(freeze_session),
                    )
                except (ValueError, TypeError, KeyError) as exc:
                    failed_freezes += 1
                    report["failed_rbi_freeze_count"] += 1
                    raise ValueError(f"NATIVE_IV30_RBI_SESSION_FREEZE_REPLAY_FAILED:{exc}") from exc
                metadata = freeze["metadata"]
                if (
                    freeze.get("decision_eligibility_asserted") is not False
                    or metadata.get("decision_eligibility_asserted") is not False
                    or freeze.get("session_freeze_id") != session_freeze.get("session_freeze_id")
                    or freeze.get("record_sha256") != session_freeze.get("record_sha256")
                    or metadata.get("rate_artifact_sha256") != rate_digest
                    or metadata.get("rate_methodology_id") != session_freeze.get("rate_methodology_id")
                    or metadata.get("quality_status") != session_freeze.get("quality_status")
                    or not isinstance(metadata.get("session_frozen_at"), str)
                    or not isinstance(session_freeze.get("session_frozen_at"), str)
                    or datetime.fromisoformat(metadata["session_frozen_at"]).astimezone(UTC)
                    != datetime.fromisoformat(session_freeze["session_frozen_at"]).astimezone(UTC)
                    or metadata.get("source_record_id") != session_freeze.get("rbi_source_record_id")
                    or metadata.get("source_release_id") != session_freeze.get("rbi_source_release_id")
                ):
                    failed_freezes += 1
                    report["failed_rbi_freeze_count"] += 1
                    raise ValueError("NATIVE_IV30_RBI_SESSION_FREEZE_PROVENANCE_MISMATCH")
                verified_freezes += 1
                report["verified_rbi_freeze_count"] += 1
            elif session_freeze is not None:
                raise ValueError("NATIVE_IV30_NON_RBI_RATE_HAS_RBI_FREEZE_PROVENANCE")

            verified += 1
            report["verified_surface_count"] += 1
        except (
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            OverflowError,
            AttributeError,
            JSONDecodeError,
        ) as exc:
            failed += 1
            if current_report is not None:
                current_report["failed_surface_count"] += 1
                current_report["reasons"].append(str(exc)[:180])
            else:
                unrelated_or_malformed += 1

    for report in by_day.values():
        report["surface_ids"] = sorted(report["surface_ids"])
        report["reasons"] = sorted(set(report["reasons"]))
        report["all_observed_surfaces_replay_verified"] = (
            report["surface_count"] > 0
            and report["failed_surface_count"] == 0
            and report["verified_surface_count"] == report["surface_count"]
        )
    sessions_without_surfaces = [day.isoformat() for day, report in by_day.items() if report["surface_count"] == 0]
    all_verified = observed > 0 and failed == 0 and verified == observed and unrelated_or_malformed == 0
    all_freezes_verified = rbi_proxy_count > 0 and failed_freezes == 0 and verified_freezes == rbi_proxy_count
    reason = (
        None
        if all_verified
        else "NATIVE_IV30_SURFACE_RECORDS_MALFORMED_OR_UNCLASSIFIED"
        if unrelated_or_malformed and observed == 0
        else "NO_NATIVE_IV30_SURFACE_OBSERVATIONS"
        if observed == 0
        else "ONE_OR_MORE_NATIVE_IV30_SURFACES_FAILED_REPLAY_OR_PROVENANCE"
    )
    return {
        "source_available": True,
        "schema_compatible": True,
        "surface_query_bounded": True,
        "candidate_surface_count": total_count,
        "observed_surface_count": observed,
        "verified_surface_count": verified,
        "failed_surface_count": failed,
        "malformed_or_unclassified_surface_count": unrelated_or_malformed,
        "all_observed_surfaces_replay_verified": all_verified,
        "surface_completeness_asserted": False,
        "sessions_without_surfaces": sessions_without_surfaces,
        "missing_sessions_are_diagnostic_only": True,
        "rbi_session_freeze_table_present": freeze_table_present,
        "rbi_session_freeze_schema_compatible": freeze_schema_compatible,
        "rbi_proxy_surface_count": rbi_proxy_count,
        "verified_rbi_session_freeze_count": verified_freezes,
        "failed_rbi_session_freeze_count": failed_freezes,
        "all_observed_rbi_proxy_freezes_verified": all_freezes_verified,
        "surface_migration_receipt_table_present": receipt_table_present,
        "surface_migration_receipt_schema_compatible": (receipt_schema_compatible if receipt_table_present else None),
        "surface_migration_receipt_failure_count": migration_receipt_failures,
        "validation_scope": {
            "exact_silver_surface_body_digest_and_audit_job": True,
            "exact_unified_bronze_snapshot_replay": True,
            "bronze_recording_fingerprint_match": True,
            "surface_result_recomputed_from_pinned_bronze": True,
            "migrated_surface_receipt_checked_when_present": True,
            "migrated_bronze_receipt_checked_by_existing_bronze_reader": True,
            "rbi_session_freeze_record_and_audit_replayed": freeze_schema_compatible,
            "decision_eligibility_asserted": False,
        },
        "reason": reason,
        "sessions": [
            {
                "session": day.isoformat(),
                "surface_count": item["surface_count"],
                "verified_surface_count": item["verified_surface_count"],
                "failed_surface_count": item["failed_surface_count"],
                "rbi_proxy_surface_count": item["rbi_proxy_surface_count"],
                "verified_rbi_freeze_count": item["verified_rbi_freeze_count"],
                "failed_rbi_freeze_count": item["failed_rbi_freeze_count"],
                "all_observed_surfaces_replay_verified": item["all_observed_surfaces_replay_verified"],
                "surface_ids": item["surface_ids"],
                "reasons": item["reasons"],
            }
            for day, item in by_day.items()
        ],
    }


def _verify_india_vix_file_source(conn: Any, *, rows: list[dict[str, Any]], file_sha256: str) -> None:
    """Verify the pinned VIX file bytes and each selected Bronze/Silver source row."""
    required = {
        ("silver", "india_vix_eod_history"),
        ("bronze", "event_variants"),
        ("bronze", "input_artifacts"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
    }
    missing = [f"{s}.{t}" for s, t in required if not _table_exists(conn, s, t)]
    if missing:
        raise ValueError("INDIA_VIX_SOURCE_TABLES_MISSING:" + ",".join(missing))
    columns = _columns(conn, "silver", "india_vix_eod_history")
    if (
        not {
            "trade_date",
            "source_file_sha256",
            "normalize_job_id",
            "decision_eligibility_asserted",
        }
        <= columns
    ):
        raise ValueError("INDIA_VIX_SILVER_SCHEMA_MISMATCH")
    artifacts = conn.execute(
        "SELECT artifact_bytes,first_job_id FROM bronze.input_artifacts WHERE artifact_hash=?",
        [file_sha256],
    ).fetchall()
    if len(artifacts) != 1:
        raise ValueError("INDIA_VIX_SOURCE_ARTIFACT_MISSING_OR_AMBIGUOUS")
    raw = bytes(artifacts[0][0])
    if _sha(raw) != file_sha256:
        raise ValueError("INDIA_VIX_SOURCE_ARTIFACT_HASH_MISMATCH")
    parsed = {date.fromisoformat(str(row["trade_date"])): row for row in medallion_india_vix_history.parse_csv(raw)}

    def job_ok(job_id: str, command: str) -> bool:
        job = conn.execute("SELECT command_name FROM medallion_audit.jobs WHERE job_id=?", [job_id]).fetchall()
        states = conn.execute(
            "SELECT state FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index",
            [job_id],
        ).fetchall()
        return len(job) == 1 and job[0][0] == command and bool(states) and states[-1][0] == "SUCCEEDED"

    if not job_ok(str(artifacts[0][1]), medallion_india_vix_history.CAPTURE_COMMAND):
        raise ValueError("INDIA_VIX_ARTIFACT_CAPTURE_AUDIT_INVALID")
    for row in rows:
        session = row["trade_date"]
        source_row = parsed.get(session)
        if (
            source_row is None
            or row["source_file_sha256"] != file_sha256
            or row["close"] != float(source_row["close"])
            or row["quality_state"] != source_row["quality_state"]
        ):
            raise ValueError("INDIA_VIX_SILVER_SOURCE_ROW_MISMATCH")
        events = conn.execute(
            """
            SELECT source,capture_session_id,source_record_id,payload_format,
                   origin_kind,first_job_id,envelope_hash,payload_hash,payload
            FROM bronze.event_variants WHERE capture_event_id=?
            """,
            [row["capture_event_id"]],
        ).fetchall()
        if len(events) != 1:
            raise ValueError("INDIA_VIX_BRONZE_EVENT_MISSING_OR_AMBIGUOUS")
        (
            source,
            capture_session,
            source_record,
            payload_format,
            origin,
            capture_job,
            envelope,
            payload_hash,
            raw_payload,
        ) = events[0]
        payload = bytes(raw_payload)
        expected_payload = medallion_india_vix_history._json(
            {
                "version": medallion_india_vix_history.VERSION,
                "source_file_sha256": file_sha256,
                "row": source_row,
            }
        )
        if (
            source != medallion_india_vix_history.SOURCE
            or capture_session != "india-vix-csv:" + file_sha256
            or source_record != session.isoformat()
            or payload_format != medallion_india_vix_history.FORMAT
            or origin != "historical_import"
            or envelope != row["envelope_hash"]
            or payload_hash != row["payload_hash"]
            or _sha(payload) != payload_hash
            or payload != expected_payload
            or not job_ok(str(capture_job), medallion_india_vix_history.CAPTURE_COMMAND)
        ):
            raise ValueError("INDIA_VIX_BRONZE_SOURCE_REPLAY_MISMATCH")
        silver = conn.execute(
            """
            SELECT normalize_job_id,decision_eligibility_asserted
            FROM silver.india_vix_eod_history
            WHERE trade_date=? AND source_file_sha256=?
            """,
            [session, file_sha256],
        ).fetchall()
        if len(silver) != 1 or silver[0][1] is not False:
            raise ValueError("INDIA_VIX_SILVER_ROW_AUTHORITY_OR_IDENTITY_INVALID")
        if not job_ok(str(silver[0][0]), medallion_india_vix_history.NORMALIZE_COMMAND):
            raise ValueError("INDIA_VIX_NORMALIZATION_AUDIT_INVALID")


def _institutional_regime_source_replay(
    conn: Any,
    *,
    underlying: str,
    build_id: str,
    calendar: NSETradingCalendar,
    vix_verified_cache: set[tuple[str, tuple[date, ...]]],
) -> dict[str, Any]:
    """Replay one immutable regime Gold build and its four source-family pins."""
    stored = medallion_regime_gold.read(conn, build_id=build_id)
    if medallion_regime_gold.replay(conn, build_id=build_id).get("status") != "REPLAYED":
        raise ValueError("INSTITUTIONAL_REGIME_GOLD_REPLAY_FAILED")
    payload = stored["payload"]
    pins, inputs = payload.get("source_pins"), payload.get("classifier_inputs")
    if not isinstance(pins, dict) or not isinstance(inputs, dict) or set(pins) != medallion_regime_gold.PIN_KEYS:
        raise ValueError("INSTITUTIONAL_REGIME_SOURCE_DOCUMENT_INVALID")
    cutoff = datetime.fromisoformat(str(inputs["as_of"]))
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError("INSTITUTIONAL_REGIME_AS_OF_NOT_AWARE")
    cutoff = cutoff.astimezone(UTC)

    surface, rr25_rows = medallion_regime_assembler._surface_records(conn, underlying=underlying, as_of=cutoff)
    result = surface["result"]
    bars, daily_manifest = medallion_regime_assembler._daily_bars(
        conn, underlying=underlying, as_of=cutoff, calendar=calendar
    )
    previous_close, latest_close = medallion_regime_assembler._price_diagnostics(bars)
    vix_rows = list(medallion_india_vix_history.read_eod_history(conn, as_of=cutoff))[-121:]
    if len(vix_rows) != 121:
        raise ValueError("INSUFFICIENT_INDIA_VIX_HISTORY_FOR_REGIME_BUILD")
    file_hashes = {str(row["source_file_sha256"]) for row in vix_rows}
    if len(file_hashes) != 1:
        raise ValueError("INDIA_VIX_REGIME_HISTORY_SPANS_MULTIPLE_SOURCE_FILES")
    vix_hash = next(iter(file_hashes))
    cache_key = (vix_hash, tuple(row["trade_date"] for row in vix_rows))
    if cache_key not in vix_verified_cache:
        _verify_india_vix_file_source(conn, rows=vix_rows, file_sha256=vix_hash)
        vix_verified_cache.add(cache_key)

    rr25_history = tuple(
        DailyValue(date.fromisoformat(str(row["session"])), float(row["rr25"]), "surface_rr25") for row in rr25_rows
    )
    expected_inputs = medallion_regime_gold._plain(
        {
            "as_of": cutoff,
            "surface_time": surface["surface_time"],
            "iv30": float(result["iv30"]["iv"]),
            "iv90": float(result["iv90"]["iv"]),
            "iv30_source": "internal_cm",
            "eod_iv_close": DailyValue(vix_rows[-1]["trade_date"], float(vix_rows[-1]["close"]), "india_vix_eod"),
            "eod_iv_history": tuple(
                DailyValue(row["trade_date"], float(row["close"]), "india_vix_eod") for row in vix_rows[:-1]
            ),
            "rr25": float(result["rr25"]),
            "rr25_source": "surface_rr25",
            "rr25_history": rr25_history,
            "previous_close": previous_close,
            "latest_close": latest_close,
        }
    )
    expected_pins = {
        "native_surface_recording": surface["sha256"],
        "india_vix_history_file": vix_hash,
        "daily_candle_manifest": daily_manifest,
        "rr25_history_manifest": medallion_regime_assembler._sha(rr25_rows),
    }
    if _canonical(expected_pins) != _canonical(pins):
        raise ValueError("INSTITUTIONAL_REGIME_SOURCE_PIN_REPLAY_MISMATCH")
    if _canonical(expected_inputs) != _canonical(inputs):
        raise ValueError("INSTITUTIONAL_REGIME_CLASSIFIER_INPUT_SOURCE_REPLAY_MISMATCH")
    return {
        "gold_replay_verified": True,
        "source_pins_verified": True,
        "native_surface_recording_sha256": surface["sha256"],
        "india_vix_history_file_sha256": vix_hash,
        "daily_candle_manifest_sha256": daily_manifest,
        "rr25_history_manifest_sha256": medallion_regime_assembler._sha(rr25_rows),
        "rr25_history_session_count": len(rr25_rows),
        "india_vix_history_session_count": len(vix_rows),
        "daily_bar_session_count": len(bars),
    }


def _institutional_regime_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
    calendar: NSETradingCalendar,
) -> dict[str, Any]:
    """Verify observed regime Gold builds; absent build sessions are diagnostic only."""
    required = {
        ("gold", "institutional_regime_builds"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
        ("silver", "market_candles_1m"),
        ("silver", "india_vix_eod_history"),
        ("silver", "s2_surface_variants"),
        ("bronze", "event_variants"),
        ("bronze", "input_artifacts"),
    }
    missing = sorted(f"{schema}.{table}" for schema, table in required if not _table_exists(conn, schema, table))
    if missing:
        return {
            "source_available": False,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "missing_tables": missing,
            "reason": "INSTITUTIONAL_REGIME_GOLD_OR_SOURCE_TABLES_UNAVAILABLE",
            "sessions": [],
        }
    columns = {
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
    }
    if not columns <= _columns(conn, "gold", "institutional_regime_builds"):
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "INSTITUTIONAL_REGIME_GOLD_SCHEMA_MISMATCH",
            "sessions": [],
        }
    start_at = datetime.combine(sessions[0].session_date, time.min, tzinfo=IST).astimezone(UTC)
    end_at = datetime.combine(sessions[-1].session_date + timedelta(days=1), time.min, tzinfo=IST).astimezone(UTC)
    cutoff = as_of.astimezone(UTC)
    params = [underlying, start_at, end_at, cutoff]
    candidate = conn.execute(
        """
        SELECT count(*) FROM gold.institutional_regime_builds
        WHERE underlying=? AND market_as_of>=? AND market_as_of<? AND published_at<=?
        """,
        params,
    ).fetchone()
    count = int(candidate[0]) if candidate else 0
    if count > MAX_INSTITUTIONAL_REGIME_BUILDS:
        return {
            "source_available": True,
            "schema_compatible": True,
            "build_query_bounded": False,
            "candidate_build_count": count,
            "max_build_count": MAX_INSTITUTIONAL_REGIME_BUILDS,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "INSTITUTIONAL_REGIME_BUILD_QUERY_ROW_BOUND_EXCEEDED",
            "sessions": [],
        }
    rows = conn.execute(
        """
        SELECT build_id,market_as_of,as_of,knowledge_cutoff,published_at,
               publication_asserted,decision_eligibility_asserted
        FROM gold.institutional_regime_builds
        WHERE underlying=? AND market_as_of>=? AND market_as_of<? AND published_at<=?
        ORDER BY market_as_of,build_id
        """,
        params,
    ).fetchall()
    by_day: dict[date, dict[str, Any]] = {
        item.session_date: {
            "build_count": 0,
            "verified_build_count": 0,
            "failed_build_count": 0,
            "build_ids": [],
            "reasons": [],
        }
        for item in sessions
    }
    observed = verified = failed = 0
    vix_cache: set[tuple[str, tuple[date, ...]]] = set()
    for build_id, market, build_as_of, knowledge, published, publication, eligible in rows:
        if not isinstance(market, datetime) or market.tzinfo is None:
            failed += 1
            continue
        day = market.astimezone(IST).date()
        report = by_day.get(day)
        if report is None:
            observed += 1
            failed += 1
            continue
        observed += 1
        report["build_count"] += 1
        report["build_ids"].append(str(build_id))
        try:
            if (
                publication is not False
                or eligible is not False
                or not isinstance(build_as_of, datetime)
                or build_as_of.tzinfo is None
                or build_as_of.astimezone(UTC) > cutoff
                or market.astimezone(UTC) > build_as_of.astimezone(UTC)
                or not isinstance(knowledge, datetime)
                or knowledge.tzinfo is None
                or knowledge.astimezone(UTC) > cutoff
                or not isinstance(published, datetime)
                or published.tzinfo is None
                or published.astimezone(UTC) > cutoff
            ):
                raise ValueError("INSTITUTIONAL_REGIME_BUILD_POINT_IN_TIME_OR_AUTHORITY_INVALID")
            _institutional_regime_source_replay(
                conn,
                underlying=underlying,
                build_id=str(build_id),
                calendar=calendar,
                vix_verified_cache=vix_cache,
            )
            report["verified_build_count"] += 1
            verified += 1
        except Exception as exc:
            failed += 1
            report["failed_build_count"] += 1
            report["reasons"].append(f"{type(exc).__name__}:{str(exc)[:180]}")
    for report in by_day.values():
        report["build_ids"] = sorted(report["build_ids"])
        report["reasons"] = sorted(set(report["reasons"]))
    all_verified = observed > 0 and failed == 0 and verified == observed
    reason = (
        None
        if all_verified
        else (
            "NO_INSTITUTIONAL_REGIME_GOLD_BUILDS"
            if observed == 0
            else "ONE_OR_MORE_INSTITUTIONAL_REGIME_BUILDS_OR_SOURCE_PINS_FAILED_REPLAY"
        )
    )
    return {
        "source_available": True,
        "schema_compatible": True,
        "build_query_bounded": True,
        "candidate_build_count": count,
        "observed_build_count": observed,
        "verified_build_count": verified,
        "failed_build_count": failed,
        "all_observed_builds_replay_verified": all_verified,
        "source_completeness_asserted": False,
        "missing_build_sessions": [day.isoformat() for day, item in by_day.items() if not item["build_count"]],
        "missing_sessions_are_diagnostic_only": True,
        "validation_scope": {
            "immutable_gold_payload_and_audit_replayed": True,
            "classifier_recomputed_from_persisted_inputs": True,
            "native_surface_and_rr25_history_replayed": True,
            "india_vix_source_file_and_bronze_rows_replayed": True,
            "daily_candle_manifest_recomputed": True,
            "decision_eligibility_asserted": False,
        },
        "reason": reason,
        "sessions": [{"session": day.isoformat(), **item} for day, item in by_day.items()],
    }


MAX_HISTORICAL_FEATURE_GOLD_BUILDS = 5_000
MAX_HISTORICAL_FEATURE_GOLD_SOURCE_ROWS = 2_000_000
READ_ONLY_REPLAY_ACTOR = "medallion-research-preflight"
READ_ONLY_REPLAY_REVISION = "read-only-exact-replay"


def _verify_feature_gold_audit(
    conn: Any,
    *,
    job_id: str,
    command: str,
    scope_ref: str,
    manifest_sha256: str,
    published_at: datetime,
) -> None:
    """Verify the publication job and exact successful event sequence without writes."""
    job_columns = {
        "job_id",
        "command_name",
        "actor_id",
        "scope_ref",
        "code_revision",
        "config_hash",
        "parent_job_id",
        "created_at",
    }
    event_columns = {"job_id", "event_index", "state", "recorded_at", "reason_code"}
    if (
        not _table_exists(conn, "medallion_audit", "jobs")
        or not _table_exists(conn, "medallion_audit", "job_events")
        or not job_columns <= _columns(conn, "medallion_audit", "jobs")
        or not event_columns <= _columns(conn, "medallion_audit", "job_events")
    ):
        raise ValueError("FEATURE_GOLD_AUDIT_SCHEMA_UNAVAILABLE")
    jobs = conn.execute(
        """
        SELECT command_name,actor_id,scope_ref,code_revision,config_hash,parent_job_id,created_at
        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    events = conn.execute(
        """
        SELECT event_index,state,recorded_at,reason_code
        FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    if len(jobs) != 1:
        raise ValueError("FEATURE_GOLD_AUDIT_JOB_NOT_UNIQUE")
    job = jobs[0]
    if (
        job[0] != command
        or not isinstance(job[1], str)
        or not job[1]
        or job[2] != scope_ref
        or not isinstance(job[3], str)
        or not job[3]
        or job[4] != manifest_sha256
        or job[5] is not None
        or [(event[0], event[1], event[3]) for event in events]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise ValueError("FEATURE_GOLD_AUDIT_LINEAGE_MISMATCH")
    clocks = [job[6], events[0][2], events[1][2], published_at, events[2][2]]
    if any(
        not isinstance(clock, datetime) or clock.tzinfo is None or clock.utcoffset() is None for clock in clocks
    ) or clocks != sorted(clocks):
        raise ValueError("FEATURE_GOLD_AUDIT_CLOCK_INVALID")


def _verify_feature_candle_source_lineage(
    conn: Any,
    source_pins: object,
    verified_cache: set[str],
) -> int:
    """Verify pinned Silver normalization jobs, caching immutable successful job IDs."""
    if not isinstance(source_pins, list):
        raise ValueError("FEATURE_GOLD_SOURCE_PINS_INVALID")
    job_ids: set[str] = set()
    for pin in source_pins:
        if not isinstance(pin, list) or len(pin) != 11 or any(not isinstance(value, str) for value in pin):
            raise ValueError("FEATURE_GOLD_SOURCE_PIN_ROW_INVALID")
        job_ids.add(pin[10])
    if not job_ids:
        raise ValueError("FEATURE_GOLD_SOURCE_PINS_EMPTY")
    pending = sorted(job_ids - verified_cache)
    verified: set[str] = set()
    for offset in range(0, len(pending), 500):
        batch = pending[offset : offset + 500]
        placeholders = ",".join("?" for _ in batch)
        rows = conn.execute(
            f"""
            SELECT normalization.job_id
            FROM medallion_audit.jobs normalization
            WHERE normalization.job_id IN ({placeholders})
              AND normalization.command_name=?
              AND (
                SELECT event.state FROM medallion_audit.job_events event
                WHERE event.job_id=normalization.job_id
                ORDER BY event.event_index DESC LIMIT 1
              )='SUCCEEDED'
              AND EXISTS (
                SELECT 1 FROM medallion_audit.jobs ingestion
                WHERE ingestion.job_id=normalization.parent_job_id
                  AND ingestion.command_name=?
                  AND (
                    SELECT event.state FROM medallion_audit.job_events event
                    WHERE event.job_id=ingestion.job_id
                    ORDER BY event.event_index DESC LIMIT 1
                  )='SUCCEEDED'
              )
            """,
            [*batch, NORMALIZE_COMMAND, INGEST_COMMAND],
        ).fetchall()
        verified.update(str(row[0]) for row in rows)
    if verified != set(pending):
        raise ValueError("FEATURE_GOLD_SOURCE_INGEST_NORMALIZATION_LINEAGE_INVALID")
    verified_cache.update(verified)
    return len(job_ids)


def _historical_feature_gold_coverage(
    conn: Any,
    *,
    family: str,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
    instrument_token: int | None,
    calendar: NSETradingCalendar,
) -> dict[str, Any]:
    """Replay observed spot, MTF or HAR-RV Gold builds against exact Silver inputs."""
    specs: dict[str, dict[str, Any]] = {
        "spot_features": {
            "table": "spot_feature_builds",
            "required": {
                "build_id",
                "version",
                "symbol",
                "instrument_token",
                "session_date",
                "market_as_of",
                "as_of",
                "evaluated_at",
                "source_manifest_sha256",
                "source_pins",
                "payload",
                "payload_sha256",
                "source_row_count",
                "daily_session_count",
                "job_id",
                "published_at",
                "decision_eligibility_asserted",
            },
            "command": medallion_spot_features_gold.COMMAND,
            "read": medallion_spot_features_gold.read_spot_features_gold,
            "replay": medallion_spot_features_gold.replay_spot_features_gold,
        },
        "multi_timeframe": {
            "table": "multi_timeframe_builds",
            "required": {
                "build_id",
                "version",
                "symbol",
                "instrument_token",
                "timeframes",
                "market_as_of",
                "as_of",
                "knowledge_cutoff",
                "evaluated_at",
                "source_manifest_sha256",
                "source_pins",
                "payload",
                "payload_sha256",
                "source_row_count",
                "job_id",
                "published_at",
                "decision_eligibility_asserted",
            },
            "command": medallion_multi_timeframe_gold.COMMAND,
            "read": medallion_multi_timeframe_gold.read_multi_timeframe_gold,
            "replay": medallion_multi_timeframe_gold.replay_multi_timeframe_gold,
        },
        "har_rv": {
            "table": "har_rv_builds_v2",
            "required": {
                "build_id",
                "version",
                "symbol",
                "instrument_token",
                "market_as_of",
                "as_of",
                "knowledge_cutoff",
                "evaluated_at",
                "source_manifest_sha256",
                "source_pins",
                "payload",
                "payload_sha256",
                "source_row_count",
                "daily_observation_count",
                "complete_session_count",
                "job_id",
                "published_at",
                "decision_eligibility_asserted",
            },
            "command": medallion_har_rv_gold.COMMAND,
            "read": medallion_har_rv_gold.read_har_rv_gold,
            "replay": medallion_har_rv_gold.replay_har_rv_gold,
        },
    }
    if family not in specs:
        raise ValueError("UNSUPPORTED_HISTORICAL_FEATURE_GOLD_FAMILY")
    spec = specs[family]
    table = str(spec["table"])
    if not _table_exists(conn, "gold", table):
        return {
            "source_available": False,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_TABLE_NOT_PRESENT",
            "missing_tables": [f"gold.{table}"],
            "sessions": [],
        }
    columns = _columns(conn, "gold", table)
    if not set(spec["required"]) <= columns:
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_TABLE_SCHEMA_MISMATCH",
            "sessions": [],
        }
    if not _table_exists(conn, "silver", "market_candles_1m"):
        return {
            "source_available": False,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "SILVER_MARKET_CANDLES_1M_NOT_PRESENT",
            "missing_tables": ["silver.market_candles_1m"],
            "sessions": [],
        }
    required_silver = {
        "source_observation_id",
        "revision_id",
        "payload_hash",
        "capture_event_id",
        "envelope_hash",
        "capture_session_id",
        "source_record_id",
        "candle_ts",
        "received_at",
        "recorded_at",
        "job_id",
        "source_payload",
        "symbol",
        "instrument_token",
        "interval",
        "source",
        "origin_kind",
        "publication_asserted",
        "decision_eligibility_asserted",
        "open",
        "high",
        "low",
        "close",
        "volume",
    }
    if not required_silver <= _columns(conn, "silver", "market_candles_1m"):
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "SILVER_MARKET_CANDLES_1M_SCHEMA_MISMATCH",
            "sessions": [],
        }
    if not (_table_exists(conn, "medallion_audit", "jobs") and _table_exists(conn, "medallion_audit", "job_events")):
        return {
            "source_available": True,
            "schema_compatible": True,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_AUDIT_TABLES_NOT_PRESENT",
            "sessions": [],
        }

    audit_job_columns = {
        "job_id",
        "command_name",
        "actor_id",
        "scope_ref",
        "code_revision",
        "config_hash",
        "parent_job_id",
        "created_at",
    }
    audit_event_columns = {"job_id", "event_index", "state", "recorded_at", "reason_code"}
    if not audit_job_columns <= _columns(conn, "medallion_audit", "jobs") or not audit_event_columns <= _columns(
        conn, "medallion_audit", "job_events"
    ):
        return {
            "source_available": True,
            "schema_compatible": False,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_AUDIT_SCHEMA_MISMATCH",
            "sessions": [],
        }

    start_at = datetime.combine(sessions[0].session_date, time.min, tzinfo=IST).astimezone(UTC)
    end_at = datetime.combine(sessions[-1].session_date + timedelta(days=1), time.min, tzinfo=IST).astimezone(UTC)
    cutoff = as_of.astimezone(UTC)
    base_where = "symbol=? AND market_as_of>=? AND market_as_of<? AND published_at<=?"
    base_params: list[object] = [underlying, start_at, end_at, cutoff]
    token_rows = conn.execute(
        f'SELECT DISTINCT instrument_token FROM "gold"."{table}" WHERE {base_where} ORDER BY instrument_token',
        base_params,
    ).fetchall()
    tokens = [int(row[0]) for row in token_rows]
    if instrument_token is None and len(tokens) > 1:
        return {
            "source_available": True,
            "schema_compatible": True,
            "instrument_tokens": tokens,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "INSTRUMENT_TOKEN_AMBIGUOUS_SUPPLY_EXPLICIT_TOKEN",
            "sessions": [],
        }
    selected_token = instrument_token if instrument_token is not None else (tokens[0] if tokens else None)
    if selected_token is not None:
        base_where += " AND instrument_token=?"
        base_params.append(selected_token)
    count_row = conn.execute(
        f'SELECT count(*),coalesce(sum(source_row_count),0) FROM "gold"."{table}" WHERE {base_where}',
        base_params,
    ).fetchone()
    candidate_count = int(count_row[0]) if count_row else 0
    candidate_source_rows = int(count_row[1]) if count_row else 0
    if candidate_source_rows > MAX_HISTORICAL_FEATURE_GOLD_SOURCE_ROWS:
        return {
            "source_available": True,
            "schema_compatible": True,
            "build_query_bounded": False,
            "candidate_build_count": candidate_count,
            "candidate_source_row_count": candidate_source_rows,
            "max_source_row_count": MAX_HISTORICAL_FEATURE_GOLD_SOURCE_ROWS,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_SOURCE_ROW_BUDGET_EXCEEDED",
            "sessions": [],
        }
    if candidate_count > MAX_HISTORICAL_FEATURE_GOLD_BUILDS:
        return {
            "source_available": True,
            "schema_compatible": True,
            "build_query_bounded": False,
            "candidate_build_count": candidate_count,
            "max_build_count": MAX_HISTORICAL_FEATURE_GOLD_BUILDS,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_BUILD_QUERY_ROW_BOUND_EXCEEDED",
            "sessions": [],
        }
    select_columns = [
        "build_id",
        "market_as_of",
        "as_of",
        "evaluated_at",
        "source_manifest_sha256",
        "job_id",
        "published_at",
        "decision_eligibility_asserted",
    ]
    if family != "spot_features":
        select_columns.insert(3, "knowledge_cutoff")
    if family == "multi_timeframe":
        select_columns.append("timeframes")
    rows = conn.execute(
        f'SELECT {",".join(select_columns)} FROM "gold"."{table}" '
        f"WHERE {base_where} ORDER BY market_as_of,build_id LIMIT ?",
        [*base_params, MAX_HISTORICAL_FEATURE_GOLD_BUILDS + 1],
    ).fetchall()
    if len(rows) > MAX_HISTORICAL_FEATURE_GOLD_BUILDS:
        return {
            "source_available": True,
            "schema_compatible": True,
            "build_query_bounded": False,
            "candidate_build_count": candidate_count,
            "all_observed_builds_replay_verified": False,
            "source_completeness_asserted": False,
            "reason": "FEATURE_GOLD_BUILD_QUERY_ROW_BOUND_EXCEEDED",
            "sessions": [],
        }

    by_day: dict[date, dict[str, Any]] = {
        item.session_date: {
            "build_count": 0,
            "verified_build_count": 0,
            "failed_build_count": 0,
            "build_ids": [],
            "reasons": [],
        }
        for item in sessions
    }
    observed = verified = failed = out_of_scope = 0
    verified_source_job_cache: set[str] = set()
    read_fn = spec["read"]
    replay_fn = spec["replay"]
    for row in rows:
        if family == "spot_features":
            build_id, market, build_as_of, evaluated = row[:4]
            manifest, job_id, published, eligible = row[4:8]
            knowledge = build_as_of
            timeframe_key = None
        else:
            build_id, market, build_as_of, knowledge, evaluated = row[:5]
            manifest, job_id, published, eligible = row[5:9]
            timeframe_key = row[9] if family == "multi_timeframe" else None
        if not isinstance(market, datetime) or market.tzinfo is None or market.utcoffset() is None:
            failed += 1
            continue
        day = market.astimezone(IST).date()
        report = by_day.get(day)
        if report is None:
            continue
        observed += 1
        report["build_count"] += 1
        report["build_ids"].append(str(build_id))
        try:
            if (
                eligible is not False
                or not isinstance(build_as_of, datetime)
                or build_as_of.tzinfo is None
                or build_as_of.utcoffset() is None
                or build_as_of.astimezone(UTC) > cutoff
                or market.astimezone(UTC) > build_as_of.astimezone(UTC)
                or not isinstance(evaluated, datetime)
                or evaluated.tzinfo is None
                or evaluated.utcoffset() is None
                or evaluated.astimezone(UTC) < build_as_of.astimezone(UTC)
                or not isinstance(published, datetime)
                or published.tzinfo is None
                or published.utcoffset() is None
                or published.astimezone(UTC) > cutoff
                or published.astimezone(UTC) < evaluated.astimezone(UTC)
                or not isinstance(manifest, str)
                or len(manifest) != 64
                or not isinstance(job_id, str)
                or not job_id
            ):
                raise ValueError("FEATURE_GOLD_POINT_IN_TIME_OR_AUTHORITY_INVALID")
            if family != "spot_features" and (
                not isinstance(knowledge, datetime)
                or knowledge.tzinfo is None
                or knowledge.utcoffset() is None
                or knowledge.astimezone(UTC) > cutoff
                or knowledge.astimezone(UTC) > build_as_of.astimezone(UTC)
            ):
                raise ValueError("FEATURE_GOLD_KNOWLEDGE_CUTOFF_INVALID")
            stored = read_fn(conn, build_id=str(build_id))
            if (
                stored.get("build_id") != build_id
                or stored.get("job_id") != job_id
                or stored.get("source_manifest_sha256") != manifest
                or stored.get("decision_eligibility_asserted") is not False
                or stored.get("market_as_of") != market
                or stored.get("as_of") != build_as_of
                or stored.get("evaluated_at") != evaluated
            ):
                raise ValueError("FEATURE_GOLD_IMMUTABLE_RECORD_MISMATCH")
            if family != "spot_features" and stored.get("knowledge_cutoff") != knowledge:
                raise ValueError("FEATURE_GOLD_KNOWLEDGE_CUTOFF_RECORD_MISMATCH")
            if len(stored.get("source_pins", [])) != stored.get("source_row_count"):
                raise ValueError("FEATURE_GOLD_SOURCE_PIN_COUNT_MISMATCH")
            _verify_feature_candle_source_lineage(conn, stored.get("source_pins"), verified_source_job_cache)
            if family == "multi_timeframe":
                if not isinstance(timeframe_key, str) or not timeframe_key:
                    raise ValueError("MULTI_TIMEFRAME_BUILD_SCOPE_INVALID")
                scope_ref = f"NSE:{underlying}:{timeframe_key}:{market.astimezone(UTC).isoformat()}"
            elif family == "spot_features":
                scope_ref = f"NSE:{underlying}:{day.isoformat()}"
            else:
                scope_ref = f"NSE:{underlying}:{market.astimezone(UTC).isoformat()}"
            _verify_feature_gold_audit(
                conn,
                job_id=job_id,
                command=str(spec["command"]),
                scope_ref=scope_ref,
                manifest_sha256=manifest,
                published_at=published,
            )
            replay = replay_fn(
                conn,
                build_id=str(build_id),
                calendar=calendar,
                actor_id=READ_ONLY_REPLAY_ACTOR,
                code_revision=READ_ONLY_REPLAY_REVISION,
            )
            if (
                replay.get("status") != "REPLAYED"
                or replay.get("build_id") != build_id
                or replay.get("payload_sha256") != stored.get("payload_sha256")
                or replay.get("source_manifest_sha256") != manifest
                or replay.get("decision_eligibility_asserted") is not False
            ):
                raise ValueError("FEATURE_GOLD_EXACT_SOURCE_REPLAY_MISMATCH")
            report["verified_build_count"] += 1
            verified += 1
        except Exception as exc:
            failed += 1
            report["failed_build_count"] += 1
            report["reasons"].append(f"{type(exc).__name__}:{str(exc)[:180]}")
    for item in by_day.values():
        item["build_ids"] = sorted(item["build_ids"])
        item["reasons"] = sorted(set(item["reasons"]))
    all_verified = observed > 0 and failed == 0 and verified == observed
    reason = (
        None
        if all_verified
        else (
            f"NO_{family.upper()}_GOLD_BUILDS"
            if candidate_count == 0
            else f"ONE_OR_MORE_{family.upper()}_GOLD_BUILDS_FAILED_EXACT_REPLAY"
        )
    )
    return {
        "source_available": True,
        "schema_compatible": True,
        "build_query_bounded": True,
        "candidate_build_count": candidate_count,
        "candidate_source_row_count": candidate_source_rows,
        "verified_source_job_count": len(verified_source_job_cache),
        "observed_build_count": observed,
        "verified_build_count": verified,
        "failed_build_count": failed,
        "out_of_scope_build_count": out_of_scope,
        "all_observed_builds_replay_verified": all_verified,
        "source_completeness_asserted": False,
        "instrument_token": selected_token,
        "instrument_tokens": tokens,
        "missing_build_sessions": [day.isoformat() for day, item in by_day.items() if not item["build_count"]],
        "missing_sessions_are_diagnostic_only": True,
        "validation_scope": {
            "immutable_gold_payload_and_manifest_verified": True,
            "publication_audit_job_and_event_lineage_verified": True,
            "exact_silver_source_payload_and_revision_replay": True,
            "source_projection_and_session_grid_recomputed": True,
            "family_calculation_recomputed": True,
            "decision_eligibility_asserted": False,
        },
        "reason": reason,
        "sessions": [{"session": day.isoformat(), **item} for day, item in by_day.items()],
    }


def _historical_spot_features_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
    instrument_token: int | None,
    calendar: NSETradingCalendar,
) -> dict[str, Any]:
    return _historical_feature_gold_coverage(
        conn,
        family="spot_features",
        underlying=underlying,
        sessions=sessions,
        as_of=as_of,
        instrument_token=instrument_token,
        calendar=calendar,
    )


def _historical_multi_timeframe_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
    instrument_token: int | None,
    calendar: NSETradingCalendar,
) -> dict[str, Any]:
    return _historical_feature_gold_coverage(
        conn,
        family="multi_timeframe",
        underlying=underlying,
        sessions=sessions,
        as_of=as_of,
        instrument_token=instrument_token,
        calendar=calendar,
    )


def _historical_har_rv_coverage(
    conn: Any,
    *,
    underlying: str,
    sessions: list[Any],
    as_of: datetime,
    instrument_token: int | None,
    calendar: NSETradingCalendar,
) -> dict[str, Any]:
    return _historical_feature_gold_coverage(
        conn,
        family="har_rv",
        underlying=underlying,
        sessions=sessions,
        as_of=as_of,
        instrument_token=instrument_token,
        calendar=calendar,
    )


def _research_gate_audit(
    *,
    strategy_profile: dict[str, Any],
    experiment_definition: dict[str, Any],
    candle_coverage: dict[str, Any],
    decision_store: dict[str, Any],
    backtest_artifacts: dict[str, Any],
    cost_schedule_audit: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Describe research gates not established by historical source replay.

    Diagnostic only: no sample thresholds are introduced and no artifacts
    outside the supplied Medallion connection are inspected or written.
    """
    session_rows = candle_coverage.get("sessions", [])
    complete_sessions = [
        row
        for row in session_rows
        if isinstance(row, dict) and row.get("complete") is True and isinstance(row.get("session"), str)
    ]
    segments: list[dict[str, Any]] = []
    session_date_segments: list[list[date]] = []
    current: list[str] = []
    current_dates: list[date] = []
    for row in session_rows:
        if isinstance(row, dict) and row.get("complete") is True and isinstance(row.get("session"), str):
            try:
                session_date = date.fromisoformat(row["session"])
            except ValueError:
                session_date = None
            if session_date is not None:
                current.append(row["session"])
                current_dates.append(session_date)
                continue
        if current:
            segments.append(
                {
                    "first_session": current[0],
                    "last_session": current[-1],
                    "session_count": len(current),
                }
            )
            session_date_segments.append(current_dates)
            current = []
            current_dates = []
    if current:
        segments.append(
            {
                "first_session": current[0],
                "last_session": current[-1],
                "session_count": len(current),
            }
        )
        session_date_segments.append(current_dates)

    strategy_approved = strategy_profile.get("immutable_strategy_approval_verified") is True
    experiment_approved = experiment_definition.get("immutable_definition_verified") is True
    definition_identity_verified = experiment_definition.get("definition_identity_verified") is True
    definition = experiment_definition.get("definition")
    fold_config: dict[str, Any] | None = None
    fold_method = None
    if definition_identity_verified and isinstance(definition, dict):
        fold_method = definition.get("folds")
        nested_config = definition.get("fold_configuration")
        fold_config = nested_config if isinstance(nested_config, dict) else definition
    if not definition_identity_verified:
        oos_feasibility = {
            "assessment": "not_assessed",
            "fold_geometry_assessed": False,
            "reason": "EXACT_EXPERIMENT_DEFINITION_IDENTITY_NOT_VERIFIED",
            "minimum_history_or_sample_threshold_inferred": False,
            "backtest_executed": False,
        }
    elif fold_method not in {"expanding", "EXPANDING_WINDOW_CHRONOLOGICAL_WALK_FORWARD"}:
        oos_feasibility = {
            "assessment": "not_assessed",
            "fold_geometry_assessed": False,
            "reason": "EXPERIMENT_FOLD_METHOD_MISSING_OR_UNSUPPORTED",
            "minimum_history_or_sample_threshold_inferred": False,
            "backtest_executed": False,
        }
    else:
        train_sessions = (
            fold_config.get("minimum_train_sessions", fold_config.get("train_sessions"))
            if fold_config is not None
            else None
        )
        oos_feasibility = assess_oos_fold_feasibility(
            session_date_segments,
            minimum_train_sessions=train_sessions,
            test_sessions=fold_config.get("test_sessions") if fold_config is not None else None,
            step_sessions=fold_config.get("step_sessions") if fold_config is not None else None,
        )
    oos_feasibility.update(
        {
            "experiment_definition_identity_verified": definition_identity_verified,
            "experiment_definition_approved": experiment_approved,
            "experiment_fold_method": fold_method,
        }
    )
    cost_audit = cost_schedule_audit or {
        "assessment": "not_supplied",
        "effective_dated_schedule_verified": False,
        "instrument_applicability_verified": False,
        "reason": "COST_SCHEDULE_NOT_SUPPLIED",
        "actual_net_pnl_available": False,
    }
    return {
        "strategy_governance": {
            "configured_profile_found": strategy_profile.get("profile_found") is True,
            "configured_profile_enabled": strategy_profile.get("enabled") is True,
            "underlying_applicable": strategy_profile.get("underlying_applicable") is True,
            "immutable_approval_verified": strategy_approved,
            "strategy_version_id": strategy_profile.get("strategy_version_id"),
            "approval_record": strategy_profile.get("approval_record"),
            "assessment": "verified" if strategy_approved else "not_verified",
            "reason": strategy_profile.get("approval_reason", "IMMUTABLE_STRATEGY_APPROVAL_NOT_VERIFIED"),
        },
        "experiment_governance": {
            "immutable_definition_verified": experiment_approved,
            "experiment_version_id": experiment_definition.get("experiment_version_id"),
            "strategy_version_id": experiment_definition.get("strategy_version_id"),
            "approval_record": experiment_definition.get("approval_record"),
            "assessment": "verified" if experiment_approved else "not_verified",
            "reason": experiment_definition.get("reason", "IMMUTABLE_EXPERIMENT_DEFINITION_NOT_VERIFIED"),
        },
        "oos_feasibility": {
            **oos_feasibility,
            "complete_canonical_sessions_observed": len(complete_sessions),
            "complete_session_segments": segments,
        },
        "transaction_cost_model": {
            "assessment": (
                "run_schedule_verified"
                if cost_audit.get("assessment") == "verified"
                else "run_schedule_partial"
                if cost_audit.get("assessment") == "partial"
                else "run_schedule_failed"
                if cost_audit.get("assessment") == "failed"
                else "source_contract_audit_only"
            ),
            "effective_dated_schedule_verified": cost_audit.get("effective_dated_schedule_verified") is True,
            "instrument_applicability_verified": cost_audit.get("instrument_applicability_verified") is True,
            "run_schedule_audit": cost_audit,
            "modern_backtest_engine": {
                "slippage_pct_default": 0.0005,
                "run_slippage_value_pinned": False,
                "slippage_default_is_not_a_run_specific_assertion": True,
                "slippage_applied_to": "entry_leg_prices_only",
                "exit_price_basis": "quote_mid_or_ltp_without_explicit_exit_slippage",
                "brokerage_or_exchange_fees_in_pnl": False,
            },
            "legacy_iron_condor_backtester": {
                "slippage_per_leg_default": 0.50,
                "brokerage_per_lot_default": 20.0,
                "brokerage_formula": "brokerage_per_lot * lot_size * contracts",
                "schedule_is_effective_dated": False,
            },
            "missing_costs_defaulted_to_zero": False,
            "reason": (
                None
                if cost_audit.get("assessment") == "verified"
                else cost_audit.get("reason")
                or "EXISTING_BACKTESTERS_USE_STATIC_OR_RUN_LEVEL_ASSUMPTIONS; "
                "NO_EFFECTIVE_DATED_GOVERNED_COST_SCHEDULE_IS_VERIFIED"
            ),
        },
        "decision_file_evidence": {
            "assessment": (
                "verified"
                if decision_store.get("assessment") == "verified" and backtest_artifacts.get("assessment") == "verified"
                else "partial_or_failed"
            ),
            "decision_store": decision_store,
            "backtest_artifacts": backtest_artifacts,
            "decision_store_and_artifacts_are_separately_scoped": True,
        },
        "research_execution_permitted": False,
        "backtest_execution_attempted": False,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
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
    decision_conn: Any | None = None,
    backtest_artifact_dir: Path | None = None,
    experiment_artifact: dict[str, Any] | None = None,
    cost_schedule_path: Path | None = None,
) -> dict[str, Any]:
    """Inspect source, configuration and existing artifacts without mutation."""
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

    strategy_config_document: dict[str, Any] | None = None
    try:
        profile = settings.get_strategy_profile(strategy_id)
        document = profile.model_dump(mode="json")
        strategy_config_document = document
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

    if profile_report.get("profile_found") is True and strategy_config_document is not None:
        strategy_artifact = medallion_evidence_registry.normalize_strategy_version(
            strategy_id, strategy_config_document
        )
        try:
            strategy_approval = medallion_evidence_registry.verify_research_approval(
                conn,
                artifact_type="STRATEGY_VERSION",
                artifact_id=strategy_artifact["strategy_version_id"],
            )
        except medallion_evidence_registry.EvidenceRegistryRejected as exc:
            strategy_approval = {
                "verified": False,
                "reason": str(exc),
                "artifact_id": strategy_artifact["strategy_version_id"],
            }
        profile_report.update(
            strategy_version_id=strategy_artifact["strategy_version_id"],
            immutable_strategy_approval_verified=strategy_approval.get("verified") is True,
            approval_reason=strategy_approval.get("reason"),
            approval_record=strategy_approval,
        )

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
    native_iv30 = _native_iv30_coverage(
        conn,
        underlying=underlying,
        sessions=sessions,
        as_of=cutoff,
    )
    institutional_regime = _institutional_regime_coverage(
        conn, underlying=underlying, sessions=sessions, as_of=cutoff, calendar=calendar
    )
    spot_features = _historical_spot_features_coverage(
        conn,
        underlying=underlying,
        sessions=sessions,
        as_of=cutoff,
        instrument_token=instrument_token,
        calendar=calendar,
    )
    multi_timeframe = _historical_multi_timeframe_coverage(
        conn,
        underlying=underlying,
        sessions=sessions,
        as_of=cutoff,
        instrument_token=instrument_token,
        calendar=calendar,
    )
    har_rv = _historical_har_rv_coverage(
        conn,
        underlying=underlying,
        sessions=sessions,
        as_of=cutoff,
        instrument_token=instrument_token,
        calendar=calendar,
    )
    experiment_definition: dict[str, Any] = {
        "immutable_definition_verified": False,
        "reason": "NO_EXPERIMENT_DEFINITION_SUPPLIED",
    }
    if experiment_artifact is not None:
        try:
            normalized_experiment = medallion_evidence_registry.normalize_experiment_definition(
                str(experiment_artifact.get("experiment_id", "")),
                strategy_version_id=str(experiment_artifact.get("strategy_version_id", "")),
                definition=experiment_artifact.get("definition"),
            )
            if normalized_experiment["strategy_version_id"] != profile_report.get("strategy_version_id"):
                experiment_definition["reason"] = "EXPERIMENT_STRATEGY_VERSION_MISMATCH"
            else:
                experiment_definition.update(
                    definition_identity_verified=True,
                    definition=normalized_experiment["definition"],
                )
                experiment_approval = medallion_evidence_registry.verify_research_approval(
                    conn,
                    artifact_type="EXPERIMENT_DEFINITION",
                    artifact_id=normalized_experiment["experiment_version_id"],
                )
                experiment_definition.update(
                    immutable_definition_verified=experiment_approval.get("verified") is True,
                    experiment_id=normalized_experiment["experiment_id"],
                    experiment_version_id=normalized_experiment["experiment_version_id"],
                    strategy_version_id=normalized_experiment["strategy_version_id"],
                    approval_record=experiment_approval,
                    reason=experiment_approval.get("reason"),
                )
        except (medallion_evidence_registry.EvidenceRegistryRejected, TypeError, ValueError) as exc:
            experiment_definition["reason"] = str(exc)[:240]
    decision_store_audit = audit_decision_store(decision_conn)
    backtest_artifact_audit = audit_backtest_artifacts(backtest_artifact_dir)
    if backtest_artifact_audit.get("assessment") == "verified":
        cost_schedule_audit = audit_backtest_cost_schedule(backtest_artifact_dir, cost_schedule_path)
    else:
        cost_schedule_audit = {
            "assessment": "not_assessed" if cost_schedule_path is not None else "not_supplied",
            "effective_dated_schedule_verified": False,
            "instrument_applicability_verified": False,
            "reason": (
                "BACKTEST_ARTIFACT_AUDIT_NOT_VERIFIED"
                if cost_schedule_path is not None
                else "COST_SCHEDULE_NOT_SUPPLIED"
            ),
            "actual_net_pnl_available": False,
        }
    gate_audit = _research_gate_audit(
        strategy_profile=profile_report,
        experiment_definition=experiment_definition,
        candle_coverage=candles,
        decision_store=decision_store_audit,
        backtest_artifacts=backtest_artifact_audit,
        cost_schedule_audit=cost_schedule_audit,
    )
    oos_audit = gate_audit["oos_feasibility"]
    cost_audit = gate_audit["transaction_cost_model"]
    reasons = [
        "GOLD_BUILD_COUNTS_ARE_OBSERVATIONS_NOT_HISTORICAL_COMPLETENESS_PROOF",
    ]
    if oos_audit.get("assessment") != "assessed":
        reasons.append("OOS_FEASIBILITY_NOT_ASSESSED")
    elif oos_audit.get("fold_geometry_supported") is not True:
        reasons.append("OOS_FOLD_GEOMETRY_UNSUPPORTED_BY_COMPLETE_CANONICAL_SESSIONS")
    if cost_audit.get("effective_dated_schedule_verified") is not True:
        reasons.append("TRANSACTION_COST_SCHEDULE_NOT_VERIFIED_FOR_ALL_TRADES")
    if not profile_report.get("immutable_strategy_approval_verified", False):
        reasons.append("IMMUTABLE_STRATEGY_APPROVAL_NOT_VERIFIED")
    if not experiment_definition.get("immutable_definition_verified", False):
        reasons.append("IMMUTABLE_EXPERIMENT_DEFINITION_NOT_VERIFIED")
    if decision_store_audit.get("assessment") != "verified":
        reasons.append("DECISIONS_STORE_RECEIPT_OR_SCHEMA_AUDIT_NOT_VERIFIED")
    if backtest_artifact_audit.get("assessment") != "verified":
        reasons.append("BACKTEST_RUN_ARTIFACT_AUDIT_NOT_VERIFIED")
    if gate_audit["decision_file_evidence"].get("assessment") != "verified":
        reasons.append("DECISION_FILE_EVIDENCE_NOT_VERIFIED")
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
    if not native_iv30.get("all_observed_surfaces_replay_verified", False):
        reasons.append(str(native_iv30.get("reason") or "NATIVE_IV30_HISTORY_NOT_VERIFIED"))
    if native_iv30.get("rbi_proxy_surface_count", 0) and not native_iv30.get(
        "all_observed_rbi_proxy_freezes_verified", False
    ):
        reasons.append("NATIVE_IV30_RBI_SESSION_FREEZE_PROVENANCE_NOT_VERIFIED")
    if not institutional_regime.get("all_observed_builds_replay_verified", False):
        reasons.append(str(institutional_regime.get("reason") or "INSTITUTIONAL_REGIME_HISTORY_NOT_VERIFIED"))
    if not spot_features.get("all_observed_builds_replay_verified", False):
        reasons.append(str(spot_features.get("reason") or "SPOT_FEATURE_HISTORY_NOT_VERIFIED"))
    if not multi_timeframe.get("all_observed_builds_replay_verified", False):
        reasons.append(str(multi_timeframe.get("reason") or "MULTI_TIMEFRAME_HISTORY_NOT_VERIFIED"))
    if not har_rv.get("all_observed_builds_replay_verified", False):
        reasons.append(str(har_rv.get("reason") or "HAR_RV_HISTORY_NOT_VERIFIED"))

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
        "historical_native_iv30_coverage": native_iv30,
        "historical_institutional_regime_coverage": institutional_regime,
        "historical_spot_features_coverage": spot_features,
        "historical_multi_timeframe_coverage": multi_timeframe,
        "historical_har_rv_coverage": har_rv,
        "gold_family_build_observations": _gold_observations(
            conn,
            underlying=underlying,
            start_date=start_date,
            end_date=end_date,
        ),
        "latest_point_in_time_gold_coverage": _latest_gold_coverage(conn, underlying),
        "strategy_profile": profile_report,
        "experiment_definition": experiment_definition,
        "research_gate_audit": gate_audit,
        "decision_store_audit": decision_store_audit,
        "backtest_artifact_audit": backtest_artifact_audit,
        "cost_schedule_audit": cost_schedule_audit,
        "research_execution_permitted": False,
        "backtest_execution_attempted": False,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
        "blocking_reasons": list(dict.fromkeys(reasons)),
    }

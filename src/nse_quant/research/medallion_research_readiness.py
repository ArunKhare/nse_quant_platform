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

REPORT_VERSION = "medallion-research-preflight@1"
MAX_SESSION_COUNT = 1_000
MAX_CANDLE_ROWS = 2_000_000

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

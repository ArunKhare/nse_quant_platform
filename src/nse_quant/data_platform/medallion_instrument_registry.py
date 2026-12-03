"""Active Medallion processing scope derived from admitted Silver candle inputs.

This operational projection is not a canonical financial-contract identity
service. It includes only successfully audited historical 1m candle pairs
present in the latest completed regular NSE session.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_market_candles import initialize_market_candles_silver

VERSION = "medallion-instrument-processing-registry@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"
NORMALIZE_COMMAND = "medallion.normalize_historical_candles_1m@1"
INGEST_COMMAND = "medallion.ingest_kite_session@1"


@dataclass(frozen=True)
class ActiveInstrument:
    """A symbol/token pair admitted for current Medallion candle processing."""

    symbol: str
    instrument_token: int
    last_seen_session_date: date
    last_seen_candle_ts: datetime
    last_seen_recorded_at: datetime


def initialize_instrument_processing_registry(conn: Any) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS medallion_audit.instrument_processing_registry_schema_versions (
            version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL
        )
        """
    )
    versions = conn.execute(
        "SELECT version,definition FROM medallion_audit.instrument_processing_registry_schema_versions"
    ).fetchall()
    if versions and versions != [(1, VERSION)]:
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS medallion_audit.instrument_processing_registry (
            symbol VARCHAR NOT NULL, instrument_token BIGINT NOT NULL,
            source VARCHAR NOT NULL, origin_kind VARCHAR NOT NULL,
            last_seen_session_date DATE NOT NULL, last_seen_candle_ts TIMESTAMPTZ NOT NULL,
            last_seen_recorded_at TIMESTAMPTZ NOT NULL, active BOOLEAN NOT NULL,
            first_seen_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY(symbol,instrument_token)
        )
        """
    )
    if not versions:
        if conn.execute(
            "SELECT 1 FROM medallion_audit.instrument_processing_registry LIMIT 1"
        ).fetchone():
            raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            "INSERT INTO medallion_audit.instrument_processing_registry_schema_versions VALUES (1,?)",
            [VERSION],
        )


def _latest_completed_session(calendar: NSETradingCalendar, as_of: datetime):
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_CLOCK_MUST_BE_AWARE")
    cutoff = as_of.astimezone(UTC)
    local_day = cutoff.astimezone(IST).date()
    sessions = calendar.sessions_between(local_day - timedelta(days=60), local_day)
    completed = [item for item in sessions if item.closes_at.astimezone(UTC) <= cutoff]
    return completed[-1] if completed else None


def latest_completed_regular_session_date(
    calendar: NSETradingCalendar, as_of: datetime
) -> date | None:
    """Return the governed latest completed regular session date."""
    session = _latest_completed_session(calendar, as_of)
    return session.session_date if session is not None else None


def _deactivate_active_instruments(conn: Any) -> None:
    recorded = datetime.now(UTC)
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute(
            "UPDATE medallion_audit.instrument_processing_registry "
            "SET active=FALSE,updated_at=? WHERE active=TRUE",
            [recorded],
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def select_due_active_instruments(
    conn: Any,
    *,
    schedule: Literal["warmup", "spot_features", "multi_timeframe", "har_rv"],
    as_of: datetime,
    interval_seconds: int,
    limit: int,
    timeframe_key: str | None = None,
) -> list[ActiveInstrument]:
    """Select only a bounded due batch in SQL; never materialize all schedules."""
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_CLOCK_MUST_BE_AWARE")
    if interval_seconds <= 0 or not 1 <= limit <= 1000:
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_SCHEDULE_BOUNDS_INVALID")
    initialize_instrument_processing_registry(conn)
    if schedule == "warmup":
        table = '"analytics_warmup"."runtime_schedule"'
        join = "s.instrument_symbol=r.symbol"
        timestamp = "s.last_evaluated_at"
    elif schedule == "spot_features":
        table = "medallion_audit.spot_features_gold_schedule"
        join = "s.symbol=r.symbol AND s.instrument_token=r.instrument_token"
        timestamp = "s.last_attempt_at"
    elif schedule == "multi_timeframe":
        if not timeframe_key:
            raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_TIMEFRAME_KEY_REQUIRED")
        table = "medallion_audit.multi_timeframe_gold_schedule"
        join = "s.symbol=r.symbol AND s.instrument_token=r.instrument_token AND s.timeframe_key=?"
        timestamp = "s.last_attempt_at"
    elif schedule == "har_rv":
        table = "medallion_audit.har_rv_gold_schedule"
        join = "s.symbol=r.symbol AND s.instrument_token=r.instrument_token"
        timestamp = "s.last_attempt_at"
    else:
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_SCHEDULE_UNSUPPORTED")
    params: list[object] = []
    if schedule == "multi_timeframe":
        params.append(timeframe_key)
    params.extend([as_of.astimezone(UTC), interval_seconds, limit])
    rows = conn.execute(
        f"""
        SELECT r.symbol,r.instrument_token,r.last_seen_session_date,
               r.last_seen_candle_ts,r.last_seen_recorded_at
        FROM medallion_audit.instrument_processing_registry r
        LEFT JOIN {table} s ON {join}
        WHERE r.active=TRUE
          AND ({timestamp} IS NULL OR date_diff('second',{timestamp},?)>=?)
        ORDER BY {timestamp} ASC NULLS FIRST,r.symbol,r.instrument_token
        LIMIT ?
        """,
        params,
    ).fetchall()
    return [
        ActiveInstrument(str(row[0]),int(row[1]),row[2],row[3],row[4])
        for row in rows
    ]


def refresh_active_instrument_registry(
    conn: Any, *, calendar: NSETradingCalendar, as_of: datetime
) -> dict[str, object]:
    """Reconcile pairs from latest-session candles with successful audit lineage."""
    if not isinstance(calendar, NSETradingCalendar):
        raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_GOVERNED_CALENDAR_REQUIRED")
    initialize_instrument_processing_registry(conn)
    session = _latest_completed_session(calendar, as_of)
    if session is None:
        _deactivate_active_instruments(conn)
        return {
            "status": "BLOCKED",
            "reason": "NO_COMPLETED_REGULAR_NSE_SESSION",
            "active_count": 0,
            "decision_eligibility_asserted": False,
        }
    initialize_market_candles_silver(conn)
    cutoff = as_of.astimezone(UTC)
    rows = conn.execute(
        """
        WITH successful_normalization_jobs AS (
            SELECT normalization_job.job_id
            FROM medallion_audit.jobs normalization_job
            WHERE normalization_job.command_name=?
              AND (
                  SELECT event.state
                  FROM medallion_audit.job_events event
                  WHERE event.job_id=normalization_job.job_id
                  ORDER BY event.event_index DESC
                  LIMIT 1
              )='SUCCEEDED'
              AND EXISTS (
                  SELECT 1
                  FROM medallion_audit.jobs ingestion_job
                  WHERE ingestion_job.job_id=normalization_job.parent_job_id
                    AND ingestion_job.command_name=?
                    AND (
                        SELECT event.state
                        FROM medallion_audit.job_events event
                        WHERE event.job_id=ingestion_job.job_id
                        ORDER BY event.event_index DESC
                        LIMIT 1
                    )='SUCCEEDED'
              )
        )
        SELECT c.symbol,c.instrument_token,max(c.candle_ts),max(c.recorded_at)
        FROM "silver"."market_candles_1m" c
        WHERE c."interval"='1m'
          AND c.source=? AND c.origin_kind=?
          AND c.publication_asserted=FALSE
          AND c.decision_eligibility_asserted=FALSE
          AND c.candle_ts>=? AND c.candle_ts<? AND c.candle_ts<=?
          AND c.recorded_at<=?
          AND c.job_id IN (SELECT job_id FROM successful_normalization_jobs)
        GROUP BY c.symbol,c.instrument_token
        ORDER BY c.symbol,c.instrument_token
        """,
        [
            NORMALIZE_COMMAND, INGEST_COMMAND, SOURCE, ORIGIN_KIND,
            session.opens_at.astimezone(UTC), session.closes_at.astimezone(UTC),
            cutoff, cutoff,
        ],
    ).fetchall()
    known_symbols = {
        str(row[0]): int(row[1])
        for row in conn.execute(
            """
            SELECT symbol,instrument_token
            FROM (
                SELECT symbol,instrument_token,
                       row_number() OVER (
                           PARTITION BY symbol
                           ORDER BY last_seen_session_date DESC,updated_at DESC
                       ) AS position
                FROM medallion_audit.instrument_processing_registry
            )
            WHERE position=1
            """
        ).fetchall()
    }
    known_tokens = {
        int(row[0]): str(row[1])
        for row in conn.execute(
            """
            SELECT instrument_token,symbol
            FROM (
                SELECT instrument_token,symbol,
                       row_number() OVER (
                           PARTITION BY instrument_token
                           ORDER BY last_seen_session_date DESC,updated_at DESC
                       ) AS position
                FROM medallion_audit.instrument_processing_registry
            )
            WHERE position=1
            """
        ).fetchall()
    }
    instruments: list[ActiveInstrument] = []
    symbols: set[str] = set()
    tokens: set[int] = set()
    for symbol, token, candle_ts, recorded_at in rows:
        if (
            not isinstance(symbol, str) or not symbol or symbol != symbol.strip()
            or symbol != symbol.upper() or any(ch.isspace() for ch in symbol)
            or type(token) is not int or token <= 0
            or not isinstance(candle_ts, datetime) or candle_ts.tzinfo is None
            or not isinstance(recorded_at, datetime) or recorded_at.tzinfo is None
        ):
            _deactivate_active_instruments(conn)
            return {
                "status": "BLOCKED", "reason": "ADMITTED_CANDLE_INSTRUMENT_IDENTITY_INVALID",
                "session_date": session.session_date.isoformat(), "active_count": 0,
                "decision_eligibility_asserted": False,
            }
        if (
            (symbol in known_symbols and known_symbols[symbol] != token)
            or (token in known_tokens and known_tokens[token] != symbol)
        ):
            _deactivate_active_instruments(conn)
            return {
                "status": "BLOCKED", "reason": "INSTRUMENT_TOKEN_REMAP_REQUIRES_REVIEW",
                "session_date": session.session_date.isoformat(), "active_count": 0,
                "decision_eligibility_asserted": False,
            }
        if symbol in symbols or token in tokens:
            _deactivate_active_instruments(conn)
            return {
                "status": "BLOCKED", "reason": "ADMITTED_CANDLE_INSTRUMENT_IDENTITY_AMBIGUOUS",
                "session_date": session.session_date.isoformat(), "active_count": 0,
                "decision_eligibility_asserted": False,
            }
        symbols.add(symbol)
        tokens.add(token)
        instruments.append(
            ActiveInstrument(
                symbol, token, session.session_date,
                candle_ts.astimezone(UTC), recorded_at.astimezone(UTC),
            )
        )

    recorded = datetime.now(UTC)
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute(
            "UPDATE medallion_audit.instrument_processing_registry "
            "SET active=FALSE,updated_at=? WHERE active=TRUE",
            [recorded],
        )
        for item in instruments:
            conn.execute(
                """
                INSERT INTO medallion_audit.instrument_processing_registry
                    (symbol,instrument_token,source,origin_kind,last_seen_session_date,
                     last_seen_candle_ts,last_seen_recorded_at,active,first_seen_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(symbol,instrument_token) DO UPDATE SET
                    source=excluded.source,origin_kind=excluded.origin_kind,
                    last_seen_session_date=excluded.last_seen_session_date,
                    last_seen_candle_ts=excluded.last_seen_candle_ts,
                    last_seen_recorded_at=excluded.last_seen_recorded_at,
                    active=TRUE,updated_at=excluded.updated_at
                """,
                [
                    item.symbol,item.instrument_token,SOURCE,ORIGIN_KIND,
                    item.last_seen_session_date,item.last_seen_candle_ts,
                    item.last_seen_recorded_at,True,recorded,recorded,
                ],
            )
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    return {
        "status": "RECONCILED", "session_date": session.session_date.isoformat(),
        "active_count": len(instruments), "decision_eligibility_asserted": False,
    }


def read_active_instruments(conn: Any, *, symbols: tuple[str, ...] | None = None) -> list[ActiveInstrument]:
    """Read active pairs, optionally restricted to enabled strategy underlyings."""
    initialize_instrument_processing_registry(conn)
    params: list[object] = []
    where = "active=TRUE"
    if symbols is not None:
        if not symbols:
            return []
        if len(set(symbols)) != len(symbols):
            raise ValueError("INSTRUMENT_PROCESSING_REGISTRY_SYMBOL_SCOPE_DUPLICATE")
        where += " AND symbol IN (" + ",".join("?" for _ in symbols) + ")"
        params.extend(symbols)
    rows = conn.execute(
        f"""
        SELECT symbol,instrument_token,last_seen_session_date,last_seen_candle_ts,last_seen_recorded_at
        FROM medallion_audit.instrument_processing_registry
        WHERE {where} ORDER BY symbol,instrument_token
        """,
        params,
    ).fetchall()
    return [
        ActiveInstrument(str(r[0]),int(r[1]),r[2],r[3],r[4])
        for r in rows
    ]

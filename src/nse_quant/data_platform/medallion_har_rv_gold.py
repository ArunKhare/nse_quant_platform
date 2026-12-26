"""Native, point-in-time daily RV and HAR-RV Gold from canonical Silver candles.

Daily realized variance is recomputed from complete NSE sessions. The HAR
forecast reuses the governed research kernel; legacy captured RV snapshots are
not inputs and remain provenance-only evidence.
"""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, timedelta
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_hash_bytes,
    loads,
)
from nse_quant.data_platform.json_codec import (
    sha256_hex as _sha,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp
from nse_quant.research.har_realized_volatility import (
    CALIBRATION_MINIMUM_SAMPLES,
    HAR_MONTH_DAYS,
    HAR_RV_CALIBRATION_VERSION,
    HAR_RV_FORECAST_SESSIONS,
    HAR_RV_HORIZON_DAYS,
    HAR_RV_MEASURE,
    HAR_RV_METHOD,
    HAR_RV_VERSION,
    HAR_TRAINING_WINDOW,
    build_daily_rv_observations,
    calibrate_har_rv_forecast_errors,
    forecast_har_rv_30d,
)

VERSION = "medallion-har-rv-gold@2"
COMMAND = "medallion.publish_har_rv_gold@2"
SCHEMA_VERSIONS_TABLE = "har_rv_schema_versions_v2"
BUILDS_TABLE = "har_rv_builds_v2"
MINIMUM_DAILY_OBSERVATIONS = (
    HAR_TRAINING_WINDOW + HAR_MONTH_DAYS + CALIBRATION_MINIMUM_SAMPLES + HAR_RV_FORECAST_SESSIONS - 1
)
SESSION_COUNT = MINIMUM_DAILY_OBSERVATIONS + 1
LOOKBACK_CALENDAR_DAYS = 550
SOURCE_ROW_LIMIT = 250_000


class HARRVGoldRejected(ValueError):
    """Native daily RV/HAR-RV Gold cannot be built or replayed."""


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _aware(value: object, field: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise HARRVGoldRejected(f"HAR_RV_{field}_INVALID")
    return value


def _finite(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise HARRVGoldRejected("HAR_RV_SOURCE_NUMBER_INVALID")
    result = float(value)
    if not math.isfinite(result):
        raise HARRVGoldRejected("HAR_RV_SOURCE_NUMBER_NONFINITE")
    return result


def _expected_minutes(session: Any) -> tuple[datetime, ...]:
    opened = session.opens_at.astimezone(UTC)
    closed = session.closes_at.astimezone(UTC)
    seconds = (closed - opened).total_seconds()
    if seconds <= 0 or seconds % 60:
        raise HARRVGoldRejected("HAR_RV_SESSION_GRID_INVALID")
    return tuple(opened + timedelta(minutes=index) for index in range(int(seconds // 60)))


def initialize_har_rv_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."har_rv_schema_versions_v2" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "gold"."har_rv_schema_versions_v2"').fetchall()
    if versions and versions != [(2, VERSION)]:
        raise HARRVGoldRejected("HAR_RV_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."har_rv_builds_v2" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            source_manifest_sha256 VARCHAR NOT NULL,
            source_pins BLOB NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            source_row_count BIGINT NOT NULL,
            daily_observation_count BIGINT NOT NULL,
            complete_session_count BIGINT NOT NULL,
            job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE
        )
        """
    )
    expected = (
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
    )
    actual = tuple(str(row[1]) for row in conn.execute("PRAGMA table_info('gold.har_rv_builds_v2')").fetchall())
    if actual != expected:
        raise HARRVGoldRejected("HAR_RV_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."har_rv_builds_v2" LIMIT 1').fetchone():
            raise HARRVGoldRejected("HAR_RV_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute('INSERT INTO "gold"."har_rv_schema_versions_v2" VALUES (2, ?)', [VERSION])


def publish_har_rv_gold(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    as_of: datetime,
    evaluated_at: datetime,
    calendar: NSETradingCalendar,
    actor_id: str,
    code_revision: str,
    _persist: bool = True,
) -> dict[str, object]:
    """Publish exact-as-of daily RV observations and the existing HAR-RV forecast."""
    if not isinstance(symbol, str) or not symbol or symbol != symbol.strip() or symbol != symbol.upper():
        raise HARRVGoldRejected("HAR_RV_SYMBOL_INVALID")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise HARRVGoldRejected("HAR_RV_INSTRUMENT_TOKEN_INVALID")
    cutoff = _aware(as_of, "AS_OF").astimezone(UTC)
    evaluated = _aware(evaluated_at, "EVALUATED_AT").astimezone(UTC)
    if evaluated < cutoff:
        raise HARRVGoldRejected("HAR_RV_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise HARRVGoldRejected("HAR_RV_GOVERNED_CALENDAR_REQUIRED")
    if (
        not isinstance(actor_id, str)
        or not actor_id.strip()
        or not isinstance(code_revision, str)
        or not code_revision.strip()
    ):
        raise HARRVGoldRejected("HAR_RV_AUDIT_IDENTITY_REQUIRED")

    if _persist:
        initialize_har_rv_gold(conn)
    local_day = cutoff.astimezone(IST).date()
    candidates = calendar.sessions_between(
        local_day - timedelta(days=LOOKBACK_CALENDAR_DAYS),
        local_day,
        include_special=False,
    )
    completed = [session for session in candidates if session.closes_at.astimezone(UTC) < cutoff]
    sessions = tuple(completed[-SESSION_COUNT:])
    if len(sessions) != SESSION_COUNT:
        return {
            "status": "WARMING",
            "reason": "HAR_RV_COMPLETE_SESSION_HISTORY_INSUFFICIENT",
            "complete_sessions": len(sessions),
            "required_sessions": SESSION_COUNT,
            "decision_eligibility_asserted": False,
        }

    first_open = sessions[0].opens_at.astimezone(UTC)
    last_close = sessions[-1].closes_at.astimezone(UTC)
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, payload_hash, capture_event_id,
               envelope_hash, capture_session_id, source_record_id, candle_ts,
               received_at, recorded_at, job_id, source_payload,
               open, high, low, close, volume
        FROM "silver"."market_candles_1m"
        WHERE symbol = ? AND instrument_token = ? AND "interval" = '1m'
          AND source = 'kite_rest_historical' AND origin_kind = 'historical_import'
          AND publication_asserted = FALSE AND decision_eligibility_asserted = FALSE
          AND candle_ts >= ? AND candle_ts < ?
          AND candle_ts < (? - INTERVAL '1 minute') AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts, source_observation_id
        LIMIT ?
        """,
        [symbol, instrument_token, first_open, last_close, cutoff, cutoff, SOURCE_ROW_LIMIT + 1],
    ).fetchall()
    if len(rows) > SOURCE_ROW_LIMIT:
        raise HARRVGoldRejected("HAR_RV_SOURCE_ROW_BOUND_EXCEEDED")

    by_day: dict[date, dict[datetime, tuple[float, float]]] = {}
    lineage_by_day: dict[date, list[tuple[str, ...]]] = {}
    candle_rows: list[tuple[datetime, float, float]] = []
    for (
        source_id,
        revision_id,
        payload_hash,
        event_id,
        envelope_hash,
        capture_session_id,
        source_record_id,
        candle_ts,
        received_at,
        recorded_at,
        source_job_id,
        source_payload,
        opened,
        high,
        low,
        close,
        volume,
    ) in rows:
        if (
            not isinstance(source_id, str)
            or len(source_id) != 64
            or not isinstance(revision_id, str)
            or len(revision_id) != 64
            or not isinstance(payload_hash, str)
            or len(payload_hash) != 64
            or not isinstance(event_id, str)
            or len(event_id) != 64
            or not isinstance(envelope_hash, str)
            or len(envelope_hash) != 64
            or not isinstance(capture_session_id, str)
            or not capture_session_id
            or not isinstance(source_record_id, str)
            or not source_record_id
            or not isinstance(source_job_id, str)
            or not source_job_id
            or not isinstance(candle_ts, datetime)
            or candle_ts.tzinfo is None
            or not isinstance(received_at, datetime)
            or received_at.tzinfo is None
            or not isinstance(recorded_at, datetime)
            or recorded_at.tzinfo is None
            or type(volume) is not int
            or volume < 0
            or not isinstance(source_payload, (bytes, bytearray))
            or _sha(bytes(source_payload)) != payload_hash
        ):
            raise HARRVGoldRejected("HAR_RV_SOURCE_LINEAGE_INVALID")
        instant = candle_ts.astimezone(UTC)
        if (
            received_at.astimezone(UTC) > cutoff
            or recorded_at.astimezone(UTC) > cutoff
            or received_at.astimezone(UTC) > recorded_at.astimezone(UTC)
            or instant >= cutoff - timedelta(minutes=1)
        ):
            raise HARRVGoldRejected("HAR_RV_SOURCE_AVAILABILITY_INVALID")
        try:
            source_document = loads(bytes(source_payload))
        except (UnicodeDecodeError, JSONDecodeError) as exc:
            raise HARRVGoldRejected("HAR_RV_SOURCE_PAYLOAD_INVALID") from exc
        open_value, high_value, low_value, close_value = (_finite(opened), _finite(high), _finite(low), _finite(close))
        source_timestamp = (
            normalize_kite_rest_timestamp(source_document.get("date"), field="date")
            if isinstance(source_document, dict)
            else None
        )
        if (
            not isinstance(source_document, dict)
            or source_timestamp is None
            or source_timestamp.astimezone(UTC) != instant
            or source_document.get("symbol") != symbol
            or source_document.get("instrument_token") != instrument_token
            or source_document.get("interval") != "1m"
            or _finite(source_document.get("open")) != open_value
            or _finite(source_document.get("high")) != high_value
            or _finite(source_document.get("low")) != low_value
            or _finite(source_document.get("close")) != close_value
            or source_document.get("volume") != volume
            or min(open_value, high_value, low_value, close_value) <= 0
            or high_value < max(open_value, close_value, low_value)
            or low_value > min(open_value, close_value, high_value)
        ):
            raise HARRVGoldRejected("HAR_RV_SOURCE_PROJECTION_MISMATCH")
        day = instant.astimezone(IST).date()
        by_day.setdefault(day, {})[instant] = (open_value, close_value)
        lineage_by_day.setdefault(day, []).append(
            (
                source_id,
                revision_id,
                payload_hash,
                event_id,
                envelope_hash,
                capture_session_id,
                source_record_id,
                instant.isoformat(),
                received_at.astimezone(UTC).isoformat(),
                recorded_at.astimezone(UTC).isoformat(),
                source_job_id,
            )
        )
        candle_rows.append((instant, open_value, close_value))

    incomplete: list[str] = []
    source_pins: list[tuple[str, ...]] = []
    valid_dates: set[date] = set()
    for session in sessions:
        expected = _expected_minutes(session)
        day_rows = by_day.get(session.session_date, {})
        day_lineage = lineage_by_day.get(session.session_date, [])
        if len(day_rows) != len(expected) or len(day_lineage) != len(expected) or set(day_rows) != set(expected):
            incomplete.append(session.session_date.isoformat())
            continue
        valid_dates.add(session.session_date)
        source_pins.extend(sorted(day_lineage))
    if incomplete:
        return {
            "status": "INCOMPLETE_SOURCE_COVERAGE",
            "incomplete_sessions": incomplete,
            "expected_sessions": SESSION_COUNT,
            "complete_sessions": len(valid_dates),
            "decision_eligibility_asserted": False,
        }

    complete_candles = [row for row in candle_rows if row[0].astimezone(IST).date() in valid_dates]
    daily = build_daily_rv_observations(complete_candles, calendar=calendar, as_of=cutoff)
    expected_daily = SESSION_COUNT - 1
    if len(daily) != expected_daily or len(daily) < MINIMUM_DAILY_OBSERVATIONS:
        return {
            "status": "INCOMPLETE_DAILY_RV_HISTORY",
            "daily_observations": len(daily),
            "required_daily_observations": MINIMUM_DAILY_OBSERVATIONS,
            "decision_eligibility_asserted": False,
        }

    forecast, forecast_details = forecast_har_rv_30d([item.realized_variance for item in daily])
    if forecast is None or not math.isfinite(forecast) or forecast <= 0:
        return {
            "status": "HAR_MODEL_UNAVAILABLE",
            "forecast_details": forecast_details,
            "decision_eligibility_asserted": False,
        }
    for value in forecast_details.values():
        if isinstance(value, float) and not math.isfinite(value):
            raise HARRVGoldRejected("HAR_RV_FORECAST_NONFINITE")
    calibration_details = calibrate_har_rv_forecast_errors([item.realized_variance for item in daily])
    if (
        calibration_details.get("version") != HAR_RV_CALIBRATION_VERSION
        or calibration_details.get("gate_margin_eligible") is not True
        or calibration_details.get("diagnostic_only") is not False
        or calibration_details.get("samples", 0) < CALIBRATION_MINIMUM_SAMPLES
        or not isinstance(calibration_details.get("absolute_error_p90"), (int, float))
        or isinstance(calibration_details.get("absolute_error_p90"), bool)
        or not math.isfinite(float(calibration_details["absolute_error_p90"]))
        or float(calibration_details["absolute_error_p90"]) < 0.0
    ):
        return {
            "status": "HAR_CALIBRATION_UNAVAILABLE",
            "calibration_details": calibration_details,
            "decision_eligibility_asserted": False,
        }

    pin_bytes = _canonical(source_pins)
    manifest_sha = _sha(pin_bytes)
    knowledge_cutoff = max(datetime.fromisoformat(pin[9]) for pin in source_pins)
    market_as_of = sessions[-1].closes_at.astimezone(UTC)
    daily_payload = [
        {
            "session_date": item.session_date.isoformat(),
            "overnight_return": item.overnight_return,
            "intraday_variance": item.intraday_variance,
            "realized_variance": item.realized_variance,
            "source_minute_rows": item.source_minute_rows,
            "first_minute_ts": item.first_minute_ts.astimezone(UTC).isoformat(),
            "last_minute_ts": item.last_minute_ts.astimezone(UTC).isoformat(),
        }
        for item in daily
    ]
    payload = _canonical(
        {
            "version": VERSION,
            "instrument": f"NSE:{symbol}",
            "instrument_token": instrument_token,
            "market_as_of": market_as_of.isoformat(),
            "knowledge_cutoff": knowledge_cutoff.isoformat(),
            "as_of": cutoff.isoformat(),
            "daily_rv": {
                "method": HAR_RV_MEASURE,
                "observations": daily_payload,
                "observation_count": len(daily_payload),
                "annualized_realized_volatility_21d": math.sqrt(
                    sum(item.realized_variance for item in daily[-21:]) / min(len(daily), 21) * 252.0
                ),
            },
            "har_rv_forecast": {
                "method": HAR_RV_METHOD,
                "version": HAR_RV_VERSION,
                "horizon_days": HAR_RV_HORIZON_DAYS,
                "forecast_annualized_volatility": forecast,
                "details": forecast_details,
                "diagnostic_only": True,
                "gate_eligible": False,
            },
            "calibration": calibration_details,
            "source": {
                "interval": "1m",
                "complete_sessions": len(sessions),
                "source_row_count": len(source_pins),
                "manifest_sha256": manifest_sha,
                "legacy_captured_rv_used": False,
            },
            "decision_eligibility_asserted": False,
        }
    )
    payload_sha = _sha(payload)
    build_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                instrument_token,
                market_as_of.isoformat(),
                cutoff.isoformat(),
                knowledge_cutoff.isoformat(),
                manifest_sha,
                payload_sha,
            ]
        )
    )
    if not _persist:
        return {
            "status": "BUILT_FOR_REPLAY",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "source_manifest_sha256": manifest_sha,
            "decision_eligibility_asserted": False,
        }
    existing = conn.execute(
        'SELECT payload_sha256, source_manifest_sha256 FROM "gold"."har_rv_builds_v2" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if existing is not None:
        if existing != (payload_sha, manifest_sha):
            raise HARRVGoldRejected("HAR_RV_IMMUTABLE_BUILD_CONFLICT")
        return {
            "status": "ALREADY_PUBLISHED",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "source_manifest_sha256": manifest_sha,
            "decision_eligibility_asserted": False,
        }
    ledger = AuditLedger(conn)
    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref=f"NSE:{symbol}:{market_as_of.isoformat()}",
        code_revision=code_revision,
        config_hash=manifest_sha,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."har_rv_builds_v2" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)',
                [
                    build_id,
                    VERSION,
                    symbol,
                    instrument_token,
                    market_as_of,
                    cutoff,
                    knowledge_cutoff,
                    evaluated,
                    manifest_sha,
                    pin_bytes,
                    payload,
                    payload_sha,
                    len(source_pins),
                    len(daily),
                    len(sessions),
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
        "source_manifest_sha256": manifest_sha,
        "market_as_of": market_as_of,
        "knowledge_cutoff": knowledge_cutoff,
        "source_row_count": len(source_pins),
        "daily_observation_count": len(daily),
        "complete_session_count": len(sessions),
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def read_har_rv_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    if not isinstance(build_id, str) or len(build_id) != 64:
        raise HARRVGoldRejected("HAR_RV_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, market_as_of, as_of,
               knowledge_cutoff, evaluated_at, source_manifest_sha256,
               source_pins, payload, payload_sha256, source_row_count,
               daily_observation_count, complete_session_count, job_id,
               published_at, decision_eligibility_asserted
        FROM "gold"."har_rv_builds_v2" WHERE build_id=?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise HARRVGoldRejected("HAR_RV_BUILD_NOT_FOUND")
    (
        version,
        symbol,
        token,
        market_as_of,
        as_of,
        knowledge_cutoff,
        evaluated_at,
        manifest,
        pins_value,
        payload_value,
        payload_sha,
        source_count,
        daily_count,
        session_count,
        job_id,
        published_at,
        eligible,
    ) = row
    pins, payload = bytes(pins_value), bytes(payload_value)
    market_clock = _aware(market_as_of, "MARKET_AS_OF")
    as_of_clock = _aware(as_of, "AS_OF")
    knowledge_clock = _aware(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    evaluation_clock = _aware(evaluated_at, "EVALUATED_AT")
    published_clock = _aware(published_at, "PUBLISHED_AT")

    audit_jobs = conn.execute(
        """
        SELECT command_name, actor_id, scope_ref, code_revision,
               config_hash, parent_job_id, created_at
        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    audit_events = conn.execute(
        """
        SELECT event_index, state, recorded_at, reason_code
        FROM medallion_audit.job_events
        WHERE job_id=? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    if len(audit_jobs) != 1:
        raise HARRVGoldRejected("HAR_RV_GOLD_AUDIT_INVALID")
    audit_job = audit_jobs[0]
    if (
        audit_job[0] != COMMAND
        or not isinstance(audit_job[1], str)
        or not audit_job[1]
        or audit_job[2] != f"NSE:{symbol}:{market_clock.astimezone(UTC).isoformat()}"
        or not isinstance(audit_job[3], str)
        or not audit_job[3]
        or audit_job[4] != manifest
        or audit_job[5] is not None
        or [(event[0], event[1], event[3]) for event in audit_events]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise HARRVGoldRejected("HAR_RV_GOLD_AUDIT_INVALID")
    audit_clocks = [audit_job[6], audit_events[0][2], audit_events[1][2], published_clock, audit_events[2][2]]
    if any(
        not isinstance(clock, datetime) or clock.tzinfo is None or clock.utcoffset() is None for clock in audit_clocks
    ) or audit_clocks != sorted(audit_clocks):
        raise HARRVGoldRejected("HAR_RV_GOLD_AUDIT_CLOCK_INVALID")
    if version != VERSION or eligible is not False or _sha(pins) != manifest or _sha(payload) != payload_sha:
        raise HARRVGoldRejected("HAR_RV_GOLD_INTEGRITY_FAILURE")
    try:
        pin_rows, document = loads(pins), loads(payload)
    except (UnicodeDecodeError, JSONDecodeError) as exc:
        raise HARRVGoldRejected("HAR_RV_GOLD_PAYLOAD_INVALID") from exc
    if (
        not isinstance(pin_rows, list)
        or len(pin_rows) != source_count
        or any(
            not isinstance(pin, list) or len(pin) != 11 or any(not isinstance(item, str) for item in pin)
            for pin in pin_rows
        )
        or _canonical(pin_rows) != pins
        or not isinstance(document, dict)
        or _canonical(document) != payload
        or document.get("version") != VERSION
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != token
        or document.get("market_as_of") != market_clock.astimezone(UTC).isoformat()
        or document.get("knowledge_cutoff") != knowledge_clock.astimezone(UTC).isoformat()
        or document.get("as_of") != as_of_clock.astimezone(UTC).isoformat()
        or knowledge_clock > as_of_clock
        or market_clock > as_of_clock
        or evaluation_clock < as_of_clock
        or published_clock < evaluation_clock
        or document.get("decision_eligibility_asserted") is not False
        or not isinstance(document.get("source"), dict)
        or not isinstance(document.get("daily_rv"), dict)
        or not isinstance(document.get("har_rv_forecast"), dict)
        or document["source"].get("manifest_sha256") != manifest
        or document["source"].get("legacy_captured_rv_used") is not False
        or document["source"].get("source_row_count") != source_count
        or document["source"].get("complete_sessions") != session_count
        or document["daily_rv"].get("method") != HAR_RV_MEASURE
        or document["daily_rv"].get("observation_count") != daily_count
        or not isinstance(document["daily_rv"].get("observations"), list)
        or len(document["daily_rv"]["observations"]) != daily_count
        or not isinstance(document["daily_rv"].get("annualized_realized_volatility_21d"), (int, float))
        or not math.isfinite(document["daily_rv"]["annualized_realized_volatility_21d"])
        or document["daily_rv"]["annualized_realized_volatility_21d"] <= 0
        or daily_count != session_count - 1
        or daily_count < MINIMUM_DAILY_OBSERVATIONS
        or session_count != SESSION_COUNT
        or document["har_rv_forecast"].get("method") != HAR_RV_METHOD
        or document["har_rv_forecast"].get("version") != HAR_RV_VERSION
        or document["har_rv_forecast"].get("horizon_days") != HAR_RV_HORIZON_DAYS
        or not isinstance(document["har_rv_forecast"].get("forecast_annualized_volatility"), (int, float))
        or not math.isfinite(document["har_rv_forecast"]["forecast_annualized_volatility"])
        or document["har_rv_forecast"]["forecast_annualized_volatility"] <= 0
        or document["har_rv_forecast"].get("gate_eligible") is not False
        or document["har_rv_forecast"].get("diagnostic_only") is not True
        or not isinstance(document.get("calibration"), dict)
        or document["calibration"].get("version") != HAR_RV_CALIBRATION_VERSION
        or document["calibration"].get("gate_margin_eligible") is not True
        or document["calibration"].get("diagnostic_only") is not False
        or type(document["calibration"].get("samples")) is not int
        or document["calibration"]["samples"] < CALIBRATION_MINIMUM_SAMPLES
        or not isinstance(document["calibration"].get("absolute_error_p90"), (int, float))
        or isinstance(document["calibration"].get("absolute_error_p90"), bool)
        or not math.isfinite(float(document["calibration"]["absolute_error_p90"]))
        or float(document["calibration"]["absolute_error_p90"]) < 0.0
    ):
        raise HARRVGoldRejected("HAR_RV_GOLD_CONTEXT_MISMATCH")
    expected_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                token,
                market_clock.astimezone(UTC).isoformat(),
                as_of_clock.astimezone(UTC).isoformat(),
                knowledge_clock.astimezone(UTC).isoformat(),
                manifest,
                payload_sha,
            ]
        )
    )
    if expected_id != build_id:
        raise HARRVGoldRejected("HAR_RV_BUILD_ID_MISMATCH")
    return {
        "build_id": build_id,
        "payload": document,
        "payload_sha256": payload_sha,
        "source_manifest_sha256": manifest,
        "source_pins": pin_rows,
        "source_row_count": source_count,
        "daily_observation_count": daily_count,
        "complete_session_count": session_count,
        "market_as_of": market_clock,
        "as_of": as_of_clock,
        "knowledge_cutoff": knowledge_clock,
        "evaluated_at": evaluation_clock,
        "published_at": published_clock,
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def replay_har_rv_gold(
    conn: Any,
    *,
    build_id: str,
    calendar: NSETradingCalendar,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    stored = read_har_rv_gold(conn, build_id=build_id)
    payload = stored["payload"]
    if not isinstance(payload, dict):
        raise HARRVGoldRejected("HAR_RV_GOLD_CONTEXT_INVALID")
    result = publish_har_rv_gold(
        conn,
        symbol=str(payload["instrument"]).removeprefix("NSE:"),
        instrument_token=int(payload["instrument_token"]),
        as_of=_aware(stored["as_of"], "AS_OF"),
        evaluated_at=_aware(stored["evaluated_at"], "EVALUATED_AT"),
        calendar=calendar,
        actor_id=actor_id,
        code_revision=code_revision,
        _persist=False,
    )
    if (
        result.get("build_id") != build_id
        or result.get("payload_sha256") != stored["payload_sha256"]
        or result.get("source_manifest_sha256") != stored["source_manifest_sha256"]
    ):
        raise HARRVGoldRejected("HAR_RV_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "source_manifest_sha256": stored["source_manifest_sha256"],
        "decision_eligibility_asserted": False,
    }

"""Native, point-in-time spot-feature Gold built only from canonical Silver 1m candles.

The builder deliberately does not read legacy feature snapshots or legacy Gold.
It admits only completed, complete NSE sessions and persists exact source pins.
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from statistics import mean, stdev
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_hash_bytes,
    loads,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp

logger = logging.getLogger(__name__)

VERSION = "medallion-spot-features-gold@2"
COMMAND = "medallion.publish_spot_features_gold@2"
REQUIRED_SESSIONS = 50
LOOKBACK_CALENDAR_DAYS = 220
SOURCE_ROW_LIMIT = 150_000

_HEX64_RE = re.compile(r"^[a-f0-9]{64}\Z")


class SpotFeaturesGoldRejected(ValueError):
    """Spot-feature Gold cannot be built or replayed from the supplied source pins."""


@dataclass(frozen=True)
class DailyBar:
    session_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int
    volume_weighted_typical_price_proxy: float | None


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return type(value) is str and _HEX64_RE.fullmatch(value) is not None


def _finite(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_NUMBER_INVALID")
    number = float(value)
    if not math.isfinite(number):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_NUMBER_NONFINITE")
    return number


def _require_aware_datetime(value: object, *, field: str) -> datetime:
    """Narrow a persisted value to an aware datetime before replay use."""
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise SpotFeaturesGoldRejected(f"SPOT_FEATURE_{field}_INVALID")
    return value


def _expected_minutes(session: Any) -> tuple[datetime, ...]:
    opened = session.opens_at.astimezone(UTC)
    closed = session.closes_at.astimezone(UTC)
    seconds = (closed - opened).total_seconds()
    if seconds <= 0 or seconds % 60:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SESSION_GRID_INVALID")
    return tuple(opened + timedelta(minutes=i) for i in range(int(seconds // 60)))


def _derive_features(bars: tuple[DailyBar, ...]) -> dict[str, object]:
    if len(bars) < REQUIRED_SESSIONS:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_HISTORY_INSUFFICIENT")
    closes = [bar.close for bar in bars]
    latest = bars[-1]
    sma20 = mean(closes[-20:])
    sma50 = mean(closes[-50:])
    returns = [closes[i] / closes[i - 1] - 1.0 for i in range(1, len(closes))]
    rv21 = stdev(returns[-21:]) * math.sqrt(252.0) if len(returns) >= 21 else None

    true_ranges = [
        max(
            bars[index].high - bars[index].low,
            abs(bars[index].high - bars[index - 1].close),
            abs(bars[index].low - bars[index - 1].close),
        )
        for index in range(1, len(bars))
    ]
    atr14: float | None = None
    if len(true_ranges) >= 14:
        atr_value = mean(true_ranges[:14])
        for true_range in true_ranges[14:]:
            atr_value = ((atr_value * 13.0) + true_range) / 14.0
        atr14 = atr_value

    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    average_gain = mean(gains[:14]) if len(gains) >= 14 else 0.0
    average_loss = mean(losses[:14]) if len(losses) >= 14 else 0.0
    for gain, loss in zip(gains[14:], losses[14:], strict=True):
        average_gain = ((average_gain * 13.0) + gain) / 14.0
        average_loss = ((average_loss * 13.0) + loss) / 14.0
    if average_loss == 0:
        rsi14 = 100.0 if average_gain > 0 else 50.0
    else:
        relative_strength = average_gain / average_loss
        rsi14 = 100.0 - (100.0 / (1.0 + relative_strength))

    ema = mean(closes[:20])
    alpha = 2.0 / 21.0
    for close in closes[20:]:
        ema = alpha * close + (1.0 - alpha) * ema

    average_volume20 = mean(bar.volume for bar in bars[-21:-1])
    values: dict[str, object] = {
        "close": latest.close,
        "sma_20": sma20,
        "sma_50": sma50,
        "ema_20": ema,
        "momentum_5": closes[-1] / closes[-6] - 1.0 if closes[-6] > 0 else None,
        "realized_volatility_21d_annualized": rv21,
        "atr_14": atr14,
        "rsi_14": rsi14,
        "daily_range_pct": (latest.high - latest.low) / latest.close if latest.close > 0 else None,
        "volume": latest.volume,
        "average_volume_20": average_volume20,
        "volume_ratio_20": latest.volume / average_volume20 if average_volume20 > 0 else None,
        "volume_weighted_typical_price_proxy": latest.volume_weighted_typical_price_proxy,
        "close_vs_sma_20_pct": latest.close / sma20 - 1.0 if sma20 > 0 else None,
        "close_vs_sma_50_pct": latest.close / sma50 - 1.0 if sma50 > 0 else None,
    }
    for value in values.values():
        if isinstance(value, float) and not math.isfinite(value):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_DERIVATION_NONFINITE")
    return values


def initialize_spot_features_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."spot_feature_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "gold"."spot_feature_schema_versions"').fetchall()
    if versions and versions != [(2, VERSION)]:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."spot_feature_builds" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            session_date DATE NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            as_of TIMESTAMPTZ NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            source_manifest_sha256 VARCHAR NOT NULL,
            source_pins BLOB NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            source_row_count BIGINT NOT NULL,
            daily_session_count BIGINT NOT NULL,
            job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE
        )
        """
    )
    expected_columns = (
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
    )
    actual_columns = tuple(
        str(row[1]) for row in conn.execute("PRAGMA table_info('gold.spot_feature_builds')").fetchall()
    )
    if actual_columns != expected_columns:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."spot_feature_builds" LIMIT 1').fetchone():
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "gold"."spot_feature_schema_versions" VALUES (2, ?)',
            [VERSION],
        )


def _verify_audit(
    conn: Any,
    *,
    job_id: str,
    symbol: str,
    session_date: date,
    manifest_sha: str,
    published_clock: datetime,
) -> None:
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
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_AUDIT_INVALID")
    audit_job = audit_jobs[0]
    if (
        audit_job[0] != COMMAND
        or not isinstance(audit_job[1], str)
        or not audit_job[1].strip()
        or audit_job[2] != f"NSE:{symbol}:{session_date.isoformat()}"
        or not isinstance(audit_job[3], str)
        or not audit_job[3].strip()
        or audit_job[4] != manifest_sha
        or audit_job[5] is not None
        or [(event[0], event[1], event[3]) for event in audit_events]
        != [(1, "PLANNED", None), (2, "RUNNING", None), (3, "SUCCEEDED", None)]
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_AUDIT_INVALID")
    audit_clocks = [
        audit_job[6],
        audit_events[0][2],
        audit_events[1][2],
        published_clock,
        audit_events[2][2],
    ]
    if any(
        not isinstance(clock, datetime) or clock.tzinfo is None or clock.utcoffset() is None for clock in audit_clocks
    ) or audit_clocks != sorted(audit_clocks):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_AUDIT_CLOCK_INVALID")


def publish_spot_features_gold(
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
    """Build one immutable latest-completed-session spot feature artifact."""
    started = time.perf_counter()
    if not isinstance(symbol, str) or not symbol or symbol != symbol.strip() or symbol != symbol.upper():
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SYMBOL_INVALID")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_INSTRUMENT_TOKEN_INVALID")
    for clock, name in ((as_of, "AS_OF"), (evaluated_at, "EVALUATED_AT")):
        if not isinstance(clock, datetime) or clock.tzinfo is None or clock.utcoffset() is None:
            raise SpotFeaturesGoldRejected(f"SPOT_FEATURE_{name}_MUST_BE_AWARE")
    cutoff = as_of.astimezone(UTC)
    evaluated = evaluated_at.astimezone(UTC)
    if evaluated < cutoff:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOVERNED_CALENDAR_REQUIRED")
    if (
        not isinstance(actor_id, str)
        or not actor_id.strip()
        or not isinstance(code_revision, str)
        or not code_revision.strip()
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_AUDIT_IDENTITY_REQUIRED")

    if _persist:
        initialize_spot_features_gold(conn)
    local_day = cutoff.astimezone(IST).date()
    sessions = calendar.sessions_between(
        local_day - timedelta(days=LOOKBACK_CALENDAR_DAYS),
        local_day,
        include_special=False,
    )
    completed = [item for item in sessions if item.closes_at.astimezone(UTC) < cutoff]
    selected = tuple(completed[-REQUIRED_SESSIONS:])
    if len(selected) != REQUIRED_SESSIONS:
        logger.info(
            "Spot-features Gold warming symbol=%s complete_sessions=%d required=%d",
            symbol,
            len(selected),
            REQUIRED_SESSIONS,
        )
        return {
            "status": "WARMING",
            "reason": "SPOT_FEATURE_COMPLETE_SESSION_HISTORY_INSUFFICIENT",
            "complete_sessions": len(selected),
            "required_sessions": REQUIRED_SESSIONS,
            "decision_eligibility_asserted": False,
        }

    first_open = selected[0].opens_at.astimezone(UTC)
    last_close = selected[-1].closes_at.astimezone(UTC)
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, payload_hash, capture_event_id,
               envelope_hash, capture_session_id, source_record_id, candle_ts,
               received_at, recorded_at, job_id, source_payload,
               open, high, low, close, volume
        FROM "silver"."market_candles_1m"
        WHERE symbol = ?
          AND instrument_token = ?
          AND "interval" = '1m'
          AND source = 'kite_rest_historical'
          AND origin_kind = 'historical_import'
          AND publication_asserted = FALSE
          AND decision_eligibility_asserted = FALSE
          AND candle_ts >= ?
          AND candle_ts < ?
          AND candle_ts < (? - INTERVAL '1 minute')
          AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id
            ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts, source_observation_id
        LIMIT ?
        """,
        [symbol, instrument_token, first_open, last_close, cutoff, cutoff, SOURCE_ROW_LIMIT + 1],
    ).fetchall()
    if len(rows) > SOURCE_ROW_LIMIT:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_ROW_BOUND_EXCEEDED")

    by_day: dict[date, dict[datetime, tuple[float, float, float, float, int]]] = {}
    lineage_by_day: dict[date, list[tuple[str, ...]]] = {}
    candle_cutoff = cutoff - timedelta(minutes=1)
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
            any(not _pin(value) for value in (source_id, revision_id, payload_hash, event_id, envelope_hash))
            or not isinstance(capture_session_id, str)
            or not capture_session_id
            or not isinstance(source_record_id, str)
            or not source_record_id
            or not isinstance(source_job_id, str)
            or not source_job_id
            or not isinstance(candle_ts, datetime)
            or candle_ts.utcoffset() is None
            or not isinstance(received_at, datetime)
            or received_at.utcoffset() is None
            or not isinstance(recorded_at, datetime)
            or recorded_at.utcoffset() is None
            or type(volume) is not int
            or volume < 0
            or not isinstance(source_payload, (bytes, bytearray))
        ):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_LINEAGE_INVALID")
        raw_payload = bytes(source_payload)
        if _sha(raw_payload) != payload_hash:
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_LINEAGE_INVALID")

        instant = candle_ts.astimezone(UTC)
        received_utc = received_at.astimezone(UTC)
        recorded_utc = recorded_at.astimezone(UTC)
        if received_utc > cutoff or recorded_utc > cutoff or received_utc > recorded_utc or instant >= candle_cutoff:
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_AVAILABILITY_INVALID")

        try:
            source_document = loads(raw_payload)
        except (UnicodeDecodeError, JSONDecodeError, ValueError) as exc:
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_PAYLOAD_INVALID") from exc

        day = instant.astimezone(IST).date()
        o, h, low_value, c = (_finite(opened), _finite(high), _finite(low), _finite(close))
        source_candle_ts = (
            normalize_kite_rest_timestamp(source_document.get("date"), field="date")
            if isinstance(source_document, dict)
            else None
        )
        if (
            not isinstance(source_document, dict)
            or source_candle_ts is None
            or source_candle_ts.astimezone(UTC) != instant
            or source_document.get("symbol") != symbol
            or source_document.get("instrument_token") != instrument_token
            or source_document.get("interval") != "1m"
            or _finite(source_document.get("open")) != o
            or _finite(source_document.get("high")) != h
            or _finite(source_document.get("low")) != low_value
            or _finite(source_document.get("close")) != c
            or source_document.get("volume") != volume
        ):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_PAYLOAD_PROJECTION_MISMATCH")
        if min(o, h, low_value, c) <= 0 or h < max(o, c, low_value) or low_value > min(c, h, o):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_OHLC_INVALID")
        by_day.setdefault(day, {})[instant] = (o, h, low_value, c, volume)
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
                received_utc.isoformat(),
                recorded_utc.isoformat(),
                source_job_id,
            )
        )

    daily_bars: list[DailyBar] = []
    source_pins: list[tuple[str, ...]] = []
    for session in selected:
        day = session.session_date
        expected = _expected_minutes(session)
        day_rows = by_day.get(day, {})
        lineage = lineage_by_day.get(day, [])
        if len(day_rows) != len(expected) or len(lineage) != len(expected) or set(day_rows) != set(expected):
            logger.warning(
                "Spot-features Gold incomplete source coverage symbol=%s session_date=%s observed=%d expected=%d",
                symbol,
                day.isoformat(),
                len(day_rows),
                len(expected),
            )
            return {
                "status": "INCOMPLETE_SOURCE_COVERAGE",
                "session_date": day.isoformat(),
                "expected_minutes": len(expected),
                "observed_minutes": len(day_rows),
                "decision_eligibility_asserted": False,
            }
        ordered = [day_rows[instant] for instant in expected]
        volume = sum(item[4] for item in ordered)
        typical_volume = sum(((item[1] + item[2] + item[3]) / 3.0) * item[4] for item in ordered)
        vwap = typical_volume / volume if volume > 0 else None
        daily_bars.append(
            DailyBar(
                session_date=day,
                open=ordered[0][0],
                high=max(item[1] for item in ordered),
                low=min(item[2] for item in ordered),
                close=ordered[-1][3],
                volume=volume,
                volume_weighted_typical_price_proxy=vwap,
            )
        )
        source_pins.extend(sorted(lineage))

    bars = tuple(daily_bars)
    features = _derive_features(bars)
    pins_bytes = _canonical(source_pins)
    manifest_sha = _sha(pins_bytes)
    knowledge_cutoff = max(datetime.fromisoformat(pin[9]).astimezone(UTC) for pin in source_pins)
    market_as_of = selected[-1].closes_at.astimezone(UTC)
    payload = _canonical(
        {
            "version": VERSION,
            "instrument": f"NSE:{symbol}",
            "instrument_token": instrument_token,
            "session_date": bars[-1].session_date.isoformat(),
            "market_as_of": market_as_of.isoformat(),
            "knowledge_cutoff": knowledge_cutoff.isoformat(),
            "features": features,
            "quality": {
                "status": "COMPLETE",
                "complete_sessions": len(bars),
                "expected_sessions": len(bars),
                "source_interval": "1m",
                "source_manifest_sha256": manifest_sha,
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
                knowledge_cutoff.isoformat(),
                manifest_sha,
                payload_sha,
            ]
        )
    )
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
    if not _persist:
        logger.debug(
            "Built spot-features Gold for replay symbol=%s build_id=%s rows=%d elapsed_ms=%.2f",
            symbol,
            build_id,
            len(source_pins),
            elapsed_ms,
        )
        return {
            "status": "BUILT_FOR_REPLAY",
            "build_id": build_id,
            "payload_sha256": payload_sha,
            "source_manifest_sha256": manifest_sha,
            "decision_eligibility_asserted": False,
        }

    existing = conn.execute(
        'SELECT payload_sha256, source_manifest_sha256 FROM "gold"."spot_feature_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if existing is not None:
        if existing != (payload_sha, manifest_sha):
            logger.error("Immutable spot-features Gold conflict symbol=%s build_id=%s", symbol, build_id)
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_IMMUTABLE_BUILD_CONFLICT")
        logger.info(
            "Spot-features Gold already published symbol=%s build_id=%s elapsed_ms=%.2f",
            symbol,
            build_id,
            elapsed_ms,
        )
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
        scope_ref=f"NSE:{symbol}:{bars[-1].session_date.isoformat()}",
        code_revision=code_revision,
        config_hash=manifest_sha,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."spot_feature_builds" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)',
                [
                    build_id,
                    VERSION,
                    symbol,
                    instrument_token,
                    bars[-1].session_date,
                    market_as_of,
                    cutoff,
                    evaluated,
                    manifest_sha,
                    pins_bytes,
                    payload,
                    payload_sha,
                    len(source_pins),
                    len(bars),
                    job_id,
                    datetime.now(UTC),
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    total_ms = round((time.perf_counter() - started) * 1000.0, 2)
    logger.info(
        "Published spot-features Gold symbol=%s build_id=%s session_date=%s rows=%d job_id=%s elapsed_ms=%.2f",
        symbol,
        build_id,
        bars[-1].session_date.isoformat(),
        len(source_pins),
        job_id,
        total_ms,
    )
    return {
        "status": "PUBLISHED",
        "build_id": build_id,
        "payload_sha256": payload_sha,
        "source_manifest_sha256": manifest_sha,
        "market_as_of": market_as_of,
        "knowledge_cutoff": knowledge_cutoff,
        "source_row_count": len(source_pins),
        "daily_session_count": len(bars),
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def read_spot_features_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    """Read and integrity-check one immutable native spot-feature Gold build."""
    if not _pin(build_id):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, session_date, market_as_of,
               as_of, evaluated_at, source_manifest_sha256, source_pins, payload, payload_sha256,
               source_row_count, daily_session_count, job_id, published_at,
               decision_eligibility_asserted
        FROM "gold"."spot_feature_builds"
        WHERE build_id = ?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_NOT_FOUND")
    (
        version,
        symbol,
        instrument_token,
        session_date,
        market_as_of,
        as_of,
        evaluated_at,
        manifest_sha,
        pins_value,
        payload_value,
        payload_sha,
        source_count,
        session_count,
        job_id,
        published_at,
        decision_eligible,
    ) = row
    pins = bytes(pins_value)
    payload = bytes(payload_value)
    market_clock = _require_aware_datetime(market_as_of, field="MARKET_AS_OF")
    as_of_clock = _require_aware_datetime(as_of, field="AS_OF")
    evaluated_clock = _require_aware_datetime(evaluated_at, field="EVALUATED_AT")
    published_clock = _require_aware_datetime(published_at, field="PUBLISHED_AT")
    if (
        version != VERSION
        or decision_eligible is not False
        or not isinstance(session_date, date)
        or not isinstance(job_id, str)
        or not job_id
        or _sha(pins) != manifest_sha
        or _sha(payload) != payload_sha
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_INTEGRITY_FAILURE")

    _verify_audit(
        conn,
        job_id=job_id,
        symbol=str(symbol),
        session_date=session_date,
        manifest_sha=manifest_sha,
        published_clock=published_clock,
    )

    try:
        pin_rows = loads(pins)
        document = loads(payload)
    except (UnicodeDecodeError, JSONDecodeError, ValueError) as exc:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_PAYLOAD_MALFORMED") from exc

    if (
        not isinstance(pin_rows, list)
        or not pin_rows
        or len(pin_rows) != source_count
        or any(
            not isinstance(pin, list) or len(pin) != 11 or any(not isinstance(item, str) for item in pin)
            for pin in pin_rows
        )
        or _canonical(pin_rows) != pins
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_CONTEXT_MISMATCH")

    try:
        knowledge_cutoff = max(
            _require_aware_datetime(datetime.fromisoformat(pin[9]), field="KNOWLEDGE_CUTOFF").astimezone(UTC)
            for pin in pin_rows
        )
    except ValueError as exc:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_CONTEXT_MISMATCH") from exc

    market_utc = market_clock.astimezone(UTC)
    as_of_utc = as_of_clock.astimezone(UTC)
    evaluated_utc = evaluated_clock.astimezone(UTC)
    quality = document.get("quality") if isinstance(document, dict) else None
    if (
        not isinstance(document, dict)
        or _canonical(document) != payload
        or document.get("version") != VERSION
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != instrument_token
        or document.get("session_date") != session_date.isoformat()
        or document.get("market_as_of") != market_utc.isoformat()
        or document.get("knowledge_cutoff") != knowledge_cutoff.isoformat()
        or knowledge_cutoff > as_of_utc
        or market_utc > as_of_utc
        or evaluated_utc < as_of_utc
        or document.get("decision_eligibility_asserted") is not False
        or not isinstance(quality, dict)
        or quality.get("status") != "COMPLETE"
        or quality.get("complete_sessions") != REQUIRED_SESSIONS
        or quality.get("source_manifest_sha256") != manifest_sha
        or not isinstance(document.get("features"), dict)
        or session_count != REQUIRED_SESSIONS
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_CONTEXT_MISMATCH")

    expected_build_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                instrument_token,
                market_utc.isoformat(),
                knowledge_cutoff.isoformat(),
                manifest_sha,
                payload_sha,
            ]
        )
    )
    if expected_build_id != build_id:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_BUILD_ID_MISMATCH")
    return {
        "build_id": build_id,
        "payload": document,
        "payload_sha256": payload_sha,
        "source_manifest_sha256": manifest_sha,
        "source_pins": pin_rows,
        "source_row_count": source_count,
        "daily_session_count": session_count,
        "market_as_of": market_clock,
        "as_of": as_of_clock,
        "evaluated_at": evaluated_clock,
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def replay_spot_features_gold(
    conn: Any,
    *,
    build_id: str,
    calendar: NSETradingCalendar,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    """Recompute a stored build from its exact as-of Silver view without writing."""
    stored = read_spot_features_gold(conn, build_id=build_id)
    document = stored["payload"]
    if not isinstance(document, dict):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_CONTEXT_MALFORMED")
    instrument = str(document["instrument"])
    as_of = _require_aware_datetime(stored["as_of"], field="AS_OF")
    evaluated_at = _require_aware_datetime(stored["evaluated_at"], field="EVALUATED_AT")
    result = publish_spot_features_gold(
        conn,
        symbol=instrument.removeprefix("NSE:"),
        instrument_token=int(document["instrument_token"]),
        as_of=as_of,
        evaluated_at=evaluated_at,
        calendar=calendar,
        actor_id=actor_id,
        code_revision=code_revision,
        _persist=False,
    )
    if (
        result.get("build_id") != build_id
        or result.get("status") != "BUILT_FOR_REPLAY"
        or result.get("payload_sha256") != stored["payload_sha256"]
        or result.get("source_manifest_sha256") != stored["source_manifest_sha256"]
    ):
        logger.error("Spot-features Gold exact replay mismatch build_id=%s", build_id)
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_EXACT_REPLAY_MISMATCH")
    logger.info("Replayed spot-features Gold build_id=%s", build_id)
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "source_manifest_sha256": stored["source_manifest_sha256"],
        "decision_eligibility_asserted": False,
    }

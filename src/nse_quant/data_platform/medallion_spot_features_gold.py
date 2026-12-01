"""Native, point-in-time spot-feature Gold built only from canonical Silver 1m candles.

The builder deliberately does not read legacy feature snapshots or legacy Gold.
It admits only completed, complete NSE sessions and persists exact source pins.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from statistics import mean, stdev
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger

VERSION = "medallion-spot-features-gold@1"
COMMAND = "medallion.publish_spot_features_gold@1"
IST = ZoneInfo("Asia/Kolkata")
REQUIRED_SESSIONS = 50
LOOKBACK_CALENDAR_DAYS = 220
SOURCE_ROW_LIMIT = 150_000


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
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _finite(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_NUMBER_INVALID")
    number = float(value)
    if not math.isfinite(number):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_NUMBER_NONFINITE")
    return number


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

    true_ranges: list[float] = []
    for index in range(1, len(bars)):
        current, previous = bars[index], bars[index - 1]
        true_ranges.append(
            max(
                current.high - current.low,
                abs(current.high - previous.close),
                abs(current.low - previous.close),
            )
        )
    atr14 = mean(true_ranges[-14:]) if len(true_ranges) >= 14 else None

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

    average_volume20 = mean(bar.volume for bar in bars[-20:])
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
        """
        CREATE TABLE IF NOT EXISTS "gold"."spot_feature_builds" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            session_date DATE NOT NULL,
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
    """Build one immutable latest-completed-session spot feature artifact.

    Every selected daily bar must be backed by the exact expected provider 1m
    grid for a completed regular NSE session. The source query is knowledge-
    time bounded by as_of; no incomplete session, future candle, legacy value
    or synthetic observation is admitted.
    """
    if not isinstance(symbol, str) or not symbol or symbol != symbol.strip() or symbol != symbol.upper():
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_SYMBOL_INVALID")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_INSTRUMENT_TOKEN_INVALID")
    for clock, name in ((as_of, "AS_OF"), (evaluated_at, "EVALUATED_AT")):
        if clock.tzinfo is None or clock.utcoffset() is None:
            raise SpotFeaturesGoldRejected(f"SPOT_FEATURE_{name}_MUST_BE_AWARE")
    cutoff = as_of.astimezone(UTC)
    evaluated = evaluated_at.astimezone(UTC)
    if evaluated < cutoff:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOVERNED_CALENDAR_REQUIRED")
    if not actor_id.strip() or not code_revision.strip():
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_AUDIT_IDENTITY_REQUIRED")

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
    for (
        source_id, revision_id, payload_hash, event_id, envelope_hash,
        capture_session_id, source_record_id, candle_ts, received_at,
        recorded_at, source_job_id, source_payload, opened, high, low,
        close, volume,
    ) in rows:
        if (
            not isinstance(source_id, str) or len(source_id) != 64
            or not isinstance(revision_id, str) or len(revision_id) != 64
            or not isinstance(payload_hash, str) or len(payload_hash) != 64
            or not isinstance(event_id, str) or len(event_id) != 64
            or not isinstance(envelope_hash, str) or len(envelope_hash) != 64
            or not isinstance(capture_session_id, str) or not capture_session_id
            or not isinstance(source_record_id, str) or not source_record_id
            or not isinstance(source_job_id, str) or not source_job_id
            or not isinstance(candle_ts, datetime) or candle_ts.tzinfo is None
            or not isinstance(received_at, datetime) or received_at.tzinfo is None
            or not isinstance(recorded_at, datetime) or recorded_at.tzinfo is None
            or type(volume) is not int or volume < 0
            or not isinstance(source_payload, (bytes, bytearray))
            or _sha(bytes(source_payload)) != payload_hash
        ):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_LINEAGE_INVALID")
        try:
            source_document = json.loads(bytes(source_payload))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_PAYLOAD_INVALID") from exc
        instant = candle_ts.astimezone(UTC)
        day = instant.astimezone(IST).date()
        o, h, l, c = (_finite(opened), _finite(high), _finite(low), _finite(close))
        if (
            not isinstance(source_document, dict)
            or source_document.get("symbol") != symbol
            or source_document.get("instrument_token") != instrument_token
            or source_document.get("interval") != "1m"
            or _finite(source_document.get("open")) != o
            or _finite(source_document.get("high")) != h
            or _finite(source_document.get("low")) != l
            or _finite(source_document.get("close")) != c
            or source_document.get("volume") != volume
        ):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_PAYLOAD_PROJECTION_MISMATCH")
        if min(o, h, l, c) <= 0 or h < max(o, c, l) or l > min(c, h, o):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_SOURCE_OHLC_INVALID")
        by_day.setdefault(day, {})[instant] = (o, h, l, c, volume)
        lineage_by_day.setdefault(day, []).append(
            (
                source_id, revision_id, payload_hash, event_id, envelope_hash,
                capture_session_id, source_record_id, instant.isoformat(),
                received_at.astimezone(UTC).isoformat(),
                recorded_at.astimezone(UTC).isoformat(), source_job_id,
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
    payload = _canonical(
        {
            "version": VERSION,
            "instrument": f"NSE:{symbol}",
            "instrument_token": instrument_token,
            "session_date": bars[-1].session_date.isoformat(),
            "market_as_of": cutoff.isoformat(),
            "knowledge_cutoff": cutoff.isoformat(),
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
            [VERSION, symbol, instrument_token, cutoff.isoformat(), manifest_sha, payload_sha]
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
        'SELECT payload_sha256, source_manifest_sha256 FROM "gold"."spot_feature_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if existing is not None:
        if existing != (payload_sha, manifest_sha):
            raise SpotFeaturesGoldRejected("SPOT_FEATURE_IMMUTABLE_BUILD_CONFLICT")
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
                'INSERT INTO "gold"."spot_feature_builds" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)',
                [
                    build_id, VERSION, symbol, instrument_token, bars[-1].session_date,
                    cutoff, evaluated, manifest_sha, pins_bytes, payload, payload_sha,
                    len(source_pins), len(bars), job_id, datetime.now(UTC),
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
        "source_row_count": len(source_pins),
        "daily_session_count": len(bars),
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }



def read_spot_features_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    """Read and integrity-check one immutable native spot-feature Gold build."""
    if not isinstance(build_id, str) or len(build_id) != 64:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, session_date, as_of, evaluated_at,
               source_manifest_sha256, source_pins, payload, payload_sha256,
               source_row_count, daily_session_count, job_id,
               decision_eligibility_asserted
        FROM "gold"."spot_feature_builds"
        WHERE build_id = ?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_NOT_FOUND")
    (
        version, symbol, instrument_token, session_date, as_of, evaluated_at,
        manifest_sha, pins_value, payload_value, payload_sha, source_count,
        session_count, job_id, decision_eligible,
    ) = row
    pins = bytes(pins_value)
    payload = bytes(payload_value)
    if (
        version != VERSION
        or decision_eligible is not False
        or _sha(pins) != manifest_sha
        or _sha(payload) != payload_sha
        or not isinstance(as_of, datetime)
        or as_of.tzinfo is None
        or not isinstance(evaluated_at, datetime)
        or evaluated_at.tzinfo is None
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_INTEGRITY_FAILURE")
    try:
        pin_rows = json.loads(pins)
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_PAYLOAD_MALFORMED") from exc
    if (
        not isinstance(pin_rows, list)
        or len(pin_rows) != source_count
        or _canonical(pin_rows) != pins
        or not isinstance(document, dict)
        or _canonical(document) != payload
        or document.get("version") != VERSION
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != instrument_token
        or document.get("session_date") != session_date.isoformat()
        or document.get("market_as_of") != as_of.astimezone(UTC).isoformat()
        or document.get("knowledge_cutoff") != as_of.astimezone(UTC).isoformat()
        or document.get("decision_eligibility_asserted") is not False
        or not isinstance(document.get("quality"), dict)
        or document["quality"].get("source_manifest_sha256") != manifest_sha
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
                as_of.astimezone(UTC).isoformat(),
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
        "as_of": as_of,
        "evaluated_at": evaluated_at,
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
    """Recompute a stored build from its exact as-of Silver view and compare identity."""
    stored = read_spot_features_gold(conn, build_id=build_id)
    document = stored["payload"]
    if not isinstance(document, dict):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_CONTEXT_MALFORMED")
    instrument = str(document["instrument"])
    result = publish_spot_features_gold(
        conn,
        symbol=instrument.removeprefix("NSE:"),
        instrument_token=int(document["instrument_token"]),
        as_of=stored["as_of"],
        evaluated_at=stored["evaluated_at"],
        calendar=calendar,
        actor_id=actor_id,
        code_revision=code_revision,
    )
    if result.get("build_id") != build_id or result.get("status") != "ALREADY_PUBLISHED":
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "source_manifest_sha256": stored["source_manifest_sha256"],
        "decision_eligibility_asserted": False,
    }



def read_spot_features_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    """Read and integrity-check one immutable native spot-feature Gold build."""
    if not isinstance(build_id, str) or len(build_id) != 64:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, session_date, as_of, evaluated_at,
               source_manifest_sha256, source_pins, payload, payload_sha256,
               source_row_count, daily_session_count, job_id,
               decision_eligibility_asserted
        FROM "gold"."spot_feature_builds"
        WHERE build_id = ?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_BUILD_NOT_FOUND")
    (
        version, symbol, instrument_token, session_date, as_of, evaluated_at,
        manifest_sha, pins_value, payload_value, payload_sha, source_count,
        session_count, job_id, decision_eligible,
    ) = row
    pins = bytes(pins_value)
    payload = bytes(payload_value)
    if (
        version != VERSION
        or decision_eligible is not False
        or _sha(pins) != manifest_sha
        or _sha(payload) != payload_sha
        or not isinstance(as_of, datetime)
        or as_of.tzinfo is None
        or not isinstance(evaluated_at, datetime)
        or evaluated_at.tzinfo is None
    ):
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_INTEGRITY_FAILURE")
    try:
        pin_rows = json.loads(pins)
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_PAYLOAD_MALFORMED") from exc
    quality = document.get("quality") if isinstance(document, dict) else None
    if (
        not isinstance(pin_rows, list)
        or len(pin_rows) != source_count
        or not isinstance(document, dict)
        or document.get("version") != VERSION
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != instrument_token
        or document.get("session_date") != session_date.isoformat()
        or document.get("market_as_of") != as_of.astimezone(UTC).isoformat()
        or document.get("knowledge_cutoff") != as_of.astimezone(UTC).isoformat()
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
                as_of.astimezone(UTC).isoformat(),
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
        "as_of": as_of,
        "evaluated_at": evaluated_at,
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
    result = publish_spot_features_gold(
        conn,
        symbol=instrument.removeprefix("NSE:"),
        instrument_token=int(document["instrument_token"]),
        as_of=stored["as_of"],
        evaluated_at=stored["evaluated_at"],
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
        raise SpotFeaturesGoldRejected("SPOT_FEATURE_GOLD_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "source_manifest_sha256": stored["source_manifest_sha256"],
        "decision_eligibility_asserted": False,
    }

"""Native, point-in-time multi-timeframe Gold from canonical Silver 1m candles.

Only explicitly requested NSE-session-anchored intervals are built. Every
published feature set is immutable, source-pinned, availability-bounded and
decision-ineligible until the separate atomic context gate is implemented.
"""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, timedelta
from statistics import mean
from typing import Any

from nse_quant.core.constants import IST
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_hash_bytes,
    is_sha256_hex,
    loads,
)
from nse_quant.data_platform.json_codec import (
    sha256_hex as _sha,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp
from nse_quant.market_data.session_candle_resampler import (
    SESSION_RESAMPLER_VERSION,
    latest_completed_session_candles,
)

VERSION = "medallion-multi-timeframe-gold@1"
COMMAND = "medallion.publish_multi_timeframe_gold@1"
TIMEFRAME_REQUIREMENTS: dict[str, int] = {"1m": 60, "15m": 16, "60m": 61, "4h": 16}
LOOKBACK_CALENDAR_DAYS = 90
SOURCE_ROW_LIMIT = 150_000


class MultiTimeframeGoldRejected(ValueError):
    """Native multi-timeframe Gold cannot be built or replayed."""


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_NUMBER_INVALID")
    result = float(value)
    if not math.isfinite(result):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_NUMBER_NONFINITE")
    return result


def _aware(value: object, field: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise MultiTimeframeGoldRejected(f"MULTI_TIMEFRAME_{field}_INVALID")
    return value


def _bar_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def initialize_multi_timeframe_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."multi_timeframe_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "gold"."multi_timeframe_schema_versions"').fetchall()
    if versions and versions != [(1, VERSION)]:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."multi_timeframe_builds" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            timeframes VARCHAR NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            source_manifest_sha256 VARCHAR NOT NULL,
            source_pins BLOB NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            source_row_count BIGINT NOT NULL,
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
    )
    actual = tuple(str(row[1]) for row in conn.execute("PRAGMA table_info('gold.multi_timeframe_builds')").fetchall())
    if actual != expected:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."multi_timeframe_builds" LIMIT 1').fetchone():
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute('INSERT INTO "gold"."multi_timeframe_schema_versions" VALUES (1, ?)', [VERSION])


def _features(bars: list[Any]) -> dict[str, object]:
    closes = [_number(bar.close) for bar in bars]
    latest = bars[-1]
    first_close, last_close = closes[0], closes[-1]
    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    true_ranges = [
        max(
            _number(bars[i].high) - _number(bars[i].low),
            abs(_number(bars[i].high) - closes[i - 1]),
            abs(_number(bars[i].low) - closes[i - 1]),
        )
        for i in range(1, len(bars))
    ]
    result: dict[str, object] = {
        "trend": "UP" if last_close > first_close else "DOWN" if last_close < first_close else "FLAT",
        "relative_change": last_close / first_close - 1.0 if first_close > 0 else None,
        "momentum_5": last_close / closes[-6] - 1.0 if len(closes) >= 6 and closes[-6] > 0 else None,
        "sma_20": mean(closes[-20:]) if len(closes) >= 20 else None,
        "sma_50": mean(closes[-50:]) if len(closes) >= 50 else None,
        "ema_20": None,
        "atr_14": None,
        "rsi_14": None,
        "close": last_close,
        "open": _number(latest.open),
        "high": _number(latest.high),
        "low": _number(latest.low),
        "volume": _number(latest.volume),
        "range_pct": (_number(latest.high) - _number(latest.low)) / last_close if last_close > 0 else None,
    }
    if len(closes) >= 20:
        ema = mean(closes[:20])
        alpha = 2.0 / 21.0
        for close in closes[20:]:
            ema = alpha * close + (1.0 - alpha) * ema
        result["ema_20"] = ema
    if len(true_ranges) >= 14:
        atr = mean(true_ranges[:14])
        for value in true_ranges[14:]:
            atr = (atr * 13.0 + value) / 14.0
        result["atr_14"] = atr
        gains = [max(value, 0.0) for value in changes]
        losses = [max(-value, 0.0) for value in changes]
        avg_gain, avg_loss = mean(gains[:14]), mean(losses[:14])
        for gain, loss in zip(gains[14:], losses[14:], strict=True):
            avg_gain = (avg_gain * 13.0 + gain) / 14.0
            avg_loss = (avg_loss * 13.0 + loss) / 14.0
        result["rsi_14"] = (
            (100.0 if avg_gain > 0 else 50.0) if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
        )
    for result_value in result.values():
        if isinstance(result_value, float) and not math.isfinite(result_value):
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_FEATURE_NONFINITE")
    return result


def publish_multi_timeframe_gold(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    timeframes: tuple[str, ...],
    as_of: datetime,
    evaluated_at: datetime,
    calendar: NSETradingCalendar,
    actor_id: str,
    code_revision: str,
    _persist: bool = True,
) -> dict[str, object]:
    """Build one immutable feature artifact for exactly the requested intervals."""
    if not isinstance(symbol, str) or not symbol or symbol != symbol.strip() or symbol != symbol.upper():
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SYMBOL_INVALID")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_INSTRUMENT_TOKEN_INVALID")
    if not isinstance(timeframes, tuple) or not timeframes or len(set(timeframes)) != len(timeframes):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_REQUEST_INVALID")
    if set(timeframes) - set(TIMEFRAME_REQUIREMENTS):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_UNSUPPORTED_INTERVAL")
    cutoff = _aware(as_of, "AS_OF").astimezone(UTC)
    evaluated = _aware(evaluated_at, "EVALUATED_AT").astimezone(UTC)
    if evaluated < cutoff:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_EVALUATION_PRECEDES_AS_OF")
    if not isinstance(calendar, NSETradingCalendar):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOVERNED_CALENDAR_REQUIRED")
    if not actor_id.strip() or not code_revision.strip():
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_AUDIT_IDENTITY_REQUIRED")
    if _persist:
        initialize_multi_timeframe_gold(conn)

    first_day = cutoff.astimezone(IST).date() - timedelta(days=LOOKBACK_CALENDAR_DAYS)
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, capture_event_id, envelope_hash,
               payload_hash, capture_session_id, source_record_id, candle_ts,
               received_at, recorded_at, job_id, source_payload,
               open, high, low, close, volume
        FROM "silver"."market_candles_1m"
        WHERE symbol = ? AND instrument_token = ? AND "interval" = '1m'
          AND source = 'kite_rest_historical' AND origin_kind = 'historical_import'
          AND publication_asserted = FALSE AND decision_eligibility_asserted = FALSE
          AND candle_ts >= ? AND candle_ts < (? - INTERVAL '1 minute')
          AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts, source_observation_id
        LIMIT ?
        """,
        [
            symbol,
            instrument_token,
            datetime.combine(first_day, datetime.min.time(), tzinfo=IST).astimezone(UTC),
            cutoff,
            cutoff,
            SOURCE_ROW_LIMIT + 1,
        ],
    ).fetchall()
    if len(rows) > SOURCE_ROW_LIMIT:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_ROW_BOUND_EXCEEDED")

    candles: list[dict[str, object]] = []
    lineage: list[tuple[str, ...]] = []
    for (
        source_id,
        revision_id,
        event_id,
        envelope_hash,
        payload_hash,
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
            any(
                not isinstance(value, str) or len(value) != 64
                for value in (source_id, revision_id, event_id, envelope_hash, payload_hash)
            )
            or not isinstance(capture_session_id, str)
            or not capture_session_id
            or not isinstance(source_record_id, str)
            or not source_record_id
            or not isinstance(source_job_id, str)
            or not source_job_id
            or not isinstance(source_payload, (bytes, bytearray))
            or _sha(bytes(source_payload)) != payload_hash
            or type(volume) is not int
            or volume < 0
        ):
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_LINEAGE_INVALID")
        timestamp = _aware(candle_ts, "CANDLE_TIMESTAMP").astimezone(UTC)
        received = _aware(received_at, "RECEIVED_AT").astimezone(UTC)
        recorded = _aware(recorded_at, "RECORDED_AT").astimezone(UTC)
        if received > cutoff or recorded > cutoff or received > recorded or timestamp >= cutoff - timedelta(minutes=1):
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_AVAILABILITY_INVALID")
        try:
            source = loads(bytes(source_payload))
        except (UnicodeDecodeError, JSONDecodeError) as exc:
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_PAYLOAD_INVALID") from exc
        open_value, high_value, low_value, close_value = (_number(opened), _number(high), _number(low), _number(close))
        source_timestamp = (
            normalize_kite_rest_timestamp(source.get("date"), field="date") if isinstance(source, dict) else None
        )
        if (
            not isinstance(source, dict)
            or source_timestamp is None
            or source_timestamp.astimezone(UTC) != timestamp
            or source.get("symbol") != symbol
            or source.get("instrument_token") != instrument_token
            or source.get("interval") != "1m"
            or _number(source.get("open")) != open_value
            or _number(source.get("high")) != high_value
            or _number(source.get("low")) != low_value
            or _number(source.get("close")) != close_value
            or source.get("volume") != volume
            or min(open_value, high_value, low_value, close_value) <= 0
            or high_value < max(open_value, close_value, low_value)
            or low_value > min(open_value, close_value, high_value)
        ):
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_PROJECTION_MISMATCH")
        candles.append(
            {
                "date": timestamp,
                "open": open_value,
                "high": high_value,
                "low": low_value,
                "close": close_value,
                "volume": volume,
                "revision_id": revision_id,
                "payload_hash": payload_hash,
            }
        )
        lineage.append(
            (
                source_id,
                revision_id,
                event_id,
                envelope_hash,
                payload_hash,
                capture_session_id,
                source_record_id,
                timestamp.isoformat(),
                received.isoformat(),
                recorded.isoformat(),
                source_job_id,
            )
        )
    if not candles:
        return {
            "status": "WARMING",
            "reason": "MULTI_TIMEFRAME_SOURCE_HISTORY_UNAVAILABLE",
            "decision_eligibility_asserted": False,
        }

    results: dict[str, object] = {}
    selected_days: set[str] = set()
    for timeframe in timeframes:
        interval = {"1m": 1, "15m": 15, "60m": 60, "4h": 240}[timeframe]
        required = TIMEFRAME_REQUIREMENTS[timeframe]
        history = latest_completed_session_candles(
            candles, interval_minutes=interval, limit=required, as_of=cutoff, calendar=calendar
        )
        bars = list(history.candles)
        if len(bars) < required:
            return {
                "status": "WARMING",
                "timeframe": timeframe,
                "completed_buckets": len(bars),
                "required_buckets": required,
                "decision_eligibility_asserted": False,
            }
        days = {_bar_utc(bar.bucket_start).astimezone(IST).date().isoformat() for bar in bars}
        quality_by_day = {item.session_date: item for item in history.quality}
        sessions = calendar.sessions_between(
            min(date.fromisoformat(day) for day in days),
            max(date.fromisoformat(day) for day in days),
            include_special=True,
        )
        expected_days = {item.session_date.isoformat() for item in sessions}
        if not expected_days.issubset(quality_by_day) or any(not quality_by_day[day].complete for day in expected_days):
            return {
                "status": "INCOMPLETE_SOURCE_COVERAGE",
                "timeframe": timeframe,
                "quality": history.quality_summary,
                "decision_eligibility_asserted": False,
            }
        selected_days.update(expected_days)
        results[timeframe] = {
            "interval_minutes": interval,
            "required_buckets": required,
            "completed_buckets": len(bars),
            "first_bucket_at": _bar_utc(bars[0].bucket_start).isoformat(),
            "latest_bucket_end": (_bar_utc(bars[-1].bucket_start) + timedelta(minutes=interval)).isoformat(),
            "features": _features(bars),
            "source_quality": history.quality_summary,
            "resampler_version": SESSION_RESAMPLER_VERSION,
        }

    source_pins = sorted(
        row for row in lineage if datetime.fromisoformat(row[7]).astimezone(IST).date().isoformat() in selected_days
    )
    if not source_pins:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_SOURCE_PINS_EMPTY")
    pins_bytes = _canonical(source_pins)
    manifest_sha = _sha(pins_bytes)
    knowledge_cutoff = max(datetime.fromisoformat(row[9]) for row in source_pins)
    market_as_of = max(
        datetime.fromisoformat(str(item["latest_bucket_end"])) for item in results.values() if isinstance(item, dict)
    )
    payload = _canonical(
        {
            "version": VERSION,
            "instrument": f"NSE:{symbol}",
            "instrument_token": instrument_token,
            "timeframes": list(timeframes),
            "market_as_of": market_as_of.isoformat(),
            "knowledge_cutoff": knowledge_cutoff.isoformat(),
            "source_interval": "1m",
            "source_manifest_sha256": manifest_sha,
            "timeframes_features": results,
            "decision_eligibility_asserted": False,
        }
    )
    payload_sha = _sha(payload)
    timeframe_key = ",".join(timeframes)
    build_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                instrument_token,
                timeframe_key,
                market_as_of.isoformat(),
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
        'SELECT payload_sha256, source_manifest_sha256 FROM "gold"."multi_timeframe_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if existing is not None:
        if existing != (payload_sha, manifest_sha):
            raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_IMMUTABLE_BUILD_CONFLICT")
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
        scope_ref=f"NSE:{symbol}:{timeframe_key}:{market_as_of.isoformat()}",
        code_revision=code_revision,
        config_hash=manifest_sha,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."multi_timeframe_builds" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)',
                [
                    build_id,
                    VERSION,
                    symbol,
                    instrument_token,
                    timeframe_key,
                    market_as_of,
                    cutoff,
                    knowledge_cutoff,
                    evaluated,
                    manifest_sha,
                    pins_bytes,
                    payload,
                    payload_sha,
                    len(source_pins),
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
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def read_multi_timeframe_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    if not is_sha256_hex(build_id):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, timeframes, market_as_of,
               as_of, knowledge_cutoff, evaluated_at, source_manifest_sha256,
               source_pins, payload, payload_sha256, source_row_count, job_id,
               decision_eligibility_asserted
        FROM "gold"."multi_timeframe_builds" WHERE build_id=?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_BUILD_NOT_FOUND")
    (
        version,
        symbol,
        token,
        timeframe_key,
        market_as_of,
        as_of,
        knowledge_cutoff,
        evaluated_at,
        manifest,
        pins_value,
        payload_value,
        payload_sha,
        count,
        job_id,
        eligible,
    ) = row
    pins, payload = bytes(pins_value), bytes(payload_value)
    market_clock = _aware(market_as_of, "MARKET_AS_OF")
    as_of_clock = _aware(as_of, "AS_OF")
    knowledge_clock = _aware(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    evaluation_clock = _aware(evaluated_at, "EVALUATED_AT")
    if version != VERSION or eligible is not False or _sha(pins) != manifest or _sha(payload) != payload_sha:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_INTEGRITY_FAILURE")
    try:
        pin_rows, document = loads(pins), loads(payload)
    except (UnicodeDecodeError, JSONDecodeError) as exc:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_PAYLOAD_INVALID") from exc
    if (
        not isinstance(pin_rows, list)
        or len(pin_rows) != count
        or _canonical(pin_rows) != pins
        or not isinstance(document, dict)
        or _canonical(document) != payload
        or document.get("version") != VERSION
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != token
        or document.get("timeframes") != timeframe_key.split(",")
        or document.get("market_as_of") != market_clock.astimezone(UTC).isoformat()
        or document.get("knowledge_cutoff") != knowledge_clock.astimezone(UTC).isoformat()
        or knowledge_clock > as_of_clock
        or market_clock > as_of_clock
        or evaluation_clock < as_of_clock
        or document.get("source_manifest_sha256") != manifest
        or document.get("decision_eligibility_asserted") is not False
        or not isinstance(document.get("timeframes_features"), dict)
    ):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_CONTEXT_MISMATCH")
    expected_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                token,
                timeframe_key,
                market_clock.astimezone(UTC).isoformat(),
                knowledge_clock.astimezone(UTC).isoformat(),
                manifest,
                payload_sha,
            ]
        )
    )
    if expected_id != build_id:
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_BUILD_ID_MISMATCH")
    return {
        "build_id": build_id,
        "payload": document,
        "payload_sha256": payload_sha,
        "source_manifest_sha256": manifest,
        "source_pins": pin_rows,
        "source_row_count": count,
        "market_as_of": market_clock,
        "as_of": as_of_clock,
        "knowledge_cutoff": knowledge_clock,
        "evaluated_at": evaluation_clock,
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def replay_multi_timeframe_gold(
    conn: Any,
    *,
    build_id: str,
    calendar: NSETradingCalendar,
    actor_id: str,
    code_revision: str,
) -> dict[str, object]:
    stored = read_multi_timeframe_gold(conn, build_id=build_id)
    document = stored["payload"]
    if not isinstance(document, dict):
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_GOLD_CONTEXT_INVALID")
    as_of = _aware(stored["as_of"], "AS_OF")
    evaluated = _aware(stored["evaluated_at"], "EVALUATED_AT")
    result = publish_multi_timeframe_gold(
        conn,
        symbol=str(document["instrument"]).removeprefix("NSE:"),
        instrument_token=int(document["instrument_token"]),
        timeframes=tuple(str(item) for item in document["timeframes"]),
        as_of=as_of,
        evaluated_at=evaluated,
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
        raise MultiTimeframeGoldRejected("MULTI_TIMEFRAME_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "build_id": build_id,
        "payload_sha256": stored["payload_sha256"],
        "source_manifest_sha256": stored["source_manifest_sha256"],
        "decision_eligibility_asserted": False,
    }

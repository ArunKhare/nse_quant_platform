"""Point-in-time source assembly for institutional regime v5 Gold."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import medallion_india_vix_history, native_surface_recording
from nse_quant.research.institutional_regime_price_action_v5 import (
    DailyBar,
    InstitutionalRegimePriceActionSettings,
    classify_daily_price_action,
)
from nse_quant.research.institutional_regime_v5 import DailyValue, PriceDiagnostics

IST = ZoneInfo("Asia/Kolkata")
DAILY_BAR_COUNT = 268
DAILY_MINUTES = 375
RR25_HISTORY_COUNT = 40
VIX_HISTORY_COUNT = 120
MAX_SURFACE_RECORDS = 1_000


class RegimeSourceUnavailable(ValueError):
    """Governed source set cannot support an institutional-regime observation."""


def _sha(value: object) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def _aware(value: Any, reason: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise RegimeSourceUnavailable(reason)
    return value.astimezone(UTC)


def _surface_records(
    conn: Any,
    *,
    underlying: str,
    as_of: datetime,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    rows = conn.execute(
        """
        WITH candidates AS (
            SELECT
                scope,
                digest,
                try_cast(
                    json_extract_string(CAST(body AS VARCHAR), '$.policy.as_of')
                    AS TIMESTAMPTZ
                ) AS surface_time,
                json_extract_string(
                    CAST(body AS VARCHAR),
                    '$.bundle.evidence.premiums[0].underlying'
                ) AS underlying
            FROM "silver"."s2_surface_variants"
        ),
        scoped AS (
            SELECT
                scope,
                digest,
                surface_time,
                CAST(surface_time AT TIME ZONE 'Asia/Kolkata' AS DATE) AS session_date
            FROM candidates
            WHERE underlying = ? AND surface_time IS NOT NULL AND surface_time <= ?
        ),
        ranked AS (
            SELECT
                scope,
                digest,
                surface_time,
                dense_rank() OVER (
                    PARTITION BY session_date ORDER BY surface_time DESC
                ) AS session_rank
            FROM scoped
        )
        SELECT scope, digest
        FROM ranked
        WHERE session_rank = 1
        ORDER BY surface_time DESC, scope, digest
        LIMIT ?
        """,
        [underlying, as_of, MAX_SURFACE_RECORDS + 1],
    ).fetchall()
    if len(rows) > MAX_SURFACE_RECORDS:
        raise RegimeSourceUnavailable("native_surface_record_bound_exceeded")
    matches: list[dict[str, Any]] = []
    for scope, digest in rows:
        document, _job_id = native_surface_recording.read_recording_metadata_owner(
            conn, observation_id=str(scope), expected_sha256=str(digest)
        )
        evidence = document.get("bundle", {}).get("evidence", {})
        premiums = evidence.get("premiums", [])
        if not premiums or premiums[0].get("underlying") != underlying:
            continue
        if any(item.get("underlying") != underlying for item in premiums):
            raise RegimeSourceUnavailable("native_surface_underlying_cohort_mismatch")
        # Recompute the complete Bronze/Silver evidence before using any field.
        result = native_surface_recording.replay_medallion_owner(
            conn, observation_id=str(scope), expected_sha256=str(digest)
        )
        surface_time = _aware(
            datetime.fromisoformat(str(document["policy"]["as_of"])),
            "native_surface_clock_invalid",
        )
        if surface_time > as_of:
            continue
        matches.append(
            {
                "observation_id": str(scope),
                "sha256": str(digest),
                "surface_time": surface_time,
                "result": result,
                "document": document,
            }
        )
    if not matches:
        raise RegimeSourceUnavailable("native_surface_history_unavailable")
    matches.sort(key=lambda item: (item["surface_time"], item["observation_id"], item["sha256"]))
    latest_time = matches[-1]["surface_time"]
    latest = [item for item in matches if item["surface_time"] == latest_time]
    if len({item["sha256"] for item in latest}) != 1:
        raise RegimeSourceUnavailable("native_surface_same_clock_conflict")
    current = latest[-1]
    age = (as_of - current["surface_time"]).total_seconds()
    if age < 0 or age > 90:
        raise RegimeSourceUnavailable("native_surface_future_or_stale")
    by_session: dict[date, dict[str, Any]] = {}
    for item in matches:
        session = item["surface_time"].astimezone(IST).date()
        if session >= as_of.astimezone(IST).date():
            continue
        previous = by_session.get(session)
        if previous is None or item["surface_time"] > previous["surface_time"]:
            by_session[session] = item
        elif item["surface_time"] == previous["surface_time"] and item["sha256"] != previous["sha256"]:
            raise RegimeSourceUnavailable("rr25_same_session_clock_conflict")
    history = [
        {
            "session": session.isoformat(),
            "surface_time": item["surface_time"].isoformat(),
            "observation_id": item["observation_id"],
            "sha256": item["sha256"],
            "rr25": float(item["result"]["rr25"]),
        }
        for session, item in sorted(by_session.items())[-RR25_HISTORY_COUNT:]
    ]
    if len(history) < RR25_HISTORY_COUNT:
        raise RegimeSourceUnavailable("insufficient_native_rr25_history")
    return current, history


def _daily_bars(
    conn: Any,
    *,
    underlying: str,
    as_of: datetime,
    calendar: NSETradingCalendar,
) -> tuple[list[DailyBar], str]:
    local_day = as_of.astimezone(IST).date()
    start_day = local_day - timedelta(days=900)
    instrument_tokens = conn.execute(
        """
        SELECT DISTINCT instrument_token
        FROM "silver"."market_candles_1m"
        WHERE symbol = ? AND "interval" = '1m'
          AND source = 'kite_rest_historical'
          AND origin_kind = 'historical_import'
          AND candle_ts < ? AND recorded_at <= ?
          AND candle_ts >= ?
        ORDER BY instrument_token
        """,
        [underlying, as_of, as_of, datetime.combine(start_day, time.min, tzinfo=IST)],
    ).fetchall()
    if len(instrument_tokens) != 1:
        reason = (
            "canonical_historical_1m_candles_unavailable"
            if not instrument_tokens
            else "daily_candle_instrument_identity_ambiguous"
        )
        raise RegimeSourceUnavailable(reason)
    instrument_token = int(instrument_tokens[0][0])
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, payload_hash, envelope_hash,
               candle_ts, open, high, low, close, volume, recorded_at,
               publication_asserted, decision_eligibility_asserted
        FROM "silver"."market_candles_1m"
        WHERE symbol = ? AND "interval" = '1m'
          AND source = 'kite_rest_historical'
          AND origin_kind = 'historical_import'
          AND candle_ts < ? AND recorded_at <= ?
          AND candle_ts >= ?
        ORDER BY candle_ts, recorded_at, revision_id
        """,
        [underlying, as_of, as_of, datetime.combine(start_day, time.min, tzinfo=IST)],
    ).fetchall()
    if not rows:
        raise RegimeSourceUnavailable("canonical_historical_1m_candles_unavailable")
    revisions: dict[datetime, list[tuple[Any, ...]]] = defaultdict(list)
    for row in rows:
        stamp = _aware(row[4], "daily_candle_timestamp_invalid")
        revisions[stamp].append(row)
    selected: dict[datetime, tuple[Any, ...]] = {}
    for stamp, variants in revisions.items():
        if any(row[11] is not False or row[12] is not False for row in variants):
            raise RegimeSourceUnavailable("daily_candle_eligibility_flags_invalid")
        latest_recorded = max(_aware(row[10], "daily_candle_recorded_at_invalid") for row in variants)
        latest = [
            row for row in variants
            if _aware(row[10], "daily_candle_recorded_at_invalid") == latest_recorded
        ]
        if len({str(row[2]) for row in latest}) != 1:
            raise RegimeSourceUnavailable("daily_candle_same_revision_clock_conflict")
        selected[stamp] = max(latest, key=lambda row: str(row[1]))

    sessions = calendar.sessions_between(start_day, local_day - timedelta(days=1))
    complete: list[tuple[DailyBar, str]] = []
    for session in sessions:
        open_at = datetime.combine(session.session_date, session.open_time, tzinfo=IST)
        close_at = datetime.combine(session.session_date, session.close_time, tzinfo=IST)
        expected = [
            open_at + timedelta(minutes=offset)
            for offset in range(int((close_at - open_at).total_seconds() // 60))
        ]
        if len(expected) != DAILY_MINUTES:
            continue
        actual = [selected.get(stamp.astimezone(UTC)) for stamp in expected]
        if any(row is None for row in actual):
            continue
        candles = [row for row in actual if row is not None]
        bar = DailyBar(
            trade_date=session.session_date,
            open=float(candles[0][5]),
            high=max(float(row[6]) for row in candles),
            low=min(float(row[7]) for row in candles),
            close=float(candles[-1][8]),
            volume=float(sum(int(row[9]) for row in candles)),
        )
        session_manifest = [
            [
                str(row[0]), str(row[1]), str(row[2]), str(row[3]),
                row[4].isoformat(), _aware(row[10], "daily_candle_recorded_at_invalid").isoformat(),
                bool(row[11]), bool(row[12]),
            ]
            for row in candles
        ]
        complete.append((bar, _sha(session_manifest)))
    if len(complete) < DAILY_BAR_COUNT or len(sessions) < DAILY_BAR_COUNT:
        raise RegimeSourceUnavailable("insufficient_complete_daily_candle_sessions")
    # The final 268 governed sessions must all be present. Skipping an
    # incomplete session would make the classifier's two-close confirmation
    # and rolling windows span non-consecutive observations.
    expected_dates = [session.session_date for session in sessions[-DAILY_BAR_COUNT:]]
    chosen = complete[-DAILY_BAR_COUNT:]
    if [bar.trade_date for bar, _digest in chosen] != expected_dates:
        raise RegimeSourceUnavailable("daily_candle_session_gap_in_history")
    # Never roll back to an older complete day when the latest session has
    # an interior data gap.
    expected_latest = sessions[-1].session_date
    if chosen[-1][0].trade_date != expected_latest:
        raise RegimeSourceUnavailable("latest_daily_candle_session_incomplete")
    manifest = _sha(
        {
            "underlying": underlying,
            "as_of": as_of.isoformat(),
            "daily_bar_count": DAILY_BAR_COUNT,
            "instrument_token": instrument_token,
            "sessions": [
                {"trade_date": bar.trade_date.isoformat(), "source_sha256": digest}
                for bar, digest in chosen
            ],
        }
    )
    return [bar for bar, _digest in chosen], manifest


def _price_diagnostics(bars: list[DailyBar]) -> tuple[PriceDiagnostics, PriceDiagnostics]:
    settings = InstitutionalRegimePriceActionSettings(
        daily_history_limit=DAILY_BAR_COUNT,
        minimum_daily_bars=267,
    )
    previous_result = classify_daily_price_action(bars[:-1], settings)
    latest_result = classify_daily_price_action(bars, settings)
    if not previous_result.get("available") or not latest_result.get("available"):
        reason = str(
            latest_result.get("reason")
            or previous_result.get("reason")
            or "daily_price_action_unavailable"
        )
        raise RegimeSourceUnavailable(f"daily_price_action_unavailable:{reason}")

    def convert(result: dict[str, Any]) -> PriceDiagnostics:
        values = result["diagnostics"]
        return PriceDiagnostics(
            session=date.fromisoformat(result["latest_bar_date"]),
            adx14=float(values["adx14"]),
            er20=float(values["er20"]),
            chop14=float(values["chop14"]),
            atr_percentile=float(values["atr_percentile_252"]),
            bandwidth_percentile=float(values["bandwidth_percentile_120"]),
            range_position=float(values["range_position_60"]),
            change20=float(values["change20"]),
            sma20_slope=float(values["sma20_slope"]),
            di_difference=float(values["plus_di14"]) - float(values["minus_di14"]),
        )

    return convert(previous_result), convert(latest_result)


def assemble_regime_inputs(
    conn: Any,
    *,
    underlying: str,
    as_of: datetime,
    calendar: NSETradingCalendar,
) -> tuple[dict[str, Any], dict[str, str], datetime]:
    """Assemble exact-replayable v5 inputs from governed Medallion Silver sources."""
    cutoff = _aware(as_of, "regime_owner_clock_must_be_aware")
    current_surface, rr25_manifest_rows = _surface_records(
        conn, underlying=underlying, as_of=cutoff
    )
    surface_result = current_surface["result"]
    try:
        surface_as_of = _aware(
            datetime.fromisoformat(str(surface_result["as_of"])),
            "native_surface_result_clock_invalid",
        )
        if (
            surface_result["underlying"] != underlying
            or surface_as_of != current_surface["surface_time"]
            or surface_result["iv_source"] != "internal_cm"
            or surface_result["mode"] != "observation"
            or surface_result["decision_eligibility_asserted"] is not False
            or surface_result["iv30"]["days"] != 30
            or surface_result["iv90"]["days"] != 90
        ):
            raise RegimeSourceUnavailable("native_surface_result_contract_invalid")
        iv30 = float(surface_result["iv30"]["iv"])
        iv90 = float(surface_result["iv90"]["iv"])
        rr25 = float(surface_result["rr25"])
    except RegimeSourceUnavailable:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise RegimeSourceUnavailable("native_surface_result_shape_invalid") from exc

    medallion_india_vix_history.initialize(conn)
    vix_rows = medallion_india_vix_history.read_eod_history(conn, as_of=cutoff)
    if len(vix_rows) < VIX_HISTORY_COUNT + 1:
        raise RegimeSourceUnavailable("insufficient_india_vix_eod_history")
    eod_close_row = vix_rows[-1]
    eod_history_rows = vix_rows[-(VIX_HISTORY_COUNT + 1):-1]
    if any(row.get("decision_eligibility_asserted") is not False for row in [*eod_history_rows, eod_close_row]):
        raise RegimeSourceUnavailable("india_vix_history_eligibility_flags_invalid")
    file_pins = {
        str(row["source_file_sha256"])
        for row in [*eod_history_rows, eod_close_row]
    }
    if len(file_pins) != 1:
        raise RegimeSourceUnavailable("india_vix_history_file_revision_mismatch")
    eod_close = DailyValue(
        session=eod_close_row["trade_date"],
        value=float(eod_close_row["close"]),
        source="india_vix_eod",
    )
    eod_history = tuple(
        DailyValue(
            session=row["trade_date"],
            value=float(row["close"]),
            source="india_vix_eod",
        )
        for row in eod_history_rows
    )
    bars, daily_manifest = _daily_bars(
        conn, underlying=underlying, as_of=cutoff, calendar=calendar
    )
    previous_close, latest_close = _price_diagnostics(bars)
    rr25_history = tuple(
        DailyValue(
            session=date.fromisoformat(row["session"]),
            value=float(row["rr25"]),
            source="surface_rr25",
        )
        for row in rr25_manifest_rows
    )
    rr25_manifest = _sha(rr25_manifest_rows)
    inputs: dict[str, Any] = {
        "as_of": cutoff,
        "surface_time": current_surface["surface_time"],
        "iv30": iv30,
        "iv90": iv90,
        "iv30_source": "internal_cm",
        "eod_iv_close": eod_close,
        "eod_iv_history": eod_history,
        "rr25": rr25,
        "rr25_source": "surface_rr25",
        "rr25_history": rr25_history,
        "previous_close": previous_close,
        "latest_close": latest_close,
    }
    pins = {
        "native_surface_recording": current_surface["sha256"],
        "india_vix_history_file": next(iter(file_pins)),
        "daily_candle_manifest": daily_manifest,
        "rr25_history_manifest": rr25_manifest,
    }
    return inputs, pins, current_surface["surface_time"]

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta

import duckdb
import pytest

from nse_quant.core.trading_calendar import NSETradingCalendar, SpecialSession, TradingSession
from nse_quant.market_data.session_candle_resampler import (
    SESSION_RESAMPLER_VERSION,
    expected_session_minute_timestamps,
    latest_completed_session_candles,
    resample_medallion_session,
    resample_session_candles,
    validate_session_candles,
)


def _session() -> TradingSession:
    session = NSETradingCalendar().session_for_date(date(2026, 11, 30))
    assert session is not None
    return session


def _candles(session: TradingSession) -> list[dict[str, object]]:
    return [
        {
            "date": timestamp,
            "open": 100.0 + index,
            "high": 102.0 + index,
            "low": 99.0 + index,
            "close": 101.0 + index,
            "volume": 10,
            "revision_id": f"revision-{index}",
            "payload_hash": f"hash-{index}",
        }
        for index, timestamp in enumerate(expected_session_minute_timestamps(session))
    ]


def test_expected_grid_is_exact_nse_regular_session() -> None:
    expected = expected_session_minute_timestamps(_session())
    assert len(expected) == 375
    assert expected[0] == datetime(2026, 11, 30, 3, 45, tzinfo=UTC)
    assert expected[-1] == datetime(2026, 11, 30, 9, 59, tzinfo=UTC)


def test_resample_15m_uses_session_open_anchor_and_full_buckets() -> None:
    session = _session()
    result = resample_session_candles(_candles(session), session=session, interval_minutes=15)
    assert result.version == SESSION_RESAMPLER_VERSION
    assert result.quality.complete is True
    assert result.quality.expected_count == 375
    assert len(result.candles) == 25
    assert result.candles[0].bucket_start == datetime(2026, 11, 30, 3, 45)
    assert result.candles[0].candle_count == 15
    assert result.candles[0].open == 100.0
    assert result.candles[0].close == 115.0
    assert result.candles[0].volume == 150.0


def test_60m_does_not_emit_truncated_final_session_bucket() -> None:
    session = _session()
    result = resample_session_candles(_candles(session), session=session, interval_minutes=60)
    assert len(result.candles) == 6
    assert all(item.candle_count == 60 for item in result.candles)


def test_missing_minute_invalidates_only_affected_bucket() -> None:
    session = _session()
    rows = _candles(session)
    rows.pop(7)
    result = resample_session_candles(rows, session=session, interval_minutes=15)
    assert result.quality.complete is False
    assert len(result.quality.missing_timestamps) == 1
    assert len(result.candles) == 24
    assert result.candles[0].bucket_start == datetime(2026, 11, 30, 4, 0)


def test_exact_duplicate_is_reported_and_conflicting_revision_is_rejected_from_quality() -> None:
    session = _session()
    rows = _candles(session)
    rows.append(dict(rows[0]))
    indexed, quality = validate_session_candles(rows, session=session)
    assert len(indexed) == 375
    assert quality.complete is False
    assert quality.duplicate_timestamps == (expected_session_minute_timestamps(session)[0],)
    rows[-1]["revision_id"] = "different-revision"
    _, conflicting = validate_session_candles(rows, session=session)
    assert conflicting.conflicting_timestamps == (expected_session_minute_timestamps(session)[0],)


def test_out_of_session_and_naive_timestamps_are_not_accepted() -> None:
    session = _session()
    rows = _candles(session)
    rows.append({**rows[0], "date": session.closes_at.astimezone(UTC)})
    _, quality = validate_session_candles(rows, session=session)
    assert len(quality.out_of_session_timestamps) == 1
    rows[0]["date"] = datetime(2026, 11, 30, 9, 15)
    with pytest.raises(ValueError, match="MUST_BE_AWARE"):
        validate_session_candles(rows, session=session)


def test_special_session_uses_configured_exchange_bounds() -> None:
    day = date(2026, 11, 8)
    calendar = NSETradingCalendar(
        special_sessions=[
            SpecialSession(day, time(9, 0), time(10, 30), "MUHURAT")
        ]
    )
    assert calendar.session_for_date(day) is None
    session = calendar.session_for_date(day, include_special=True)
    assert session is not None
    assert session.session_type == "MUHURAT"
    expected = expected_session_minute_timestamps(session)
    assert len(expected) == 90
    assert expected[0] == datetime(2026, 11, 8, 3, 30, tzinfo=UTC)


def test_multiple_special_sessions_require_explicit_selection() -> None:
    day = date(2026, 11, 8)
    calendar = NSETradingCalendar(
        special_sessions=[
            SpecialSession(day, time(9, 0), time(10, 0), "SPECIAL_A"),
            SpecialSession(day, time(11, 0), time(12, 0), "SPECIAL_B"),
        ]
    )
    with pytest.raises(ValueError, match="MULTIPLE_SPECIAL_SESSIONS"):
        calendar.session_for_date(day, include_special=True)


def test_invalid_interval_is_rejected() -> None:
    with pytest.raises(ValueError, match="greater than one"):
        resample_session_candles([], session=_session(), interval_minutes=1)



def test_medallion_adapter_selects_exact_latest_as_of_revisions_and_returns_pins() -> None:
    conn = duckdb.connect(":memory:")
    try:
        conn.execute('CREATE SCHEMA silver')
        conn.execute(
            '''
            CREATE TABLE silver.market_candles_1m (
                source_observation_id VARCHAR,
                revision_id VARCHAR,
                payload_hash VARCHAR,
                symbol VARCHAR,
                instrument_token BIGINT,
                "interval" VARCHAR,
                source VARCHAR,
                origin_kind VARCHAR,
                publication_asserted BOOLEAN,
                decision_eligibility_asserted BOOLEAN,
                candle_ts TIMESTAMPTZ,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume BIGINT,
                recorded_at TIMESTAMPTZ
            )
            '''
        )
        session = _session()
        recorded = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
        for index, timestamp in enumerate(expected_session_minute_timestamps(session)):
            conn.execute(
                'INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                [
                    f"observation-{index}",
                    f"revision-{index}",
                    f"hash-{index}",
                    "NIFTY",
                    256265,
                    "1m",
                    "kite_rest_historical",
                    "historical_import",
                    False,
                    False,
                    timestamp,
                    100.0,
                    102.0,
                    99.0,
                    101.0,
                    10,
                    recorded,
                ],
            )
        first = expected_session_minute_timestamps(session)[0]
        conn.execute(
            'INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
            [
                "observation-0",
                "revision-0-corrected",
                "hash-0-corrected",
                "NIFTY",
                256265,
                "1m",
                "kite_rest_historical",
                "historical_import",
                False,
                False,
                first,
                100.0,
                103.0,
                99.0,
                102.0,
                12,
                datetime(2026, 11, 30, 11, 0, tzinfo=UTC),
            ],
        )
        before_correction = resample_medallion_session(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            session=session,
            interval_minutes=15,
            as_of=datetime(2026, 11, 30, 10, 30, tzinfo=UTC),
        )
        after_correction = resample_medallion_session(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            session=session,
            interval_minutes=15,
            as_of=datetime(2026, 11, 30, 11, 30, tzinfo=UTC),
        )
        assert len(before_correction.candles) == 25
        assert len(after_correction.candles) == 25
        assert before_correction.source_pins[0][1] == "revision-0"
        assert after_correction.source_pins[0][1] == "revision-0-corrected"
        assert after_correction.source_pins[0][2] == "hash-0-corrected"
        assert len(after_correction.source_pins) == 375
    finally:
        conn.close()


def test_duplicate_timestamp_invalidates_its_higher_timeframe_bucket() -> None:
    session = _session()
    rows = _candles(session)
    rows.append(dict(rows[0]))
    result = resample_session_candles(rows, session=session, interval_minutes=15)
    assert len(result.candles) == 24
    assert result.quality.duplicate_timestamps == (expected_session_minute_timestamps(session)[0],)


def test_invalid_ohlc_rejects_session_resampling() -> None:
    session = _session()
    rows = _candles(session)
    rows[0]["high"] = 1.0
    with pytest.raises(ValueError, match="OHLCV_INVALID"):
        resample_session_candles(rows, session=session, interval_minutes=15)



def test_multi_session_history_adapter_uses_session_open_and_as_of_clock() -> None:
    session = _session()
    rows = _candles(session)
    result = latest_completed_session_candles(
        rows,
        interval_minutes=15,
        limit=100,
        as_of=session.closes_at + timedelta(seconds=1),
        calendar=NSETradingCalendar(),
    )
    assert len(result.candles) == 25
    assert result.candles[0].bucket_start == datetime(2026, 11, 30, 3, 45)
    assert result.quality[0].complete is True

    partial = latest_completed_session_candles(
        rows,
        interval_minutes=15,
        limit=100,
        as_of=datetime(2026, 11, 30, 4, 0, 1, tzinfo=UTC),
        calendar=NSETradingCalendar(),
    )
    assert len(partial.candles) == 1
    assert partial.quality[0].expected_count == 15
    assert partial.quality[0].complete is True

    before_bucket_close = latest_completed_session_candles(
        rows,
        interval_minutes=15,
        limit=100,
        as_of=datetime(2026, 11, 30, 3, 59, 1, tzinfo=UTC),
        calendar=NSETradingCalendar(),
    )
    assert before_bucket_close.candles == ()


def test_multi_session_history_adapter_omits_bucket_with_missing_source_minute() -> None:
    session = _session()
    rows = _candles(session)
    rows.pop(7)
    result = latest_completed_session_candles(
        rows,
        interval_minutes=15,
        limit=100,
        as_of=session.closes_at + timedelta(seconds=1),
        calendar=NSETradingCalendar(),
    )
    assert len(result.candles) == 24
    assert result.quality[0].complete is False
    assert len(result.quality[0].missing_timestamps) == 1
    assert result.quality_summary["incomplete_sessions"] == 1
    assert result.quality_summary["missing_minutes"] == 1


def test_multi_session_history_adapter_preserves_validated_one_minute_bars() -> None:
    session = _session()
    result = latest_completed_session_candles(
        _candles(session),
        interval_minutes=1,
        limit=10,
        as_of=session.closes_at + timedelta(seconds=1),
        calendar=NSETradingCalendar(),
    )
    assert len(result.candles) == 10
    assert all(item.candle_count == 1 for item in result.candles)
    assert result.candles[-1].bucket_start == datetime(2026, 11, 30, 9, 59)


def test_multi_session_history_adapter_keeps_prior_sessions_complete() -> None:
    calendar = NSETradingCalendar()
    prior_session = _session()
    current_session = calendar.session_for_date(date(2026, 12, 1))
    assert current_session is not None
    rows = _candles(prior_session) + _candles(current_session)
    result = latest_completed_session_candles(
        rows,
        interval_minutes=15,
        limit=100,
        as_of=datetime(2026, 12, 1, 4, 0, 1, tzinfo=UTC),
        calendar=calendar,
    )
    assert len(result.candles) == 26
    assert result.quality[0].expected_count == 375
    assert result.quality[0].complete is True
    assert result.quality[1].expected_count == 15
    assert result.quality[1].complete is True

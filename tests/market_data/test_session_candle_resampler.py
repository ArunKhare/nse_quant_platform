from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta

import pytest

from nse_quant.core.trading_calendar import NSETradingCalendar, SpecialSession, TradingSession
from nse_quant.market_data.session_candle_resampler import (
    SESSION_RESAMPLER_VERSION,
    expected_session_minute_timestamps,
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

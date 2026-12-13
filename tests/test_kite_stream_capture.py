from __future__ import annotations

from datetime import UTC, date, datetime, time
from types import SimpleNamespace

from nse_quant.core.trading_calendar import NSETradingCalendar, SpecialSession
from nse_quant.market_data.kite_stream import (
    _decision_event_payload,
    _provider_candle_empty_response_status,
    _provider_candle_poll_window,
    _stamp_snapshot_batch,
)


def test_snapshot_batch_uses_one_timestamp_for_all_expiries() -> None:
    snapshots = [SimpleNamespace(ts=None), SimpleNamespace(ts=None)]
    captured_at = datetime(2026, 11, 28, 6, 0, tzinfo=UTC)

    _stamp_snapshot_batch(snapshots, captured_at)

    assert [snapshot.ts for snapshot in snapshots] == [captured_at, captured_at]


def test_snapshot_batch_timestamp_advances_between_capture_cycles() -> None:
    snapshots = [SimpleNamespace(ts=None), SimpleNamespace(ts=None)]
    first_capture = datetime(2026, 11, 28, 6, 0, tzinfo=UTC)
    second_capture = datetime(2026, 11, 28, 6, 0, 1, tzinfo=UTC)

    _stamp_snapshot_batch(snapshots, first_capture)
    _stamp_snapshot_batch(snapshots, second_capture)

    assert [snapshot.ts for snapshot in snapshots] == [second_capture, second_capture]


def test_capture_only_never_opens_operational_store(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    def fail_if_opened(**kwargs):
        raise AssertionError("capture-only must not open market_data.duckdb")

    monkeypatch.setattr(kite_stream, "open_market_data_store", fail_if_opened)

    assert kite_stream._open_operational_store(capture_only=True) is None


def test_legacy_operational_store_remains_explicit_opt_in(monkeypatch) -> None:
    from nse_quant.market_data import kite_stream

    expected = object()
    calls = []

    def open_store(*, require_existing):
        calls.append(require_existing)
        return expected

    monkeypatch.setattr(kite_stream, "open_market_data_store", open_store)

    assert kite_stream._open_operational_store(capture_only=False) is expected
    assert calls == [True]


def test_provider_candle_poll_window_is_bounded_to_regular_nse_session() -> None:
    from zoneinfo import ZoneInfo

    calendar = NSETradingCalendar()
    tz = ZoneInfo("Asia/Kolkata")
    window = _provider_candle_poll_window(datetime(2026, 12, 4, 10, 0, tzinfo=tz), calendar)
    assert window == (
        datetime(2026, 12, 4, 9, 54, tzinfo=tz),
        datetime(2026, 12, 4, 9, 59, tzinfo=tz),
    )


def test_provider_candle_poll_window_skips_before_open_and_waits_for_completed_bar() -> None:
    from zoneinfo import ZoneInfo

    calendar = NSETradingCalendar()
    tz = ZoneInfo("Asia/Kolkata")
    assert _provider_candle_poll_window(datetime(2026, 12, 4, 9, 15, tzinfo=tz), calendar) is None
    assert _provider_candle_poll_window(datetime(2026, 12, 4, 9, 16, tzinfo=tz), calendar) is None
    assert _provider_candle_poll_window(datetime(2026, 12, 4, 8, 59, tzinfo=tz), calendar) is None


def test_provider_candle_poll_window_skips_weekends_and_configured_holidays() -> None:
    from zoneinfo import ZoneInfo

    calendar = NSETradingCalendar(closed_dates={date(2026, 12, 4)})
    tz = ZoneInfo("Asia/Kolkata")
    assert _provider_candle_poll_window(datetime(2026, 12, 4, 10, 0, tzinfo=tz), calendar) is None
    assert _provider_candle_poll_window(datetime(2026, 12, 5, 10, 0, tzinfo=tz), calendar) is None


def test_provider_candle_poll_window_honors_configured_special_session() -> None:
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    calendar = NSETradingCalendar(
        special_sessions=[
            SpecialSession(
                session_date=date(2026, 12, 6),
                open_time=time(9, 0),
                close_time=time(10, 0),
                session_type="SPECIAL",
            )
        ]
    )
    window = _provider_candle_poll_window(datetime(2026, 12, 6, 9, 10, tzinfo=tz), calendar)
    assert window == (
        datetime(2026, 12, 6, 9, 4, tzinfo=tz),
        datetime(2026, 12, 6, 9, 9, tzinfo=tz),
    )


def test_provider_candle_poll_window_allows_only_bounded_close_grace() -> None:
    from zoneinfo import ZoneInfo

    calendar = NSETradingCalendar()
    tz = ZoneInfo("Asia/Kolkata")
    assert _provider_candle_poll_window(
        datetime(2026, 12, 4, 15, 30, 30, tzinfo=tz),
        calendar,
        close_grace_seconds=60,
    ) == (
        datetime(2026, 12, 4, 15, 24, tzinfo=tz),
        datetime(2026, 12, 4, 15, 29, tzinfo=tz),
    )
    assert (
        _provider_candle_poll_window(
            datetime(2026, 12, 4, 15, 32, tzinfo=tz),
            calendar,
            close_grace_seconds=60,
        )
        is None
    )


def test_provider_candle_empty_response_status_distinguishes_empty_and_unusable_rows() -> None:
    assert _provider_candle_empty_response_status(provider_rows_returned=0) == "EMPTY_PROVIDER_RESPONSE"
    assert _provider_candle_empty_response_status(provider_rows_returned=3) == "NO_COMPLETED_CANDLES"


def test_provider_candle_empty_response_status_rejects_negative_count() -> None:
    import pytest

    with pytest.raises(ValueError, match="response_count_invalid"):
        _provider_candle_empty_response_status(provider_rows_returned=-1)


def test_provider_candle_poll_window_rejects_naive_clock() -> None:
    import pytest

    with pytest.raises(ValueError, match="timezone_aware"):
        _provider_candle_poll_window(datetime(2026, 12, 4, 10, 0), NSETradingCalendar())


def test_expanded_spot_and_future_capture_does_not_expand_deferred_decision_event_scope() -> None:
    quote = {"instrument_token": 101, "last_price": 25000.0}

    assert _decision_event_payload(
        101,
        quote,
        primary_spot_token=101,
        option_tokens={201},
        underlying="NIFTY",
    ) == {**quote, "event_kind": "spot", "underlying": "NIFTY"}
    assert _decision_event_payload(
        201,
        {"instrument_token": 201, "last_price": 100.0},
        primary_spot_token=101,
        option_tokens={201},
        underlying="NIFTY",
    ) == {"instrument_token": 201, "last_price": 100.0, "event_kind": "option", "underlying": "NIFTY"}
    assert (
        _decision_event_payload(
            301,
            {"instrument_token": 301, "last_price": 25001.0},
            primary_spot_token=101,
            option_tokens={201},
            underlying="NIFTY",
        )
        is None
    )
    assert (
        _decision_event_payload(
            401,
            {"instrument_token": 401, "last_price": 25002.0},
            primary_spot_token=101,
            option_tokens={201},
            underlying="NIFTY",
        )
        is None
    )

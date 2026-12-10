from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import pytest

from scripts.capture_historical_candles import (
    _exchange_datetime,
    capture_historical_candles,
)


def test_naive_cli_datetime_is_interpreted_as_exchange_local_ist() -> None:
    value = _exchange_datetime("2026-12-10T09:15:00")
    assert value.isoformat() == "2026-12-10T09:15:00+05:30"


def test_date_only_end_bound_includes_the_full_exchange_day() -> None:
    value = _exchange_datetime("2026-12-10", end_of_day=True)
    assert value.isoformat() == "2026-12-10T23:59:59.999999+05:30"


def test_capture_rejects_naive_programmatic_bounds_before_authentication(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    settings = SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(enabled=True, root_path=str(tmp_path)),
        ),
        market_data=SimpleNamespace(index_symbols=set()),
    )
    monkeypatch.setattr(
        "scripts.capture_historical_candles.get_settings", lambda: settings
    )
    with pytest.raises(ValueError, match="DATE_RANGE_INVALID"):
        capture_historical_candles(
            symbols=["NIFTY"],
            intervals=["1m"],
            start=datetime(2026, 12, 1),
            end=datetime(2026, 12, 2),
        )


def test_capture_rejects_non_provider_native_intervals_before_authentication(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    from datetime import UTC

    settings = SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(enabled=True, root_path=str(tmp_path)),
        ),
        market_data=SimpleNamespace(index_symbols=set()),
    )
    monkeypatch.setattr(
        "scripts.capture_historical_candles.get_settings", lambda: settings
    )
    with pytest.raises(ValueError, match="INTERVALS_MUST_BE_1M_OR_DAY"):
        capture_historical_candles(
            symbols=["NIFTY"],
            intervals=["15m"],
            start=datetime(2026, 12, 1, tzinfo=UTC),
            end=datetime(2026, 12, 2, tzinfo=UTC),
        )

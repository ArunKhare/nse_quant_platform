from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from nse_quant.persistence.store_factory import open_market_data_store


def test_live_spot_feature_refresh_uses_shared_resampled_higher_timeframes(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    start = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
    candles: list[dict[str, datetime | float | int | None]] = []
    closes: list[float] = []
    timestamps: list[datetime] = []
    for index in range(16 * 60 + 1):
        close = 100.0 + (index // 15) * 0.5
        closes.append(close)
        candle_ts = start + timedelta(minutes=index)
        timestamps.append(candle_ts)
        candles.append(
            {
                "date": candle_ts,
                "open": close,
                "high": close + 0.1,
                "low": close - 0.1,
                "close": close,
                "volume": 100,
                "oi": None,
            }
        )
    latest_ts = timestamps[-1]
    refresh_as_of = latest_ts + timedelta(minutes=1)

    try:
        store.write_spot_candles(
            candles=candles,
            symbol="NIFTY",
            instrument_token=256265,
            interval="1m",
        )
        store.refresh_latest_spot_feature(
            symbol="NIFTY",
            instrument_token=256265,
            as_of=refresh_as_of,
        )

        row = store.conn.execute(
            """
            SELECT
                ts, refreshed_at, trend_15m, atr_15m_14,
                range_position_15m, trend_60m, atr_60m_14,
                range_position_60m
            FROM spot_features
            WHERE symbol = ?
            ORDER BY ts DESC
            LIMIT 1
            """,
            ["NIFTY"],
        ).fetchone()

        assert row is not None
        assert row[0] == latest_ts
        assert row[1] == refresh_as_of
        assert row[2] == pytest.approx(closes[-2] / closes[-17] - 1)
        assert row[3] is not None
        assert row[4] == pytest.approx(0.5)
        assert row[5] == pytest.approx(closes[-2] / closes[-62] - 1)
        assert row[6] is not None
        latest_hourly_closes = closes[-61:-1]
        hourly_high = max(value + 0.1 for value in latest_hourly_closes)
        hourly_low = min(value - 0.1 for value in latest_hourly_closes)
        expected_hourly_range_position = (closes[-2] - hourly_low) / (hourly_high - hourly_low)
        assert row[7] == pytest.approx(expected_hourly_range_position)
        assert (
            store.conn.execute(
                """
            SELECT COUNT(*)
            FROM spot_candles
            WHERE symbol = ? AND interval IN ('15m', '60m')
            """,
                ["NIFTY"],
            ).fetchone()[0]
            == 0
        )
    finally:
        store.close()

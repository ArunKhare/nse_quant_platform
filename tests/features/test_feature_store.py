import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from nse_quant.core.models import IntradayShape, MarketFeatures
from nse_quant.features.feature_store import FeatureStore
from nse_quant.persistence.duckdb_store import DuckDBStore


def make_features(ts: datetime, iv: float) -> MarketFeatures:
    return MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        expiry=ts.date() + timedelta(days=7),
        spot=25000.0,
        atm_iv=iv,
        iv_rank=50.0,
        iv_percentile=60.0,
        realized_vol=12.0,
        intraday_shape=IntradayShape.RANGE,
    )


def test_feature_store_diagnostics_preserve_legacy_json_encoding(tmp_path):
    store = DuckDBStore(tmp_path / "feature-diagnostics.duckdb")
    feature_store = FeatureStore(store.conn)
    ts = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)
    diagnostics = {
        "captured_at": ts,
        "notional": Decimal("123.450"),
        "source": "Kite",
    }
    features = MarketFeatures(
        ts=ts,
        underlying="NIFTY",
        expiry=ts.date() + timedelta(days=7),
        spot=25000.0,
        diagnostics=diagnostics,
    )

    try:
        feature_store.save("run-diagnostics", features)
        stored = store.conn.execute("SELECT diagnostics FROM feature_snapshots WHERE underlying = 'NIFTY'").fetchone()[
            0
        ]
        expected = json.dumps(diagnostics, default=str)
        assert stored == expected
        loaded = feature_store.latest("NIFTY")
        assert loaded is not None
        assert loaded.diagnostics == {
            "captured_at": str(ts),
            "notional": "123.450",
            "source": "Kite",
        }
    finally:
        store.close()


def test_feature_store_persists_and_reads(tmp_path):
    store = DuckDBStore(tmp_path / "test.duckdb")
    feature_store = FeatureStore(store.conn)

    base = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)
    features = make_features(base, 15.0)
    feature_store.save("run-1", features)

    feature_store.save("run-2", make_features(base + timedelta(minutes=1), 16.0))

    loaded = feature_store.latest("NIFTY")
    history = feature_store.history("NIFTY")

    assert loaded is not None
    assert loaded.atm_iv == 16.0
    assert loaded.iv_rank == 50.0
    assert loaded.intraday_shape == IntradayShape.RANGE
    assert [item.atm_iv for item in history] == [15.0, 16.0]
    assert all(item.intraday_shape == IntradayShape.RANGE for item in history)

    store.close()


def test_iv_history_orders_values(tmp_path):
    store = DuckDBStore(tmp_path / "test.duckdb")
    feature_store = FeatureStore(store.conn)
    base = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)

    try:
        feature_store.save("run-1", make_features(base, 14.0))
        feature_store.save("run-2", make_features(base + timedelta(minutes=1), 18.0))

        history = store.latest_iv_history("NIFTY")
        assert history == [14.0, 18.0]
    finally:
        store.close()


def test_market_history_reads_respect_as_of_cutoff(tmp_path):
    store = DuckDBStore(tmp_path / "point-in-time.duckdb")
    feature_store = FeatureStore(store.conn)
    first_ts = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)
    later_ts = first_ts + timedelta(minutes=1)
    as_of = first_ts + timedelta(seconds=30)

    for ts, iv in ((first_ts, 14.0), (later_ts, 18.0)):
        feature_store.save(f"run-{iv}", make_features(ts, iv))

    store.write_spot_candles(
        candles=[
            {
                "date": first_ts - timedelta(minutes=1),
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
                "volume": 100,
            },
            {
                "date": first_ts,
                "open": 101.0,
                "high": 102.0,
                "low": 100.0,
                "close": 101.0,
                "volume": 100,
            },
        ],
        symbol="NIFTY",
        instrument_token=256265,
        interval="1m",
    )

    try:
        assert store.latest_iv_history("NIFTY", as_of=as_of) == [14.0]
        assert store.latest_spot_closes(
            256265,
            interval="1m",
            limit=60,
            as_of=as_of,
        ) == [100.0]
    finally:
        store.close()

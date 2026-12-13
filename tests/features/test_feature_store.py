import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import duckdb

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
        stored = store.conn.execute(
            "SELECT diagnostics FROM feature_snapshots WHERE underlying = 'NIFTY'"
        ).fetchone()[0]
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

    store.conn.execute(
        """
        INSERT INTO option_stream VALUES (
            'run', '2026-10-16 10:00:00+00', 'NIFTY', '2026-10-23',
            25000, 'CE', 'NIFTY26OCT25000CE', 1, 75, 25000,
            100, 99, 101, 1000, 10000, 14, NULL, NULL, NULL, NULL,
            'ready', '{}'
        )
        """
    )

    store.conn.execute(
        """
        INSERT INTO option_stream VALUES (
            'run', '2026-10-16 10:01:00+00', 'NIFTY', '2026-10-23',
            25000, 'CE', 'NIFTY26OCT25000CE', 1, 75, 25000,
            100, 99, 101, 1000, 10000, 18, NULL, NULL, NULL, NULL,
            'ready', '{}'
        )
        """
    )

    history = store.latest_iv_history("NIFTY")

    assert history == [14.0, 18.0]
    store.close()


def test_market_history_reads_respect_as_of_cutoff(tmp_path):
    store = DuckDBStore(tmp_path / "point-in-time.duckdb")
    first_ts = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)
    later_ts = first_ts + timedelta(minutes=1)
    as_of = first_ts + timedelta(seconds=30)

    for ts, iv in ((first_ts, 14.0), (later_ts, 18.0)):
        store.conn.execute(
            """
            INSERT INTO option_stream (
                run_id, ts, underlying, expiry, strike, option_type,
                tradingsymbol, instrument_token, lot_size, spot, ltp, bid,
                ask, volume, oi, iv, delta, gamma, vega, theta,
                quote_status, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"run-{iv}", ts, "NIFTY", ts.date() + timedelta(days=7),
                25000.0, "CE", f"NIFTY{iv}CE", int(iv), 75, 25000.0,
                100.0, 99.0, 101.0, 1000, 10000, iv, None, None, None,
                None, "ready", "{}",
            ],
        )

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


LEGACY_FEATURE_SNAPSHOT_SCHEMA = (
    ("feature_id", "VARCHAR"),
    ("ts", "TIMESTAMPTZ"),
    ("run_id", "VARCHAR"),
    ("underlying", "VARCHAR"),
    ("expiry", "DATE"),
    ("spot", "DOUBLE"),
    ("atm_iv", "DOUBLE"),
    ("iv_rank", "DOUBLE"),
    ("iv_percentile", "DOUBLE"),
    ("realized_vol", "DOUBLE"),
    ("iv_rv_spread", "DOUBLE"),
    ("pcr", "DOUBLE"),
    ("total_call_oi", "BIGINT"),
    ("total_put_oi", "BIGINT"),
    ("max_pain", "DOUBLE"),
    ("liquidity_score", "DOUBLE"),
    ("regime", "VARCHAR"),
    ("short_momentum", "DOUBLE"),
    ("straddle_price", "DOUBLE"),
    ("expected_move_pct", "DOUBLE"),
    ("expected_move_points", "DOUBLE"),
    ("diagnostics", "JSON"),
)


def _legacy_feature_store(tmp_path):
    conn = duckdb.connect(str(tmp_path / "legacy-features.duckdb"))
    columns = ", ".join(f'"{name}" {kind}' for name, kind in LEGACY_FEATURE_SNAPSHOT_SCHEMA)
    conn.execute(f"CREATE TABLE feature_snapshots ({columns}, PRIMARY KEY (feature_id))")
    return conn, FeatureStore(conn)


def test_legacy_latest_and_history_return_unknown_without_shape_column(tmp_path):
    conn, feature_store = _legacy_feature_store(tmp_path)
    try:
        ts = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)
        feature_store.save("legacy-run", make_features(ts, 15.0))
        conn.execute("UPDATE feature_snapshots SET regime = 'BULL|NORMAL'")

        latest = feature_store.latest("NIFTY")
        history = feature_store.history("NIFTY")

        assert latest is not None
        assert latest.intraday_shape == IntradayShape.UNKNOWN
        assert len(history) == 1
        assert history[0].intraday_shape == IntradayShape.UNKNOWN
        assert conn.execute("SELECT regime FROM feature_snapshots").fetchone() == ("BULL|NORMAL",)
    finally:
        conn.close()


def test_schema_migration_does_not_backfill_intraday_shape_from_regime(tmp_path):
    path = tmp_path / "legacy-migration.duckdb"
    conn = duckdb.connect(str(path))
    columns = ", ".join(f'"{name}" {kind}' for name, kind in LEGACY_FEATURE_SNAPSHOT_SCHEMA)
    conn.execute(f"CREATE TABLE feature_snapshots ({columns}, PRIMARY KEY (feature_id))")
    feature_store = FeatureStore(conn)
    feature_store.save("legacy-run", make_features(datetime(2026, 10, 16, 10, 0, tzinfo=UTC), 15.0))
    conn.execute("UPDATE feature_snapshots SET regime = 'BULL|NORMAL'")
    conn.close()

    store = DuckDBStore(path)
    try:
        regime, intraday_shape = store.conn.execute("SELECT regime, intraday_shape FROM feature_snapshots").fetchone()
        assert regime == "BULL|NORMAL"
        assert intraday_shape is None
        loaded = FeatureStore(store.conn).latest("NIFTY")
        assert loaded is not None
        assert loaded.intraday_shape == IntradayShape.UNKNOWN
    finally:
        store.close()

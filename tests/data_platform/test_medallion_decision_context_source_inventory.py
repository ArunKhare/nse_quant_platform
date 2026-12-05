from __future__ import annotations

from pathlib import Path

import duckdb

from scripts.inspect.inspect_medallion_decision_context_sources import inspect_sources


def test_source_inventory_is_read_only_and_reports_missing_empty_and_scoped_tables(tmp_path: Path) -> None:
    database = tmp_path / "medallion.duckdb"
    conn = duckdb.connect(str(database))
    try:
        conn.execute("CREATE SCHEMA silver")
        conn.execute(
            """
            CREATE TABLE silver.market_candles_1m (
                symbol VARCHAR,
                candle_ts TIMESTAMPTZ,
                decision_eligibility_asserted BOOLEAN
            )
            """
        )
        conn.execute(
            "INSERT INTO silver.market_candles_1m VALUES "
            "('NIFTY', TIMESTAMPTZ '2026-12-04 10:00:00+05:30', FALSE), "
            "('BANKNIFTY', TIMESTAMPTZ '2026-12-04 10:01:00+05:30', FALSE), "
            "('NIFTY', TIMESTAMPTZ '2026-12-04 10:02:00+05:30', TRUE)"
        )
        conn.execute(
            """
            CREATE TABLE silver.india_vix_eod_history (
                trade_date DATE,
                decision_eligibility_asserted BOOLEAN
            )
            """
        )
        conn.execute(
            "INSERT INTO silver.india_vix_eod_history VALUES (DATE '2026-12-04', FALSE)"
        )
    finally:
        conn.close()

    report = inspect_sources(database=database, symbol="NIFTY")
    assert report["status"] == "INVENTORY_ONLY"
    assert report["acceptance_asserted"] is False
    assert report["decision_eligibility_asserted"] is False
    rows = {(item["schema"], item["table"]): item for item in report["tables"]}
    candles = rows[("silver", "market_candles_1m")]
    assert candles["status"] == "INVENTORIED"
    assert candles["row_count"] == 3
    assert candles["symbol_row_count"] == 2
    assert candles["decision_eligibility_true_count"] == 1
    assert rows[("silver", "india_vix_eod_history")]["status"] == "INVENTORIED"
    assert rows[("silver", "native_option_chain_snapshots")]["status"] == "MISSING"
    assert rows[("gold", "spot_feature_builds")]["status"] == "MISSING"


def test_source_inventory_marks_symbol_scope_empty(tmp_path: Path) -> None:
    database = tmp_path / "medallion.duckdb"
    conn = duckdb.connect(str(database))
    try:
        conn.execute("CREATE SCHEMA gold")
        conn.execute(
            """
            CREATE TABLE gold.spot_feature_builds (
                symbol VARCHAR,
                published_at TIMESTAMPTZ,
                decision_eligibility_asserted BOOLEAN
            )
            """
        )
        conn.execute(
            "INSERT INTO gold.spot_feature_builds VALUES "
            "('BANKNIFTY', TIMESTAMPTZ '2026-12-04 10:00:00+05:30', FALSE)"
        )
    finally:
        conn.close()

    report = inspect_sources(database=database, symbol="NIFTY")
    row = next(
        item for item in report["tables"]
        if item["schema"] == "gold" and item["table"] == "spot_feature_builds"
    )
    assert row["status"] == "EMPTY"
    assert row["row_count"] == 1
    assert row["symbol_row_count"] == 0

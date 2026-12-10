from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from scripts.inspect.inspect_medallion_decision_context_sources import (
    _write_report,
    inspect_sources,
)


def test_inventory_discovers_actual_objects_and_profiles_scope_and_safety(tmp_path: Path) -> None:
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
        # This table is deliberately not in the expected-dataset map.
        conn.execute("CREATE TABLE silver.provider_capture_receipts (receipt_id VARCHAR)")
        conn.execute("INSERT INTO silver.provider_capture_receipts VALUES ('r-1')")
        conn.execute(
            """
            CREATE VIEW silver.candle_inventory_view AS
            SELECT symbol, candle_ts FROM silver.market_candles_1m
            """
        )
    finally:
        conn.close()

    report = inspect_sources(database=database, symbol="NIFTY")
    assert report["status"] == "INVENTORY_CREATED"
    assert report["inventory_version"] == "medallion-database-inventory@1"
    assert report["acceptance_asserted"] is False
    assert report["decision_eligibility_asserted"] is False

    rows = {
        f"{item['schema']}.{item['table']}": item
        for item in report["objects"]
    }
    candles = rows["silver.market_candles_1m"]
    assert candles["status"] == "INVENTORIED"
    assert candles["row_count"] == 3
    assert candles["scope_column"] == "symbol"
    assert candles["symbol_row_count"] == 2
    assert datetime.fromisoformat(candles["latest_timestamp"]).astimezone(UTC) == datetime(
        2026, 12, 4, 4, 32, tzinfo=UTC
    )
    assert candles["decision_eligibility_true_count"] == 1
    assert rows["silver.provider_capture_receipts"]["role"] == "unmapped"
    assert rows["silver.candle_inventory_view"]["object_type"] == "VIEW"
    assert "gold.spot_feature_builds" in {
        item["dataset"] for item in report["missing_expected_datasets"]
    }
    assert report["summary"]["table_count"] == 2
    assert report["summary"]["view_count"] == 1


def test_inventory_is_created_even_when_database_has_no_user_objects(tmp_path: Path) -> None:
    database = tmp_path / "empty-medallion.duckdb"
    conn = duckdb.connect(str(database))
    conn.close()

    report = inspect_sources(database=database, symbol="NIFTY")

    assert report["status"] == "INVENTORY_CREATED"
    assert report["objects"] == []
    assert report["summary"]["object_count"] == 0
    assert report["summary"]["missing_expected_dataset_count"] > 0
    assert report["acceptance_asserted"] is False


def test_inventory_marks_symbol_scope_empty_without_hiding_table(tmp_path: Path) -> None:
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
        item for item in report["objects"]
        if item["schema"] == "gold" and item["table"] == "spot_feature_builds"
    )
    assert row["status"] == "EMPTY"
    assert row["row_count"] == 1
    assert row["symbol_row_count"] == 0


def test_inventory_report_is_written_as_json_without_touching_database(
    tmp_path: Path,
) -> None:
    database = tmp_path / "medallion.duckdb"
    conn = duckdb.connect(str(database))
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE TABLE silver.sample_source (source_id VARCHAR)")
    conn.close()

    report = inspect_sources(database=database, symbol="NIFTY")
    output = tmp_path / "reports" / "source-inventory.json"
    _write_report(output, report, database)

    saved = json.loads(output.read_text(encoding="utf-8"))
    assert saved["status"] == "INVENTORY_CREATED"
    check = duckdb.connect(str(database), read_only=True)
    try:
        schemas = {
            row[0]
            for row in check.execute(
                "SELECT schema_name FROM information_schema.schemata"
            ).fetchall()
        }
        assert "silver" in schemas
        assert "medallion_audit" not in schemas
    finally:
        check.close()

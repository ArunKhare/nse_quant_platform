from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from scripts.migration.reconcile_legacy_spot_candles import parse_interval_map, reconcile


def _databases(tmp_path: Path) -> tuple[Path, Path]:
    legacy_path = tmp_path / "legacy.duckdb"
    owner_path = tmp_path / "medallion.duckdb"
    with duckdb.connect(str(legacy_path)) as conn:
        conn.execute(
            'CREATE TABLE spot_candles (instrument_token BIGINT, symbol VARCHAR, '
            '"interval" VARCHAR, ts TIMESTAMPTZ, open DOUBLE, high DOUBLE, low DOUBLE, '
            '"close" DOUBLE, volume BIGINT, oi BIGINT)'
        )
        conn.execute(
            "INSERT INTO spot_candles VALUES "
            "(123, 'NIFTY', '1minute', TIMESTAMPTZ '2026-11-30 09:15:00+05:30', "
            "100, 102, 99, 101, 0, NULL)"
        )
    with duckdb.connect(str(owner_path)) as conn:
        conn.execute("CREATE SCHEMA silver")
        conn.execute(
            'CREATE TABLE silver.market_candles_1m ('
            'source_observation_id VARCHAR, revision_id VARCHAR, capture_event_id VARCHAR, '
            'envelope_hash VARCHAR, payload_hash VARCHAR, capture_session_id VARCHAR, '
            'source_record_id VARCHAR, source VARCHAR, origin_kind VARCHAR, symbol VARCHAR, '
            'instrument_token BIGINT, "interval" VARCHAR, candle_ts TIMESTAMPTZ, '
            'open DOUBLE, high DOUBLE, low DOUBLE, "close" DOUBLE, volume BIGINT, oi BIGINT, '
            'source_payload BLOB, source_revision VARCHAR, received_at TIMESTAMPTZ, '
            'normalized_at TIMESTAMPTZ, recorded_at TIMESTAMPTZ, job_id VARCHAR, '
            'publication_asserted BOOLEAN, decision_eligibility_asserted BOOLEAN)'
        )
        conn.execute(
            "INSERT INTO silver.market_candles_1m VALUES "
            "('obs', 'rev1', 'event', 'a', 'b', 'session', 'record', 'kite_rest_historical', "
            "'historical_import', 'NIFTY', 123, '1m', "
            "TIMESTAMPTZ '2026-11-30 09:15:00+05:30', 100, 102, 99, 101, 0, NULL, "
            "'{}'::BLOB, 'rev1', current_timestamp, current_timestamp, current_timestamp, "
            "'job', false, false)"
        )
    return legacy_path, owner_path


def test_exact_legacy_candle_reconciliation_passes_without_mutation(tmp_path: Path) -> None:
    legacy, owner = _databases(tmp_path)
    report = reconcile(legacy, owner, {"1minute": "1m"})
    assert report["status"] == "PASS"
    assert report["migration_performed"] is False
    assert report["retirement_authorized"] is False
    result = report["reconciliation"][0]
    assert result["exact_value_match_count"] == 1
    assert result["legacy_unmatched_count"] == 0
    assert result["canonical_unmatched_count"] == 0
    with duckdb.connect(str(legacy), read_only=True) as conn:
        row = conn.execute("SELECT count(*) FROM spot_candles").fetchone()
        assert row is not None
        assert row[0] == 1


def test_reconciliation_reports_value_mismatch_and_unmapped_intervals(tmp_path: Path) -> None:
    legacy, owner = _databases(tmp_path)
    with duckdb.connect(str(owner)) as conn:
        conn.execute("UPDATE silver.market_candles_1m SET close=102")
    report = reconcile(legacy, owner, {"1minute": "1m"})
    assert report["status"] == "REVIEW_REQUIRED"
    assert report["reconciliation"][0]["value_mismatch_count"] == 1
    report = reconcile(legacy, owner, {"other_interval": "1m"})
    assert report["unmapped_intervals"] == ["1minute"]


def test_interval_mapping_rejects_implicit_or_unsupported_mapping() -> None:
    assert parse_interval_map([]) == {}
    with pytest.raises(ValueError, match="INVALID"):
        parse_interval_map(["15minute=15m"])
    with pytest.raises(ValueError, match="INVALID"):
        parse_interval_map(["day=1d"])
    assert parse_interval_map(["1minute=1m"]) == {"1minute": "1m"}


def test_reconciliation_fails_closed_on_missing_canonical_dataset(tmp_path: Path) -> None:
    legacy, owner = _databases(tmp_path)
    with duckdb.connect(str(owner)) as conn:
        conn.execute("DROP TABLE silver.market_candles_1m")
    with pytest.raises(ValueError, match="TARGET_DATASET_NOT_FOUND"):
        reconcile(legacy, owner, {"1minute": "1m"})


def test_inventory_only_run_reports_intervals_without_inventing_mapping(tmp_path: Path) -> None:
    legacy, owner = _databases(tmp_path)
    report = reconcile(legacy, owner, {})
    assert report["status"] == "REVIEW_REQUIRED"
    assert report["legacy_interval_inventory"][0]["interval"] == "1minute"
    assert report["unmapped_intervals"] == ["1minute"]
    assert report["reconciliation"] == []


def test_unrelated_canonical_instruments_do_not_create_target_only_differences(
    tmp_path: Path,
) -> None:
    legacy, owner = _databases(tmp_path)
    with duckdb.connect(str(owner)) as conn:
        conn.execute(
            "INSERT INTO silver.market_candles_1m "
            "SELECT source_observation_id || '-other', revision_id || '-other', "
            "capture_event_id || '-other', envelope_hash, payload_hash, capture_session_id, "
            "source_record_id, source, origin_kind, symbol, 999, \"interval\", candle_ts, "
            "open, high, low, close, volume, oi, source_payload, source_revision, received_at, "
            "normalized_at, recorded_at, job_id, publication_asserted, "
            "decision_eligibility_asserted FROM silver.market_candles_1m "
            "WHERE instrument_token=123"
        )
    report = reconcile(legacy, owner, {"1minute": "1m"})
    assert report["status"] == "PASS"
    assert report["reconciliation"][0]["canonical_row_count"] == 1
    assert report["reconciliation"][0]["canonical_unmatched_count"] == 0

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from nse_quant.data_platform.live_option_stream_bronze import (
    build_live_option_stream_capture_rows,
    PAYLOAD_FORMAT,
    SOURCE,
    option_stream_bronze_path,
    preserve_live_option_stream_snapshot,
)

AT = datetime(2026, 1, 5, 10, 0, tzinfo=UTC)
REVISION = "a" * 40


def _count(conn: duckdb.DuckDBPyConnection, query: str) -> int:
    row = conn.execute(query).fetchone()
    if row is None:
        raise AssertionError("COUNT_QUERY_RETURNED_NO_ROW")
    return int(row[0])


def _settings(root: Path):
    return SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(
                enabled=True,
                root_path=root,
                max_payload_bytes=262_144,
            ),
        )
    )


def _rows():
    return [
        {
            "ts": AT,
            "underlying": "NIFTY",
            "expiry": date(2026, 12, 3),
            "strike": 25_000.0,
            "option_type": "CE",
            "tradingsymbol": "NIFTY26DEC25000CE",
            "instrument_token": 101,
            "lot_size": 75,
            "spot": 25_000.0,
            "ltp": 100.0,
            "bid": 99.0,
            "ask": 101.0,
            "volume": 100,
            "oi": 1_000,
            "iv": 0.2,
            "delta": 0.5,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
            "quote_status": "ready",
            "payload_json": '{"ltp":100}',
        }
    ]


def test_capture_rows_are_built_from_memory_without_operational_store() -> None:
    instrument = SimpleNamespace(
        instrument_token=101,
        strike=25_000.0,
        option_type=SimpleNamespace(value="CE"),
        tradingsymbol="NIFTY26DEC25000CE",
        lot_size=75,
    )
    quote = SimpleNamespace(
        instrument=instrument,
        ltp=100.0,
        bid=99.0,
        ask=101.0,
        volume=100,
        oi=1_000,
        iv=0.2,
        delta=0.5,
        gamma=0.01,
        vega=2.0,
        theta=-1.0,
    )
    snapshot = SimpleNamespace(
        ts=AT,
        underlying="NIFTY",
        expiry=date(2026, 12, 3),
        spot=25_000.0,
        quotes=[quote],
    )

    grouped = build_live_option_stream_capture_rows(
        snapshots=[snapshot],
        ticks={101: {"ltp": 102.0, "bid": 101.0, "ask": 103.0}},
    )

    assert len(grouped) == 1
    expiry, rows = grouped[0]
    assert expiry == date(2026, 12, 3)
    assert rows == [
        {
            "ts": AT,
            "underlying": "NIFTY",
            "expiry": date(2026, 12, 3),
            "strike": 25_000.0,
            "option_type": "CE",
            "tradingsymbol": "NIFTY26DEC25000CE",
            "instrument_token": 101,
            "lot_size": 75,
            "spot": 25_000.0,
            "ltp": 102.0,
            "bid": 101.0,
            "ask": 103.0,
            "volume": 100,
            "oi": 1_000,
            "iv": 0.2,
            "delta": 0.5,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
            "quote_status": "ready",
            "payload_json": '{"ltp": 102.0, "bid": 101.0, "ask": 103.0}',
        }
    ]


def test_capture_rows_reject_naive_snapshot_timestamp() -> None:
    snapshot = SimpleNamespace(
        ts=datetime(2026, 1, 5, 10, 0),
        underlying="NIFTY",
        expiry=date(2026, 12, 3),
        spot=25_000.0,
        quotes=[],
    )
    with pytest.raises(ValueError, match="AWARE_CAPTURE_TIMESTAMP"):
        build_live_option_stream_capture_rows(snapshots=[snapshot], ticks={})


def test_live_option_stream_is_preserved_as_exact_bronze_payload(tmp_path: Path) -> None:
    settings = _settings(tmp_path / "medallion" / "bronze")
    receipt = preserve_live_option_stream_snapshot(
        settings,
        underlying="NIFTY",
        snapshot_ts=AT,
        expiry=date(2026, 12, 3),
        run_id="capture-001",
        rows=_rows(),
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    assert receipt["status"] == "RECORDED"
    assert receipt["origin_kind"] == "live_provider"
    assert receipt["decision_eligibility_asserted"] is False
    assert receipt["row_count"] == 1

    path = option_stream_bronze_path(settings)
    with duckdb.connect(str(path), read_only=True) as conn:
        row = conn.execute(
            """
            SELECT source, capture_session_id, source_record_id, payload_format,
                   origin_kind, payload, payload_hash, envelope_hash
            FROM bronze.event_variants
            WHERE capture_event_id = ? AND envelope_hash = ?
            """,
            [receipt["capture_event_id"], receipt["envelope_hash"]],
        ).fetchone()
        assert row is not None
        assert row[:5] == (
            SOURCE,
            "capture-001",
            receipt["snapshot_id"],
            PAYLOAD_FORMAT,
            "live_provider",
        )
        assert bytes(row[5])
        assert hashlib.sha256(bytes(row[5])).hexdigest() == row[6]
        assert row[7] == receipt["envelope_hash"]
        assert _count(conn, "SELECT count(*) FROM bronze.ingest_batches") == 1


def test_live_option_stream_capture_is_idempotent_for_same_capture_identity(tmp_path: Path) -> None:
    settings = _settings(tmp_path / "bronze")
    args = dict(
        underlying="NIFTY",
        snapshot_ts=AT,
        expiry=date(2026, 12, 3),
        run_id="capture-002",
        rows=_rows(),
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    first = preserve_live_option_stream_snapshot(settings, **args)
    second = preserve_live_option_stream_snapshot(settings, **args)
    assert first["snapshot_id"] == second["snapshot_id"]
    assert first["capture_event_id"] == second["capture_event_id"]
    assert second["status"] == "ALREADY_RECORDED"
    with duckdb.connect(str(option_stream_bronze_path(settings)), read_only=True) as conn:
        assert _count(conn, "SELECT count(*) FROM bronze.event_variants") == 1
        assert _count(conn, "SELECT count(*) FROM medallion_audit.jobs") == 1


def test_live_option_stream_rejects_timestamp_mismatch_before_bronze_write(tmp_path: Path) -> None:
    settings = _settings(tmp_path / "bronze")
    rows = _rows()
    rows[0]["ts"] = datetime(2026, 11, 29, 9, 59, tzinfo=UTC)
    with pytest.raises(ValueError, match="TIMESTAMP_MISMATCH"):
        preserve_live_option_stream_snapshot(
            settings,
            underlying="NIFTY",
            snapshot_ts=AT,
            expiry=date(2026, 12, 3),
            run_id="capture-003",
            rows=rows,
            actor_id="kite_stream",
            code_revision=REVISION,
        )
    assert not option_stream_bronze_path(settings).exists()


def test_live_option_stream_requires_enabled_dedicated_bronze(tmp_path: Path) -> None:
    settings = _settings(tmp_path / "bronze")
    settings.medallion.bronze.enabled = False
    with pytest.raises(ValueError, match="BRONZE_DISABLED"):
        option_stream_bronze_path(settings)

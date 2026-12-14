from __future__ import annotations

import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from nse_quant.data_platform.capture_health import inspect_capture
from nse_quant.data_platform.historical_candle_capture import (
    PAYLOAD_FORMAT,
    _capture_config_hash,
    capture_provider_candles,
    encode_historical_candle,
    iter_historical_candle_ranges,
)
from nse_quant.data_platform.native_kite_capture import verify_sealed_session


def _candle() -> dict[str, Any]:
    return {
        "date": datetime(2026, 11, 30, 10, 0),
        "open": 100.0,
        "high": 102.0,
        "low": 99.0,
        "close": 101.0,
        "volume": 1250,
        "oi": 0,
        "symbol": "NIFTY",
        "interval": "1m",
        "instrument_token": 256265,
    }


def test_encode_preserves_provider_candle_fields_and_ist_timestamp():
    payload, exchange_ts, instrument_ref = encode_historical_candle(
        _candle(),
        expected_symbol="NIFTY",
        expected_instrument_token=256265,
    )
    decoded = json.loads(payload)
    assert decoded["open"] == 100.0
    assert decoded["close"] == 101.0
    assert decoded["date"] == "2026-11-30T10:00:00"
    assert exchange_ts.isoformat() == "2026-11-30T04:30:00+00:00"
    assert instrument_ref == "NSE:NIFTY:256265:1m"


def test_encode_rejects_wrong_symbol_token_or_interval():
    candle = _candle()
    candle["interval"] = "15m"
    with pytest.raises(ValueError, match="SOURCE_IDENTITY_MISMATCH"):
        encode_historical_candle(
            candle,
            expected_symbol="NIFTY",
            expected_instrument_token=256265,
        )


def test_capture_provider_candles_writes_audited_historical_session(tmp_path: Path):
    result = capture_provider_candles(
        journal_root=tmp_path / "journals",
        session_id="historical-session-1",
        candles=[_candle()],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="test-revision",
    )
    assert result["status"] == "CLOSED"
    assert result["record_count"] == 1
    assert result["decision_eligible"] is False
    session = tmp_path / "journals" / "historical-session-1"
    segments = verify_sealed_session(session)
    assert len(segments) == 1
    record = json.loads(segments[0].path.read_text().splitlines()[0])
    assert record["source"] == "kite_rest_historical"
    assert record["origin_kind"] == "historical_import"
    assert record["payload_format"] == PAYLOAD_FORMAT
    assert record["instrument_ref"] == "NSE:NIFTY:256265:1m"


def test_historical_capture_health_uses_historical_source_contract(tmp_path: Path):
    result = capture_provider_candles(
        journal_root=tmp_path / "journals",
        session_id="historical-health-session-1",
        candles=[_candle()],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="test-revision",
    )
    assert result["status"] == "CLOSED"
    report = inspect_capture(tmp_path / "journals" / "historical-health-session-1")
    assert report.status == "CLOSED_VERIFIED"
    assert report.audit_state == "SUCCEEDED"
    assert report.automatic_ingestion_allowed
    assert report.segments[0].complete_records == 1


def test_encode_preserves_provider_daily_candle_identity_and_ist_timestamp():
    candle = {
        "date": datetime(2026, 11, 30),
        "open": 100.0,
        "high": 102.0,
        "low": 99.0,
        "close": 101.0,
        "volume": 1250,
        "oi": 0,
        "symbol": "NIFTY",
        "interval": "day",
        "instrument_token": 256265,
    }
    payload, exchange_ts, instrument_ref = encode_historical_candle(
        candle,
        expected_symbol="NIFTY",
        expected_instrument_token=256265,
        expected_interval="day",
    )
    decoded = json.loads(payload)
    assert decoded["interval"] == "day"
    assert decoded["close"] == 101.0
    assert instrument_ref == "NSE:NIFTY:256265:day"
    assert exchange_ts.tzinfo is not None


def test_capture_provider_daily_candles_writes_separate_interval_session(tmp_path: Path):
    candle = {
        "date": datetime(2026, 11, 30),
        "open": 100.0,
        "high": 102.0,
        "low": 99.0,
        "close": 101.0,
        "volume": 1250,
        "oi": 0,
        "symbol": "NIFTY",
        "interval": "day",
        "instrument_token": 256265,
    }
    result = capture_provider_candles(
        journal_root=tmp_path / "journals",
        session_id="historical-daily-session-1",
        candles=[candle],
        symbol="NIFTY",
        instrument_token=256265,
        actor_id="kite_stream",
        code_revision="test-revision",
        interval="day",
    )
    assert result["status"] == "CLOSED"
    assert result["record_count"] == 1
    session = tmp_path / "journals" / "historical-daily-session-1"
    segments = verify_sealed_session(session)
    assert len(segments) == 1
    record = json.loads(segments[0].path.read_text().splitlines()[0])
    assert record["source"] == "kite_rest_historical"
    assert record["origin_kind"] == "historical_import"
    assert record["instrument_ref"] == "NSE:NIFTY:256265:day"
    assert json.loads(base64.b64decode(record["payload_base64"]))["interval"] == "day"


def test_historical_candle_ranges_cover_full_history_in_provider_sized_chunks():
    start = datetime(2015, 1, 1, tzinfo=UTC)
    end = datetime(2026, 12, 8, tzinfo=UTC)

    chunks = list(iter_historical_candle_ranges(start, end, max_days=60))

    assert chunks[0][0] == start
    assert chunks[-1][1] == end
    assert all(right[0] == left[1] for left, right in zip(chunks, chunks[1:], strict=False))
    assert all(right - left <= timedelta(days=60) for left, right in chunks)
    assert len(chunks) > 60


def test_historical_candle_ranges_reject_naive_or_non_increasing_bounds():
    with pytest.raises(ValueError, match="HISTORICAL_CANDLE_RANGE_INVALID"):
        list(
            iter_historical_candle_ranges(
                datetime(2026, 1, 1),
                datetime(2026, 1, 2, tzinfo=UTC),
                max_days=60,
            )
        )
    with pytest.raises(ValueError, match="HISTORICAL_CANDLE_RANGE_INVALID"):
        list(
            iter_historical_candle_ranges(
                datetime(2026, 1, 2, tzinfo=UTC),
                datetime(2026, 1, 1, tzinfo=UTC),
                max_days=60,
            )
        )


def test_historical_capture_config_hash_tracks_effective_acquisition_settings() -> None:
    base = {
        "historical_request_min_interval_seconds": 0.34,
        "historical_day_chunk_days": 2000,
        "max_in_flight_requests": 1,
    }
    changed = {**base, "historical_request_min_interval_seconds": 0.5}

    first = _capture_config_hash(interval="day", acquisition_config=base)
    repeat = _capture_config_hash(interval="day", acquisition_config=base)
    different = _capture_config_hash(interval="day", acquisition_config=changed)

    assert first == repeat
    assert first != different


def test_historical_capture_config_hash_rejects_secret_or_unknown_fields() -> None:
    with pytest.raises(ValueError, match="UNSUPPORTED_KEYS"):
        _capture_config_hash(
            interval="day",
            acquisition_config={"kite_api_secret": "must-not-be-fingerprinted"},
        )

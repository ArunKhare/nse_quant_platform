from __future__ import annotations

import base64
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from nse_quant.data_platform.historical_candle_capture import (
    PAYLOAD_FORMAT,
    capture_provider_candles,
    encode_historical_candle,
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

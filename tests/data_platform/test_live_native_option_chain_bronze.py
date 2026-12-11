from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.data_platform.live_native_option_chain_bronze import (
    build_live_native_option_chain_capture_records,
    preserve_live_native_option_chain_snapshots,
)
from nse_quant.data_platform.live_option_stream_bronze import build_live_option_stream_capture_rows
from nse_quant.data_platform.native_option_chain_snapshot_bronze import read_recording_bytes
from nse_quant.market_data.normalizer import normalize_tick

AT = datetime(2026, 1, 5, 10, 0, tzinfo=UTC)
REVISION = "c" * 40


def _settings(root: Path):
    return SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(enabled=True, root_path=root / "bronze"),
            silver=SimpleNamespace(enabled=True, root_path=root / "silver"),
        )
    )


def _snapshot() -> ChainSnapshot:
    instrument = Instrument(
        tradingsymbol="NIFTY26DEC25000CE",
        instrument_token=101,
        underlying="NIFTY",
        expiry=date(2026, 12, 3),
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    quote = OptionQuote(
        instrument_token=101,
        instrument=instrument,
        ltp=100.0,
        bid=99.0,
        ask=101.0,
        volume=100,
        oi=1_000,
        exchange_ts=AT,
        trade_ts=AT,
        received_at=AT,
    )
    return ChainSnapshot(
        ts=AT,
        underlying="NIFTY",
        spot=25_000.0,
        expiry=date(2026, 12, 3),
        quotes=[quote],
        is_market_open=True,
    )


def test_native_and_enriched_capture_share_exact_provider_quote_fields() -> None:
    snapshot = _snapshot()
    raw_tick: dict[str, Any] = {
        "instrument_token": 101,
        "last_price": 102.0,
        "depth": {"buy": [{"price": 101.0}], "sell": [{"price": 103.0}]},
        "volume_traded": 120,
        "oi": 1_200,
        "exchange_timestamp": AT,
        "last_trade_time": AT,
    }
    ticks = {101: normalize_tick(raw_tick, AT).model_dump(mode="json")}
    # Match the production cycle: _refresh_snapshot_quotes applies the latest
    # normalized tick marks to the snapshot before either codec is built.
    quote = snapshot.quotes[0]
    quote.ltp = ticks[101]["ltp"]
    quote.bid = ticks[101]["bid"]
    quote.ask = ticks[101]["ask"]
    quote.volume = ticks[101]["volume"]
    quote.oi = ticks[101]["oi"]

    native_payload, _, _, _ = build_live_native_option_chain_capture_records(
        snapshots=[snapshot],
        run_id="native-parity-001",
        ticks=ticks,
    )[0]
    native = json.loads(native_payload)["snapshot"]
    legacy_groups = build_live_option_stream_capture_rows(
        snapshots=[snapshot],
        ticks=ticks,
    )
    assert len(legacy_groups) == 1
    expiry, rows = legacy_groups[0]
    assert expiry == snapshot.expiry
    assert len(rows) == 1
    legacy = rows[0]
    native_quote = native["quotes"][0]
    instrument = native_quote["instrument"]

    assert native["ts"] == legacy["ts"].isoformat()
    assert native["underlying"] == legacy["underlying"]
    assert native["spot"] == legacy["spot"]
    assert native["expiry"] == legacy["expiry"].isoformat()
    assert instrument == {
        "tradingsymbol": legacy["tradingsymbol"],
        "instrument_token": legacy["instrument_token"],
        "underlying": legacy["underlying"],
        "expiry": legacy["expiry"].isoformat(),
        "strike": legacy["strike"],
        "option_type": legacy["option_type"],
        "lot_size": legacy["lot_size"],
    }
    for field in ("ltp", "bid", "ask", "volume", "oi"):
        assert native_quote[field] == legacy[field]

    normalized_tick = json.loads(legacy["payload_json"])
    for field in ("exchange_ts", "trade_ts", "received_at"):
        normalized_clock = datetime.fromisoformat(normalized_tick[field].replace("Z", "+00:00"))
        assert datetime.fromisoformat(native_quote[field]).astimezone(UTC) == normalized_clock.astimezone(UTC)
    assert datetime.fromisoformat(native_quote["received_at"]).astimezone(UTC) == AT

    # The legacy payload_json is the normalized tick-state document, not the
    # original decoded Kite tick. The original decoded provider tick is
    # journaled separately by RawFrameJournalWorker.
    assert normalized_tick["ltp"] == raw_tick["last_price"]
    assert normalized_tick["bid"] == raw_tick["depth"]["buy"][0]["price"]
    assert normalized_tick["ask"] == raw_tick["depth"]["sell"][0]["price"]
    assert normalized_tick["volume"] == raw_tick["volume_traded"]

    # These fields are intentionally legacy-derived analytics, not provider
    # observations. They must not be required in native quote Bronze/Silver.
    assert {"iv", "delta", "gamma", "vega", "theta"} <= set(legacy)
    assert not ({"iv", "delta", "gamma", "vega", "theta"} & set(native_quote))


def test_live_native_option_chain_is_recorded_with_exact_raw_quote_pins(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    snapshot = _snapshot()
    journal_record = build_live_native_option_chain_capture_records(
        snapshots=[snapshot],
        run_id="native-live-001",
        ticks={101: {"exchange_ts": AT, "trade_ts": AT, "received_at": AT}},
    )[0]
    receipts = preserve_live_native_option_chain_snapshots(
        settings,
        snapshots=[snapshot],
        run_id="native-live-001",
        ticks={101: {"exchange_ts": AT, "trade_ts": AT, "received_at": AT}},
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt["status"] == "RECORDED"
    assert receipt["origin_kind"] == "live_provider"
    assert receipt["decision_eligibility_asserted"] is False

    bronze_path = tmp_path / "bronze" / "native_iv30" / "option_chain_bronze.duckdb"
    with duckdb.connect(str(bronze_path), read_only=True) as bronze:
        fingerprint, raw = read_recording_bytes(
            bronze,
            source_label=receipt["source_label"],
            snapshot_id=receipt["snapshot_id"],
            capture_event_id=receipt["capture_event_id"],
            envelope_hash=receipt["envelope_hash"],
        )
        assert fingerprint == receipt["recording_fingerprint"]
        assert raw == journal_record[0]
        assert raw
        assert bronze.execute(
            "SELECT origin_kind FROM bronze.event_variants WHERE capture_event_id=?",
            [receipt["capture_event_id"]],
        ).fetchone() == ("live_provider",)


def test_live_native_option_chain_capture_retries_are_exact_and_idempotent(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    args = {
        "snapshots": [_snapshot()],
        "run_id": "native-live-002",
        "ticks": {},
        "actor_id": "kite_stream",
        "code_revision": REVISION,
    }
    first = preserve_live_native_option_chain_snapshots(settings, **args)
    second = preserve_live_native_option_chain_snapshots(settings, **args)
    assert first[0]["snapshot_id"] == second[0]["snapshot_id"]
    assert second[0]["status"] == "ALREADY_RECORDED"


def test_live_native_option_chain_rejects_naive_quote_clock_before_write(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    snapshot = _snapshot()
    snapshot.quotes[0].received_at = datetime(2026, 11, 29, 10, 0)
    try:
        preserve_live_native_option_chain_snapshots(
            settings,
            snapshots=[snapshot],
            run_id="native-live-003",
            ticks={},
            actor_id="kite_stream",
            code_revision=REVISION,
        )
    except ValueError as exc:
        assert "MUST_BE_AWARE" in str(exc)
    else:
        raise AssertionError("naive quote clock must be rejected")
    assert not (tmp_path / "bronze" / "native_iv30" / "option_chain_bronze.duckdb").exists()

def test_native_option_chain_capture_builder_emits_exact_codec_payload_without_database_io(
    tmp_path: Path,
) -> None:
    records = build_live_native_option_chain_capture_records(
        snapshots=[_snapshot()],
        run_id="native-journal-001",
        ticks={},
    )
    assert len(records) == 1
    payload, received_at, payload_format, instrument_ref = records[0]
    assert received_at == AT
    assert payload_format == "native-option-chain-snapshot@1"
    assert instrument_ref == "NIFTY:2026-12-03"
    assert not (tmp_path / "bronze").exists()
    assert b'"source_label":"kite_live_option_chain:native-journal-001:' in payload
    assert b'"underlying":"NIFTY"' in payload


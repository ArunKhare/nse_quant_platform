from datetime import UTC, date, datetime, timedelta

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.market_data.kite_stream import _market_state_payload
from nse_quant.persistence.store_factory import open_market_data_store


def _snapshot(expiry: date, token: int, ts: datetime) -> ChainSnapshot:
    instrument = Instrument(
        tradingsymbol=f"NIFTY{expiry:%y%m%d}{token}CE",
        instrument_token=token,
        underlying="NIFTY",
        expiry=expiry,
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    quote = OptionQuote(
        instrument=instrument,
        instrument_token=token,
        ltp=100.0,
        bid=99.0,
        ask=101.0,
        volume=100,
        oi=1_000,
        iv=0.20,
        delta=0.50,
        gamma=0.01,
        vega=2.0,
        theta=-1.0,
    )
    return ChainSnapshot(
        run_id="capture-run",
        ts=ts,
        underlying="NIFTY",
        spot=25_000.0,
        expiry=expiry,
        quotes=[quote],
    )


def _seed_complete_capture(store, source_ts: datetime) -> list[ChainSnapshot]:
    snapshots = [
        _snapshot(date(2026, 12, 3), 101, source_ts),
        _snapshot(date(2026, 12, 10), 102, source_ts),
    ]
    for snapshot in snapshots:
        store.write_option_stream("capture-run", snapshot, {})
    store.write_chain_snapshot_summary(run_id="capture-run", snapshots=snapshots)
    store.write_spot_candles(
        candles=[
            {
                "date": source_ts - timedelta(minutes=1),
                "open": 24_990.0,
                "high": 25_010.0,
                "low": 24_980.0,
                "close": 25_000.0,
                "volume": 0,
                "oi": None,
            }
        ],
        symbol="NIFTY",
        instrument_token=256265,
        interval="1m",
    )
    store.refresh_latest_spot_feature(
        symbol="NIFTY",
        instrument_token=256265,
        as_of=source_ts,
    )
    return snapshots


def test_market_state_payload_requires_chain_and_spot_completeness(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    source_ts = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    try:
        snapshots = _seed_complete_capture(store, source_ts)
        payload = _market_state_payload(
            store=store,
            run_id="capture-run",
            symbol="NIFTY",
            spot_token=256265,
            snapshots=snapshots,
            ticks={
                256265: {
                    "ltp": 25_000.0,
                    "received_at": source_ts.isoformat(),
                    "volume": 0,
                }
            },
            connected=True,
            source_ts=source_ts,
            max_age_seconds=300,
        )

        assert payload["complete"] is True
        assert payload["artifact_scope"] == "live_capture_observation"
        assert payload["decision_eligibility_asserted"] is False
        assert payload["completeness"]["chain"]["expiry_count"] == 2
        assert payload["completeness"]["chain"]["quote_count"] == 2
        assert payload["spot"]["latest_feature"]["symbol"] == "NIFTY"
        assert len(payload["option_chain"]) == 2
    finally:
        store.close()


def test_market_state_payload_is_incomplete_without_completed_spot_bar(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    source_ts = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    snapshots = [
        _snapshot(date(2026, 12, 3), 101, source_ts),
        _snapshot(date(2026, 12, 10), 102, source_ts),
    ]
    try:
        for snapshot in snapshots:
            store.write_option_stream("capture-run", snapshot, {})
        store.write_chain_snapshot_summary(run_id="capture-run", snapshots=snapshots)

        payload = _market_state_payload(
            store=store,
            run_id="capture-run",
            symbol="NIFTY",
            spot_token=256265,
            snapshots=snapshots,
            ticks={
                256265: {
                    "ltp": 25_000.0,
                    "received_at": source_ts.isoformat(),
                    "volume": 0,
                }
            },
            connected=True,
            source_ts=source_ts,
            max_age_seconds=300,
        )

        assert payload["complete"] is False
        assert payload["completeness"]["chain"]["complete"] is True
        assert payload["completeness"]["spot"]["complete"] is False
    finally:
        store.close()

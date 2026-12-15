from datetime import UTC, date, datetime, timedelta
from typing import Any

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.market_data.kite_stream import (
    _build_capture_shutdown_diagnostic,
    _market_state_payload,
    _persist_option_feature_snapshot,
    _submit_capture_intake_native_option_chain,
    _submit_capture_intake_ticks,
)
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
    _persist_option_feature_snapshot(
        store=store,
        run_id="capture-run",
        snapshots=snapshots,
        spot_token=256265,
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
        assert payload["option_features"]["underlying"] == "NIFTY"
        assert payload["completeness"]["option_features"]["complete"] is True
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


def test_kite_capture_owner_persists_option_features_for_exact_chain_batch(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    source_ts = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    try:
        snapshots = _seed_complete_capture(store, source_ts)
        feature_id = _persist_option_feature_snapshot(
            store=store,
            run_id="capture-run",
            snapshots=snapshots,
            spot_token=256265,
        )

        row = store.conn.execute(
            """
            SELECT feature_id, ts, expiry, atm_iv
            FROM feature_snapshots
            WHERE run_id = ?
            """,
            ["capture-run"],
        ).fetchone()

        assert feature_id is not None
        assert row is not None
        assert row[0] == feature_id
        assert row[1] == source_ts
        assert row[2] == min(snapshot.expiry for snapshot in snapshots)
        assert row[3] is not None
    finally:
        store.close()


def test_kite_capture_owner_does_not_publish_option_features_for_incomplete_chain(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    source_ts = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    snapshots = [
        _snapshot(date(2026, 12, 3), 101, source_ts),
        _snapshot(date(2026, 12, 10), 102, source_ts),
    ]
    for snapshot in snapshots:
        for quote in snapshot.quotes:
            quote.iv = None
            quote.delta = None
            quote.gamma = None
            quote.vega = None
            quote.theta = None
        store.write_option_stream("capture-run", snapshot, {})
    store.write_chain_snapshot_summary(run_id="capture-run", snapshots=snapshots)

    try:
        feature_id = _persist_option_feature_snapshot(
            store=store,
            run_id="capture-run",
            snapshots=snapshots,
            spot_token=256265,
        )
        assert feature_id is None
        assert store.conn.execute("SELECT COUNT(*) FROM feature_snapshots").fetchone()[0] == 0
    finally:
        store.close()


def test_market_state_payload_rejects_old_candle_even_when_feature_refresh_is_recent(tmp_path) -> None:
    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    source_ts = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    try:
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
                    "date": source_ts - timedelta(minutes=20),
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
        _persist_option_feature_snapshot(
            store=store,
            run_id="capture-run",
            snapshots=snapshots,
            spot_token=256265,
        )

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
        assert payload["completeness"]["spot"]["feature_age_seconds"] == 0
        assert payload["completeness"]["spot"]["feature_source_age_seconds"] == 1_200
        assert payload["completeness"]["spot"]["feature_refreshed_at"] == source_ts.isoformat()
        assert payload["completeness"]["spot"]["candle_age_seconds"] == 1_200
        assert payload["completeness"]["spot"]["complete"] is False
    finally:
        store.close()


def test_kite_tick_callback_handoff_submits_each_decoded_tick_without_waiting():
    class Intake:
        def __init__(self) -> None:
            self.items: list[tuple[dict[str, Any], datetime, str]] = []

        def submit_tick(self, tick: dict[str, Any], *, received_at: datetime, instrument_ref: str) -> bool:
            self.items.append((tick, received_at, instrument_ref))
            return True

    intake = Intake()
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    ticks: list[dict[str, Any]] = [
        {"instrument_token": 101, "last_price": 100.0},
        {"instrument_token": 102, "last_price": 200.0},
    ]
    _submit_capture_intake_ticks(
        intake,
        ticks,
        received_at=received_at,
        instrument_refs_by_token={101: "NSE:NIFTY:SPOT:101", 102: "NSE:NIFTY:SPOT:102"},
    )
    assert intake.items == [
        (ticks[0], received_at, "NSE:NIFTY:SPOT:101"),
        (ticks[1], received_at, "NSE:NIFTY:SPOT:102"),
    ]


def test_kite_tick_callback_handoff_is_optional():
    _submit_capture_intake_ticks(
        None,
        [{"instrument_token": 101}],
        received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
        instrument_refs_by_token={},
    )

def test_native_option_chain_capture_is_submitted_per_expiry_to_journal_intake():
    class Intake:
        def __init__(self) -> None:
            self.items: list[dict[str, Any]] = []

        def submit_observation(self, payload: bytes, **kwargs: Any) -> bool:
            self.items.append({"payload": payload, **kwargs})
            return True

        def mark_failed(self, reason: str) -> None:
            raise AssertionError(f"Unexpected capture failure: {reason}")

    source_ts = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    snapshots = [
        _snapshot(date(2026, 12, 3), 101, source_ts),
        _snapshot(date(2026, 12, 10), 102, source_ts),
    ]
    for snapshot in snapshots:
        snapshot.quotes[0].received_at = source_ts
        snapshot.quotes[0].exchange_ts = source_ts
        snapshot.quotes[0].trade_ts = source_ts

    intake = Intake()
    submitted = _submit_capture_intake_native_option_chain(
        intake,
        snapshots=snapshots,
        run_id="capture-run",
        ticks={},
    )

    assert submitted == 2
    assert [item["payload_format"] for item in intake.items] == [
        "native-option-chain-snapshot@1",
        "native-option-chain-snapshot@1",
    ]
    assert [item["instrument_ref"] for item in intake.items] == [
        "NIFTY:2026-12-03",
        "NIFTY:2026-12-10",
    ]
    assert all(item["received_at"] == source_ts for item in intake.items)


def test_native_option_chain_capture_handoff_is_optional():
    assert _submit_capture_intake_native_option_chain(
        None,
        snapshots=[],
        run_id="capture-run",
        ticks={},
    ) == 0



def test_capture_shutdown_diagnostic_keeps_stream_and_writer_failures_distinct() -> None:
    recorded_at = datetime(2026, 12, 15, 7, 0, tzinfo=UTC)
    payload = _build_capture_shutdown_diagnostic(
        session_id="capture-session",
        recorded_at=recorded_at,
        stream_status="failed",
        stream_exit_reason="DISCONNECTED",
        stream_fault_code="UNEXPECTED_DISCONNECT",
        stream_fault_occurred_at="2026-12-15T06:59:59+00:00",
        connected_at_shutdown=False,
        capture_intake={
            "status": "CLOSED",
            "submitted": 100,
            "durable": 100,
            "pending": 0,
            "rejected": 0,
            "last_error": None,
            "worker_failed": False,
            "worker_closed": True,
            "close_succeeded": True,
        },
    )

    assert payload["diagnostic_version"] == 1
    assert payload["stream"]["fault_code"] == "UNEXPECTED_DISCONNECT"
    assert payload["stream"]["exit_reason"] == "DISCONNECTED"
    assert payload["capture_intake"]["close_succeeded"] is True
    assert payload["capture_intake"]["worker_failed"] is False
    assert payload["capture_intake"]["durable"] == payload["capture_intake"]["submitted"]
    assert payload["decision_eligibility_asserted"] is False

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

from nse_quant.core.constants import IST
from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.core.settings import get_settings
from nse_quant.execution.broker import PaperBroker
from nse_quant.market_data.market_state_history import (
    MarketStateHistoryError,
    publish_market_state_history,
    read_market_state_history_manifest,
)
from nse_quant.market_data.replay_provider import ReplayMarketDataProvider
from nse_quant.market_data.snapshot_market_data_store import (
    open_market_state_snapshot_store,
)
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_market_data_store,
    open_paper_orders_store,
)
from nse_quant.strategy.decision_loop import DecisionLoop


def _seed_market_data(store, source_ts: datetime, near_expiry: date) -> None:
    symbol = "NIFTY"
    spot_token = 256265
    prior_ts = source_ts - timedelta(seconds=1)
    instrument = Instrument(
        tradingsymbol=f"NIFTY{near_expiry:%y%m%d}25000CE",
        instrument_token=101,
        underlying=symbol,
        expiry=near_expiry,
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    quote = OptionQuote(
        instrument=instrument,
        instrument_token=101,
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
    snapshot = ChainSnapshot(
        run_id="history-run",
        ts=prior_ts,
        underlying=symbol,
        spot=25_000.0,
        expiry=near_expiry,
        quotes=[quote],
    )
    store.write_option_stream("history-run", snapshot, {})

    session_date = source_ts.astimezone(IST).date()
    session_start = datetime.combine(session_date, time.min, tzinfo=IST)
    historical_candles = [
        {
            "date": session_start - timedelta(days=1, minutes=10 - index),
            "open": 24_990.0 + index,
            "high": 25_010.0 + index,
            "low": 24_980.0 + index,
            "close": 25_000.0 + index,
            "volume": 100 + index,
            "oi": None,
        }
        for index in range(10)
    ]
    current_candles = [
        {
            "date": source_ts - timedelta(minutes=10 - index),
            "open": 25_000.0 + index,
            "high": 25_010.0 + index,
            "low": 24_990.0 + index,
            "close": 25_005.0 + index,
            "volume": 200 + index,
            "oi": None,
        }
        for index in range(10)
    ]
    store.write_spot_candles(
        candles=historical_candles + current_candles,
        symbol=symbol,
        instrument_token=spot_token,
        interval="1m",
    )
    previous_trade_date = session_date - timedelta(days=1)
    store.write_spot_candles(
        candles=[
            {
                "date": datetime.combine(
                    previous_trade_date,
                    time(10, 0),
                    tzinfo=UTC,
                ),
                "open": 24_900.0,
                "high": 25_100.0,
                "low": 24_800.0,
                "close": 25_000.0,
                "volume": 100_000,
                "oi": None,
            }
        ],
        symbol=symbol,
        instrument_token=spot_token,
        interval="day",
    )
    historical_iv_ts = prior_ts - timedelta(days=1)
    store.conn.execute(
        """
        INSERT INTO underlying_iv_observations (
            ts, underlying, expiry, iv, spot, source
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        [historical_iv_ts, symbol, near_expiry, 0.19, 25_000.0, "historical_bootstrap"],
    )
    rv_trade_date = store.conn.execute(
        "SELECT CAST(? AS DATE)",
        [historical_iv_ts],
    ).fetchone()[0]
    store.write_daily_rv_observation(
        symbol=symbol,
        trading_date=rv_trade_date,
        rv=0.15,
        observation_count=375,
    )

    store.conn.execute(
        """
        INSERT INTO spot_features (
            symbol, ts, close, return_1m, rv_1m_30, atr_1m_14,
            vwap_1m, vwap_distance_1m, volume_zscore_1m_30,
            trend_15m, atr_15m_14, range_position_15m,
            trend_60m, atr_60m_14, range_position_60m, refreshed_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            symbol,
            prior_ts,
            25_000.0,
            0.001,
            0.01,
            10.0,
            25_000.0,
            0.0,
            0.5,
            0.2,
            12.0,
            0.7,
            0.3,
            15.0,
            0.8,
            source_ts,
        ],
    )
    store.conn.execute(
        """
        INSERT INTO feature_snapshots (
            feature_id, ts, run_id, underlying, expiry, spot, atm_iv,
            iv_rank, iv_percentile, realized_vol, iv_rv_spread, pcr,
            total_call_oi, total_put_oi, max_pain, liquidity_score,
            regime, short_momentum, straddle_price, expected_move_pct,
            expected_move_points, diagnostics, intraday_shape
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            "prior-feature",
            prior_ts,
            "history-run",
            symbol,
            near_expiry,
            25_000.0,
            0.20,
            0.5,
            0.5,
            0.15,
            0.05,
            1.0,
            100_000,
            110_000,
            25_000.0,
            0.9,
            "NORMAL",
            0.01,
            200.0,
            0.01,
            250.0,
            json.dumps({"source": "test"}),
            "balanced",
        ],
    )
    store.conn.execute(
        """
        INSERT INTO market_regimes (
            symbol, ts, trend_regime, volatility_regime, iv_regime,
            regime, features, regime_vocabulary
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            symbol,
            prior_ts - timedelta(days=1),
            "BULL",
            "NORMAL",
            "LOW",
            "BULL|NORMAL",
            json.dumps({"trend": "BULL"}),
            "legacy_daily_v0",
        ],
    )
    store.conn.execute(
        """
        INSERT INTO regime_policies (
            policy_id, symbol, train_start, train_end, test_start, test_end,
            allowed_regimes, regime_metrics, selection_status, risk_limits,
            created_at, regime_vocabulary
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            "policy-1",
            symbol,
            date(2025, 1, 1),
            date(2025, 6, 30),
            date(2025, 7, 1),
            date(2027, 12, 31),
            json.dumps(["BULL|NORMAL"]),
            json.dumps({"BULL|NORMAL": {"sharpe": 1.2}}),
            "SELECTED",
            json.dumps({"BULL|NORMAL": {"max_risk": 0.02}}),
            prior_ts - timedelta(days=1),
            "canonical_v1",
        ],
    )


def _publish(store, root: Path, source_ts: datetime, near_expiry: date) -> dict:
    return publish_market_state_history(
        store,
        root,
        symbol="NIFTY",
        spot_instrument_token=256265,
        near_expiry=near_expiry,
        source_ts=source_ts,
    )


def test_publish_and_open_immutable_market_state_history(tmp_path: Path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    try:
        _seed_market_data(store, source_ts, near_expiry)
        reference = _publish(store, root, source_ts, near_expiry)
        now = datetime.now(UTC) + timedelta(seconds=1)
        manifest = read_market_state_history_manifest(
            root,
            reference,
            max_age_seconds=30,
            now=now,
        )

        assert manifest["complete"] is True
        assert manifest["decision_eligibility_asserted"] is False
        assert manifest["resampler_version"] == "utc_1m_bar_end_wall_clock_bucket_v2"
        assert manifest["datasets"]["spot_candles_1m"]["row_count"] == 20
        assert manifest["datasets"]["spot_candles_day"]["row_count"] == 1
        assert manifest["datasets"]["option_stream_prior"]["row_count"] == 1
        assert manifest["datasets"]["feature_snapshots_prior"]["row_count"] == 1
        assert manifest["source_counts"]["option_iv_observations_inclusive"] == 1
        assert manifest["source_counts"]["option_iv_days_inclusive"] == 1
        assert manifest["source_counts"]["iv_rv_aligned_observations_inclusive"] == 1
        assert manifest["history_coverage"]["spot_1m"]["available_source_rows"] == 20
        assert manifest["history_coverage"]["spot_1m"]["har_source_rows_available"] >= 10
        assert manifest["history_coverage"]["spot_1m"]["published_rows"] == 20
        assert manifest["history_coverage"]["spot_1m"]["har_truncated"] is False
        assert manifest["history_coverage"]["option_iv_availability"]["sufficient"] is False
        assert manifest["history_coverage"]["iv_rv_alignment"]["sufficient"] is False

        snapshot = {
            "complete": True,
            "artifact_scope": "live_capture_observation",
            "source_ts": source_ts.isoformat(),
            "decision_eligibility_asserted": False,
            "history_manifest": reference,
            "capture": {
                "symbol": "NIFTY",
                "spot_instrument_token": 256265,
            },
        }
        snapshot_store = open_market_state_snapshot_store(
            root,
            snapshot,
            max_age_seconds=30,
            now=now,
        )
        try:
            assert snapshot_store.latest_iv_history("NIFTY") == [0.20]
            assert (
                snapshot_store.count_option_iv_observations(
                    symbol="NIFTY",
                    as_of=source_ts + timedelta(seconds=1),
                )
                == 1
            )
            assert (
                snapshot_store.count_option_iv_days(
                    symbol="NIFTY",
                    as_of=source_ts + timedelta(seconds=1),
                )
                == 1
            )
            assert (
                snapshot_store.count_aligned_iv_rv_observations(
                    symbol="NIFTY",
                    as_of=source_ts + timedelta(seconds=1),
                )
                == 1
            )
            assert snapshot_store.latest_spot_closes(
                256265,
                interval="1m",
                limit=3,
            ) == [25_012.0, 25_013.0, 25_014.0]
            prior_spot_closes = snapshot_store.latest_spot_closes(
                256265,
                interval="1m",
                limit=60,
                as_of=source_ts - timedelta(minutes=5),
            )
            assert prior_spot_closes[-5:] == [
                25_005.0,
                25_006.0,
                25_007.0,
                25_008.0,
                25_009.0,
            ]
            assert (
                snapshot_store.latest_iv_history(
                    "NIFTY",
                    as_of=source_ts - timedelta(seconds=2),
                )
                == []
            )
            with pytest.raises(
                MarketStateHistoryError,
                match="snapshot_history_as_of_after_source_watermark",
            ):
                snapshot_store.latest_spot_closes(
                    256265,
                    interval="1m",
                    as_of=source_ts + timedelta(seconds=1),
                )
            assert snapshot_store.get_market_regime_as_of("NIFTY", source_ts)["regime"] == "BULL|NORMAL"
            assert snapshot_store.latest_regime_policy("NIFTY", source_ts)["policy_id"] == "policy-1"
            assert (
                len(
                    snapshot_store.completed_one_minute_candles(
                        instrument_token=256265,
                        start=source_ts - timedelta(days=2),
                        before=datetime.combine(
                            source_ts.astimezone(IST).date(),
                            time.min,
                            tzinfo=IST,
                        ),
                        limit=20,
                    )
                )
                >= 10
            )
            assert (
                len(
                    snapshot_store.completed_daily_closes(
                        instrument_token=256265,
                        before=datetime.combine(
                            source_ts.astimezone(IST).date(),
                            time.min,
                            tzinfo=IST,
                        ),
                        limit=5,
                    )
                )
                == 1
            )
            event_table_count = snapshot_store.conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_name = 'market_events'
                """
            ).fetchone()[0]
            assert event_table_count == 0
        finally:
            snapshot_store.close()
    finally:
        store.close()


def test_history_manifest_rejects_tampered_parquet(tmp_path: Path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    try:
        _seed_market_data(store, source_ts, near_expiry)
        reference = _publish(store, root, source_ts, near_expiry)
        manifest = json.loads((root / reference["manifest_path"]).read_text(encoding="utf-8"))
        artifact = root / manifest["datasets"]["option_iv_history"]["files"][0]["path"]
        artifact.write_bytes(artifact.read_bytes() + b"tampered")

        with pytest.raises(
            MarketStateHistoryError,
            match="history_artifact_size_mismatch|history_artifact_hash_mismatch",
        ):
            read_market_state_history_manifest(
                root,
                reference,
                max_age_seconds=30,
                now=datetime.now(UTC) + timedelta(seconds=1),
            )
    finally:
        store.close()


def test_history_manifest_rejects_path_escape_and_stale_source(tmp_path: Path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    try:
        _seed_market_data(store, source_ts, near_expiry)
        reference = _publish(store, root, source_ts, near_expiry)

        escaped = dict(reference, manifest_path="../outside.json")
        with pytest.raises(MarketStateHistoryError, match="artifact_path_outside_root"):
            read_market_state_history_manifest(
                root,
                escaped,
                max_age_seconds=30,
                now=datetime.now(UTC) + timedelta(seconds=1),
            )

        with pytest.raises(MarketStateHistoryError, match="stale_market_state_history"):
            read_market_state_history_manifest(
                root,
                reference,
                max_age_seconds=0.1,
                now=datetime.now(UTC) + timedelta(seconds=1),
            )
    finally:
        store.close()


def test_snapshot_history_counts_reject_as_of_before_source_watermark(tmp_path: Path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.date() + timedelta(days=5)
    root = tmp_path / "market_state"
    try:
        _seed_market_data(store, source_ts, near_expiry)
        reference = _publish(store, root, source_ts, near_expiry)
        now = datetime.now(UTC) + timedelta(seconds=1)
        snapshot_store = open_market_state_snapshot_store(
            root,
            {
                "complete": True,
                "artifact_scope": "live_capture_observation",
                "source_ts": source_ts.isoformat(),
                "decision_eligibility_asserted": False,
                "history_manifest": reference,
                "capture": {"symbol": "NIFTY", "spot_instrument_token": 256265},
            },
            max_age_seconds=30,
            now=now,
        )
        try:
            with pytest.raises(MarketStateHistoryError, match="snapshot_history_as_of_before_source_watermark"):
                snapshot_store.count_option_iv_observations(
                    symbol="NIFTY",
                    as_of=source_ts - timedelta(seconds=1),
                )
        finally:
            snapshot_store.close()
    finally:
        store.close()


def test_history_publisher_reuses_unchanged_monthly_partitions(tmp_path: Path) -> None:
    store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    try:
        _seed_market_data(store, source_ts, near_expiry)
        first = _publish(store, root, source_ts, near_expiry)
        second = _publish(store, root, source_ts, near_expiry)

        first_manifest = json.loads((root / first["manifest_path"]).read_text(encoding="utf-8"))
        second_manifest = json.loads((root / second["manifest_path"]).read_text(encoding="utf-8"))
        first_files = first_manifest["datasets"]["spot_candles_1m"]["files"]
        second_files = second_manifest["datasets"]["spot_candles_1m"]["files"]

        assert [item["path"] for item in first_files] == [item["path"] for item in second_files]
        assert [item["sha256"] for item in first_files] == [item["sha256"] for item in second_files]
        assert first["manifest_id"] != second["manifest_id"]
    finally:
        store.close()


def test_decision_loop_feature_and_evidence_replay_matches_snapshot_store(
    tmp_path: Path,
) -> None:
    market_store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    _seed_market_data(market_store, source_ts, near_expiry)
    reference = _publish(market_store, root, source_ts, near_expiry)
    capture_snapshot = {
        "complete": True,
        "artifact_scope": "live_capture_observation",
        "source_ts": source_ts.isoformat(),
        "decision_eligibility_asserted": False,
        "history_manifest": reference,
        "capture": {
            "symbol": "NIFTY",
            "spot_instrument_token": 256265,
        },
    }
    snapshot_store = open_market_state_snapshot_store(
        root,
        capture_snapshot,
        max_age_seconds=30,
        now=datetime.now(UTC) + timedelta(seconds=1),
    )

    instrument = Instrument(
        tradingsymbol=f"NIFTY{near_expiry:%y%m%d}25000CE",
        instrument_token=102,
        underlying="NIFTY",
        expiry=near_expiry,
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    quote = OptionQuote(
        instrument=instrument,
        instrument_token=102,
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
        received_at=source_ts,
    )
    deferred_expiry = near_expiry + timedelta(days=7)
    deferred_instrument = Instrument(
        tradingsymbol=f"NIFTY{deferred_expiry:%y%m%d}25000CE",
        instrument_token=103,
        underlying="NIFTY",
        expiry=deferred_expiry,
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    deferred_quote = OptionQuote(
        instrument=deferred_instrument,
        instrument_token=103,
        ltp=120.0,
        bid=119.0,
        ask=121.0,
        volume=100,
        oi=800,
        iv=0.21,
        delta=0.48,
        gamma=0.01,
        vega=2.1,
        theta=-1.1,
        received_at=source_ts,
    )
    decision_snapshot = ChainSnapshot(
        run_id="decision-replay-run",
        ts=source_ts,
        underlying="NIFTY",
        spot=25_000.0,
        expiry=near_expiry,
        quotes=[quote, deferred_quote],
    )

    live_decisions = open_decisions_store(base_path=tmp_path / "live-decisions.duckdb")
    live_orders = open_paper_orders_store(base_path=tmp_path / "live-orders.duckdb")
    replay_decisions = open_decisions_store(base_path=tmp_path / "replay-decisions.duckdb")
    replay_orders = open_paper_orders_store(base_path=tmp_path / "replay-orders.duckdb")
    live_provider = ReplayMarketDataProvider(
        [decision_snapshot],
        spot_instrument_tokens={"NIFTY": 256265},
    )
    replay_provider = ReplayMarketDataProvider(
        [decision_snapshot],
        spot_instrument_tokens={"NIFTY": 256265},
    )
    settings = get_settings().model_copy(deep=True)
    settings.research.enforce_feature_availability = False
    settings.research.enforce_strategy_eligibility = False

    live_loop = DecisionLoop(
        store=market_store,
        decisions_store=live_decisions,
        paper_orders_store=live_orders,
        provider=live_provider,
        chain_snapshot_provider=live_provider,
        broker=PaperBroker(),
        run_id="decision-replay-run",
        settings=settings.model_copy(deep=True),
        spot_instrument_token_resolver=lambda _symbol: 256265,
        live_snapshot_path=tmp_path / "live.json",
    )
    snapshot_loop = DecisionLoop(
        store=snapshot_store,
        decisions_store=replay_decisions,
        paper_orders_store=replay_orders,
        provider=replay_provider,
        chain_snapshot_provider=replay_provider,
        broker=PaperBroker(),
        run_id="decision-replay-run",
        settings=settings.model_copy(deep=True),
        spot_instrument_token_resolver=lambda _symbol: 256265,
        live_snapshot_path=tmp_path / "replay.json",
    )

    try:
        live_features, live_iv_count, live_evidence = live_loop._build_features(
            decision_snapshot,
            instrument_token=256265,
        )
        replay_features, replay_iv_count, replay_evidence = snapshot_loop._build_features(
            decision_snapshot,
            instrument_token=256265,
        )

        assert replay_features.model_dump(mode="json") == live_features.model_dump(mode="json")
        assert replay_iv_count == live_iv_count
        live_evidence.pop("_decision_evidence_pins", None)
        replay_evidence.pop("_decision_evidence_pins", None)
        from pprint import pprint

        live_option = live_evidence["option_positioning"]
        replay_option = replay_evidence["option_positioning"]

        print("\nOPTION POSITIONING FIELD DIFF:")
        for key in sorted(set(live_option) | set(replay_option)):
            live_value = live_option.get(key, "<MISSING>")
            replay_value = replay_option.get(key, "<MISSING>")
            if live_value != replay_value:
                print(f"\n{key}:")
                print("  LIVE:")
                pprint(live_value)
                print("  REPLAY:")
                pprint(replay_value)
        assert replay_evidence == live_evidence

        snapshot_store.refresh_from_snapshot(
            capture_snapshot,
            max_age_seconds=30,
            now=datetime.now(UTC) + timedelta(seconds=1),
        )
        live_result = live_loop.run_once(as_of=source_ts)
        replay_result = snapshot_loop.run_once(as_of=source_ts)
        live_result_evidence = live_result.get("evidence")
        replay_result_evidence = replay_result.get("evidence")
        if isinstance(live_result_evidence, dict):
            live_result_evidence.pop("_decision_evidence_pins", None)
        if isinstance(replay_result_evidence, dict):
            replay_result_evidence.pop("_decision_evidence_pins", None)
        assert replay_result == live_result

        live_gate_rows = live_decisions.conn.execute(
            """
            SELECT ts, strategy, gate, passed, reason, details
            FROM gate_results
            ORDER BY ts, strategy, gate
            """
        ).fetchall()
        replay_gate_rows = replay_decisions.conn.execute(
            """
            SELECT ts, strategy, gate, passed, reason, details
            FROM gate_results
            ORDER BY ts, strategy, gate
            """
        ).fetchall()
        assert replay_gate_rows == live_gate_rows

        def normalized_decision_rows(store):
            rows = store.conn.execute(
                """
                SELECT decision_type, proposal_id, strategy, underlying, expiry, payload
                FROM decisions
                ORDER BY decision_type, strategy
                """
            ).fetchall()
            normalized = []
            for row in rows:
                payload = json.loads(row[5]) if isinstance(row[5], str) else row[5]
                evidence = payload.get("evidence") if isinstance(payload, dict) else None
                if isinstance(evidence, dict):
                    evidence.pop("_decision_evidence_pins", None)
                normalized.append((*row[:5], json.dumps(payload, sort_keys=True)))
            return normalized

        assert normalized_decision_rows(replay_decisions) == normalized_decision_rows(live_decisions)

        assert market_store.conn.execute("SELECT COUNT(*) FROM option_stream").fetchone()[0] == 1
        assert market_store.conn.execute("SELECT COUNT(*) FROM feature_snapshots").fetchone()[0] == 1
    finally:
        market_store.close()
        snapshot_store.close()
        live_decisions.close()
        live_orders.close()
        replay_decisions.close()
        replay_orders.close()



def test_snapshot_store_refresh_swaps_validated_generation_atomically(tmp_path: Path) -> None:
    market_store = open_market_data_store(base_path=tmp_path / "market_data.duckdb")
    source_ts = datetime.now(UTC) - timedelta(seconds=2)
    near_expiry = source_ts.astimezone(IST).date() + timedelta(days=5)
    root = tmp_path / "market_state"
    snapshot_store = None
    try:
        _seed_market_data(market_store, source_ts, near_expiry)
        reference = _publish(market_store, root, source_ts, near_expiry)
        snapshot = {
            "complete": True,
            "artifact_scope": "live_capture_observation",
            "source_ts": source_ts.isoformat(),
            "decision_eligibility_asserted": False,
            "history_manifest": reference,
            "capture": {"symbol": "NIFTY", "spot_instrument_token": 256265},
        }
        now = datetime.now(UTC) + timedelta(seconds=1)
        snapshot_store = open_market_state_snapshot_store(
            root,
            snapshot,
            max_age_seconds=30,
            now=now,
        )
        previous_connection = snapshot_store.conn

        snapshot_store.refresh_from_snapshot(
            snapshot,
            max_age_seconds=30,
            now=now,
        )

        assert snapshot_store.conn is not previous_connection
        assert snapshot_store.source_ts == source_ts
        assert snapshot_store.conn.execute(
            "SELECT COUNT(*) FROM option_stream"
        ).fetchone()[0] == 1

        invalid_snapshot = {**snapshot, "artifact_scope": "unsupported"}
        active_connection = snapshot_store.conn
        with pytest.raises(
            MarketStateHistoryError,
            match="unsupported_market_state_artifact_scope",
        ):
            snapshot_store.refresh_from_snapshot(
                invalid_snapshot,
                max_age_seconds=30,
                now=now,
            )

        assert snapshot_store.conn is active_connection
        assert snapshot_store.conn.execute(
            "SELECT COUNT(*) FROM option_stream"
        ).fetchone()[0] == 1
    finally:
        if snapshot_store is not None:
            snapshot_store.close()
        market_store.close()

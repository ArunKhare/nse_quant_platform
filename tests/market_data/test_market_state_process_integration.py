"""Cross-process acceptance for immutable market-state publication."""

from __future__ import annotations

import contextlib
import multiprocessing as mp
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.market_data.market_state_publication import (
    MarketStateSnapshotError,
    publish_market_state_snapshot,
    read_latest_market_state_snapshot,
)
from nse_quant.market_data.market_state_consumer import read_published_market_state_payload
from nse_quant.market_data.published_snapshot_provider import PublishedMarketStateProvider


def _publish_market_state_until_stopped(
    root: str,
    status: Any,
    stop: Any,
) -> None:
    path = Path(root)
    generation = 0
    try:
        while not stop.is_set():
            now = datetime.now(UTC)
            snapshots = []
            for expiry, token in ((date(2026, 12, 3), 101), (date(2026, 12, 10), 102)):
                instrument = Instrument(
                    tradingsymbol=f"NIFTY{expiry:%y%m%d}25000CE",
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
                    received_at=now,
                )
                snapshots.append(
                    ChainSnapshot(
                        run_id=f"capture-{generation}",
                        ts=now,
                        underlying="NIFTY",
                        spot=25_000.0 + generation,
                        expiry=expiry,
                        quotes=[quote],
                    )
                )
            payload = {
                "run_id": f"capture-{generation}",
                "source_ts": now.isoformat(),
                "complete": True,
                "artifact_scope": "live_capture_observation",
                "decision_eligibility_asserted": False,
                "capture": {
                    "symbol": "NIFTY",
                    "spot_instrument_token": 256265,
                    "max_age_seconds": 5,
                },
                "option_features": {
                    "underlying": "NIFTY",
                    "ts": now.isoformat(),
                },
                "spot": {
                    "latest_tick": {
                        "instrument_token": 256265,
                        "ltp": 25_000.0 + generation,
                        "received_at": now.isoformat(),
                    },
                    "latest_feature": {
                        "symbol": "NIFTY",
                        "ts": (now - timedelta(seconds=1)).isoformat(),
                        "refreshed_at": now.isoformat(),
                        "close": 25_000.0 + generation,
                    },
                },
                "completeness": {
                    "complete": True,
                    "chain": {"complete": True, "expiry_count": 2, "quote_count": 2},
                    "option_features": {"complete": True},
                    "spot": {"complete": True},
                    "capture_generation": generation,
                },
                "provenance": {"writer": "kite_stream_acceptance"},
                "option_chain": [snapshot.model_dump(mode="json") for snapshot in snapshots],
            }
            publish_market_state_snapshot(path, payload, published_at=now)
            generation += 1
            if generation == 1:
                status.send(("ready", generation))
            stop.wait(0.05)
        status.send(("stopped", generation))
    except BaseException as exc:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise
    finally:
        status.close()


def _consume_market_state_until_advancing(
    root: str,
    output: Any,
    minimum_generations: int,
) -> None:
    seen: set[str] = set()
    provider = PublishedMarketStateProvider(required_expiries=2)
    deadline = time.monotonic() + 15
    try:
        while time.monotonic() < deadline and len(seen) < minimum_generations:
            snapshot = read_published_market_state_payload(
                market_state_root=Path(root),
                max_age_seconds=5,
            )
            assert snapshot["schema_version"] == "market_state_v1"
            assert snapshot["complete"] is True
            assert snapshot["decision_eligibility_asserted"] is False
            provider.update(snapshot)
            assert provider.resolve_spot_instrument_token("NIFTY") == 256265
            assert len(provider.get_chain_snapshots()[0].quotes) == 2
            seen.add(str(snapshot["snapshot_id"]))
            time.sleep(0.05)
        assert len(seen) >= minimum_generations, "consumer did not observe advancing immutable publications"
        output.put(("passed", len(seen)))
    except BaseException as exc:
        output.put(("failed", type(exc).__name__, str(exc)))
        raise


def test_capture_publications_are_consumable_across_processes_and_after_restart(
    tmp_path: Path,
) -> None:
    """A reader sees writer progress and a restarted writer advances the pointer."""
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()
    writer = ctx.Process(
        target=_publish_market_state_until_stopped,
        args=(str(tmp_path), status_send, stop),
    )
    reader = None
    restarted_writer = None
    writer.start()
    status_send.close()

    try:
        assert status_recv.poll(15), "capture publisher did not become ready"
        ready = status_recv.recv()
        assert ready[0] == "ready", ready

        reader = ctx.Process(
            target=_consume_market_state_until_advancing,
            args=(str(tmp_path), output, 3),
        )
        reader.start()
        result = output.get(timeout=20)
        assert result[0] == "passed", result
        reader.join(timeout=10)
        assert reader.exitcode == 0

        stop.set()
        assert status_recv.poll(10), "capture publisher did not report shutdown"
        stopped = status_recv.recv()
        assert stopped[0] == "stopped", stopped
        writer.join(timeout=10)
        assert writer.exitcode == 0

        last_before_restart = read_latest_market_state_snapshot(
            tmp_path,
            max_age_seconds=5,
        )
        previous_id = str(last_before_restart["snapshot_id"])
        published_at = datetime.fromisoformat(str(last_before_restart["published_at"]))
        try:
            read_latest_market_state_snapshot(
                tmp_path,
                max_age_seconds=5,
                now=published_at + timedelta(seconds=6),
            )
        except MarketStateSnapshotError as exc:
            assert str(exc) == "stale_market_state_snapshot"
        else:
            raise AssertionError("stopped capture was not rejected after its freshness limit")

        restart_status_recv, restart_status_send = ctx.Pipe(duplex=False)
        restart_stop = ctx.Event()
        restarted_writer = ctx.Process(
            target=_publish_market_state_until_stopped,
            args=(str(tmp_path), restart_status_send, restart_stop),
        )
        restarted_writer.start()
        restart_status_send.close()
        try:
            assert restart_status_recv.poll(15), "restarted capture publisher did not become ready"
            restarted = restart_status_recv.recv()
            assert restarted[0] == "ready", restarted
            after_restart = read_latest_market_state_snapshot(
                tmp_path,
                max_age_seconds=5,
            )
            assert str(after_restart["snapshot_id"]) != previous_id
            restart_stop.set()
            assert restart_status_recv.poll(10), "restarted publisher did not report shutdown"
            assert restart_status_recv.recv()[0] == "stopped"
            restarted_writer.join(timeout=10)
            assert restarted_writer.exitcode == 0
        finally:
            restart_stop.set()
            if restarted_writer.is_alive():
                restarted_writer.terminate()
                restarted_writer.join(timeout=5)
            restart_status_recv.close()
    finally:
        stop.set()
        for process in (reader, writer, restarted_writer):
            if process is not None:
                process.join(timeout=5)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5)
        status_recv.close()
        output.close()
        output.join_thread()

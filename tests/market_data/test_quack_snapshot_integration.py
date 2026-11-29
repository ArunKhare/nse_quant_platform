"""Explicit opt-in real Quack tests; never opens operational files."""

from __future__ import annotations

import contextlib
import multiprocessing as mp
import os
import socket
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("NSE_RUN_QUACK_INTEGRATION") != "1",
    reason="explicit temporary Quack integration opt-in required",
)


def _server(port, status, stop):
    import duckdb

    from nse_quant.market_data.quack_snapshot_boundary import (
        SnapshotPublisher,
        serve,
    )

    conn = duckdb.connect(":memory:")
    uri = None
    generation = 0

    try:
        publisher = SnapshotPublisher(conn)
        publisher.initialize()

        def publish():
            nonlocal generation
            next_generation = generation + 1
            now = datetime.now(UTC)
            capture_id = str(next_generation)
            common = dict(
                capture_id=capture_id,
                source_time=now.isoformat(),
                received_at=now.isoformat(),
            )
            snapshot = dict(
                version=1,
                underlying="NIFTY",
                capture_id=capture_id,
                captured_at=now.isoformat(),
                spot=dict(common, price=100),
                quotes=[dict(common, token=token, bid=2, ask=3) for token in (1, 2)],
            )
            publisher.publish(
                snapshot,
                underlying="NIFTY",
                expected_tokens=frozenset({1, 2}),
                as_of=now,
                max_age=timedelta(seconds=10),
            )
            generation = next_generation

        publish()
        uri, token = serve(conn, port=port)
        status.send(("ready", uri, token))

        while not stop.wait(0.05):
            publish()

        status.send(("stopped", generation))

    except BaseException as exc:
        # Report the type only; do not accidentally expose the token.
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise

    finally:
        try:
            if uri is not None:
                conn.execute("CALL quack_stop(?)", [uri])
        finally:
            conn.close()
            status.close()


def _reader(uri, token, output):
    from nse_quant.market_data.market_snapshot_service import read_snapshot
    from nse_quant.market_data.quack_snapshot_boundary import connect_reader

    conn = None
    try:
        conn = connect_reader(uri, token)
        seen: set[str] = set()
        deadline = time.monotonic() + 12

        def read():
            return read_snapshot(
                conn,
                underlying="NIFTY",
                expected_tokens=frozenset({1, 2}),
                clock=lambda: datetime.now(UTC),
                max_age=timedelta(seconds=5),
            )

        while time.monotonic() < deadline and len(seen) < 3:
            snapshot = read()
            seen.add(snapshot["capture_id"])
            assert len(snapshot["quotes"]) == 2
            time.sleep(0.1)

        assert len(seen) >= 3, f"reader observed fewer than three captures: {sorted(seen)!r}"

        for sql in (
            "DELETE FROM market_snapshot_slot",
            "SELECT * FROM market_snapshot_slot",
        ):
            try:
                conn.execute(sql).fetchall()
            except Exception:
                pass
            else:
                raise AssertionError("unauthorized SQL succeeded")

        # The authorized path must remain usable after the rejected requests.
        read()
        output.put(("passed", len(seen)))

    except BaseException as exc:
        detail = str(exc) if isinstance(exc, AssertionError) else "reader operation failed"
        output.put(("failed", type(exc).__name__, detail))
        raise

    finally:
        if conn is not None:
            conn.close()


def _wrong_token(uri, token, output):
    from nse_quant.market_data.market_snapshot_service import READ_SQL
    from nse_quant.market_data.quack_snapshot_boundary import connect_reader

    wrong = ("A" if token[0] != "A" else "B") + token[1:]
    conn = None
    try:
        conn = connect_reader(uri, wrong)
        conn.execute(READ_SQL).fetchall()
    except Exception:
        output.put("rejected")
    else:
        output.put("accepted")
    finally:
        if conn is not None:
            conn.close()


def test_real_quack_publication_and_authorization():
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    server = ctx.Process(
        target=_server,
        args=(port, status_send, stop),
    )
    children = []

    server.start()
    status_send.close()

    try:
        assert status_recv.poll(30), (
            f"server readiness timed out; alive={server.is_alive()}, exitcode={server.exitcode}"
        )
        message = status_recv.recv()
        # Do not include a successful readiness message in assertion output:
        # it contains the secret.
        assert message[0] == "ready", f"server startup failed: status={message[0]!r}"
        _, uri, token = message

        readers = [ctx.Process(target=_reader, args=(uri, token, output)) for _ in range(3)]
        for child in readers:
            child.start()
            children.append(child)

        results = [output.get(timeout=30) for _ in readers]
        assert all(result[0] == "passed" for result in results), results

        for child in readers:
            child.join(timeout=10)
            assert child.exitcode == 0

        wrong = ctx.Process(
            target=_wrong_token,
            args=(uri, token, output),
        )
        wrong.start()
        children.append(wrong)

        assert output.get(timeout=20) == "rejected"
        wrong.join(timeout=10)
        assert wrong.exitcode == 0

        # Confirm the server is still available after the wrong-token attempt.
        final_reader = ctx.Process(
            target=_reader,
            args=(uri, token, output),
        )
        final_reader.start()
        children.append(final_reader)

        result = output.get(timeout=30)
        assert result[0] == "passed", result
        final_reader.join(timeout=10)
        assert final_reader.exitcode == 0

        stop.set()
        assert status_recv.poll(20), "server shutdown status timed out"
        final = status_recv.recv()
        assert final[0] == "stopped", final
        assert final[1] >= 3, final

        server.join(timeout=10)
        assert server.exitcode == 0

    finally:
        stop.set()
        for child in [*children, server]:
            child.join(timeout=5)
            if child.is_alive():
                child.terminate()
                child.join(timeout=5)

        status_recv.close()
        output.close()
        output.join_thread()



def _gold_receipt():
    import hashlib
    import json
    from datetime import UTC, datetime, timedelta

    as_of = datetime.now(UTC)
    bundle = {
        "version": "gold_decision_bundle@1",
        "feature_set": "option_chain_features@1",
        "underlying": "NIFTY",
        "as_of": as_of.isoformat(),
        "available_at": (as_of - timedelta(seconds=1)).isoformat(),
        "feature_revision_id": "a" * 64,
        "feature_context_sha256": "b" * 64,
        "silver_revision_id": "c" * 64,
        "silver_context_sha256": "d" * 64,
        "bronze_pins": {
            "snapshot_id": "e" * 64,
            "capture_event_id": "f" * 64,
            "envelope_hash": "1" * 64,
            "recording_fingerprint": "2" * 64,
            "source_label": "native_capture",
        },
        "feature": {
            "version": "option_chain_features@1",
            "underlying": "NIFTY",
            "decision_eligibility_asserted": False,
        },
        "decision_eligibility_asserted": False,
    }
    raw = json.dumps(
        bundle, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")
    return {
        "status": "FEATURE_AVAILABLE",
        "bundle": bundle,
        "bundle_sha256": hashlib.sha256(raw).hexdigest(),
        "decision_eligibility_asserted": False,
    }


def _gold_server(port, status, stop):
    import duckdb

    from nse_quant.data_platform.gold_feature_quack import (
        GoldFeatureSnapshotPublisher,
        serve_gold_feature_snapshot,
    )

    conn = duckdb.connect(":memory:")
    uri = None
    try:
        publisher = GoldFeatureSnapshotPublisher(conn)
        publisher.initialize()
        publisher.publish(_gold_receipt())
        uri, token = serve_gold_feature_snapshot(conn, port=port)
        status.send(("ready", uri, token))
        stop.wait(20)
        status.send(("stopped",))
    except BaseException as exc:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise
    finally:
        try:
            if uri is not None:
                conn.execute("CALL quack_stop(?)", [uri])
        finally:
            conn.close()
            status.close()


def _gold_reader(uri, token, output):
    from nse_quant.data_platform.gold_feature_quack import (
        connect_gold_feature_reader,
        read_gold_feature_snapshot,
    )

    session = None
    try:
        session = connect_gold_feature_reader(uri, token)
        receipt = read_gold_feature_snapshot(session)
        assert receipt["status"] == "FEATURE_AVAILABLE"
        assert receipt["bundle"]["feature_revision_id"] == "a" * 64
        for sql in (
            "SELECT * FROM gold_feature_snapshot_slot",
            "DELETE FROM gold_feature_snapshot_slot",
        ):
            try:
                session.execute(sql).fetchall()
            except Exception:
                pass
            else:
                raise AssertionError("unauthorized Gold snapshot SQL succeeded")
        read_gold_feature_snapshot(session)
        output.put("passed")
    except BaseException as exc:
        detail = str(exc) if isinstance(exc, AssertionError) else "Gold reader operation failed"
        output.put(("failed", type(exc).__name__, detail))
        raise
    finally:
        if session is not None:
            session.close()


def test_real_quack_gold_feature_snapshot_authorizes_one_query():
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    server = ctx.Process(target=_gold_server, args=(port, status_send, stop))
    reader = None
    server.start()
    status_send.close()
    try:
        assert status_recv.poll(30), "Gold Quack server readiness timed out"
        message = status_recv.recv()
        assert message[0] == "ready", f"Gold Quack server failed: {message[0]!r}"
        _, uri, token = message
        reader = ctx.Process(target=_gold_reader, args=(uri, token, output))
        reader.start()
        assert output.get(timeout=30) == "passed"
        reader.join(timeout=10)
        assert reader.exitcode == 0
        stop.set()
        assert status_recv.poll(20), "Gold Quack server shutdown timed out"
        assert status_recv.recv()[0] == "stopped"
        server.join(timeout=10)
        assert server.exitcode == 0
    finally:
        stop.set()
        for child in (reader, server):
            if child is not None:
                child.join(timeout=5)
                if child.is_alive():
                    child.terminate()
                    child.join(timeout=5)
        status_recv.close()
        output.close()
        output.join_thread()



def _research_gold_receipt():
    import hashlib
    import json
    from datetime import UTC, datetime

    recorded_at = datetime.now(UTC).isoformat()
    revision = {
        "revision_id": "a" * 64,
        "bronze_snapshot_id": "b" * 64,
        "bronze_capture_event_id": "c" * 64,
        "bronze_envelope_hash": "d" * 64,
        "bronze_recording_fingerprint": "e" * 64,
        "bronze_source_label": "historical_import",
        "silver_context_sha256": "f" * 64,
        "observation_count": 1,
        "quarantined_count": 0,
        "recorded_at": recorded_at,
    }
    observation = {
        "revision_id": "a" * 64,
        "source_ordinal": 0,
        "bronze_snapshot_id": "b" * 64,
        "bronze_capture_event_id": "c" * 64,
        "bronze_envelope_hash": "d" * 64,
        "bronze_recording_fingerprint": "e" * 64,
        "bronze_source_label": "historical_import",
        "ts": "2026-01-02T09:30:00+00:00",
        "underlying": "NIFTY",
        "expiry": "2026-01-08",
        "strike": 22000.0,
        "option_type": "CE",
        "tradingsymbol": "NIFTY26JAN22000CE",
        "instrument_token": 12345,
        "lot_size": 25,
        "spot": 22010.0,
        "ltp": 120.5,
        "bid": 120.0,
        "ask": 121.0,
        "volume": 1000,
        "oi": 2500,
        "iv": 0.18,
        "delta": 0.52,
        "gamma": 0.01,
        "vega": 0.12,
        "theta": -0.03,
        "quote_status": "VALID",
        "payload_json": None,
        "quality_status": "VALID",
        "quality_reason": None,
        "recorded_at": recorded_at,
    }
    scope = {
        "version": "research_option_chain_observations@1",
        "underlying": "NIFTY",
        "start_date": "2026-01-02",
        "end_date": "2026-01-02",
        "silver_revision_ids": ["a" * 64],
    }
    def canonical(value):
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
            ensure_ascii=False,
        ).encode("utf-8")
    artifact = {
        **scope,
        "artifact_id": hashlib.sha256(canonical(scope)).hexdigest(),
        "available_at": recorded_at,
        "decision_eligibility_asserted": False,
        "source_revisions": [revision],
        "quality": {
            "valid_observation_count": 1,
            "quarantined_observation_count": 0,
            "quarantined_rows_included": False,
            "imputation_performed": False,
        },
        "observations": [observation],
    }
    return {
        "status": "AVAILABLE",
        "artifact": artifact,
        "artifact_sha256": hashlib.sha256(canonical(artifact)).hexdigest(),
        "decision_eligibility_asserted": False,
    }


def _research_gold_server(port, status, stop):
    import duckdb

    from nse_quant.data_platform.research_gold_quack import (
        ResearchGoldSnapshotPublisher,
        serve_research_gold_option_chain,
    )

    conn = duckdb.connect(":memory:")
    uri = None
    try:
        publisher = ResearchGoldSnapshotPublisher(conn)
        publisher.initialize()
        publisher.publish(_research_gold_receipt())
        uri, token = serve_research_gold_option_chain(conn, port=port)
        status.send(("ready", uri, token))
        stop.wait(20)
        status.send(("stopped",))
    except BaseException as exc:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise
    finally:
        try:
            if uri is not None:
                conn.execute("CALL quack_stop(?)", [uri])
        finally:
            conn.close()
            status.close()


def _research_gold_reader(uri, token, output):
    from nse_quant.data_platform.research_gold_quack import (
        connect_research_gold_reader,
        read_research_gold_option_chain_snapshot,
    )

    session = None
    try:
        session = connect_research_gold_reader(uri, token)
        receipt = read_research_gold_option_chain_snapshot(session)
        assert receipt["status"] == "AVAILABLE"
        assert receipt["artifact"]["observations"][0]["iv"] == 0.18
        for sql in (
            "SELECT * FROM research_gold_option_chain_slot",
            "DELETE FROM research_gold_option_chain_slot",
        ):
            try:
                session.execute(sql).fetchall()
            except Exception:
                pass
            else:
                raise AssertionError("unauthorized Research Gold SQL succeeded")
        read_research_gold_option_chain_snapshot(session)
        output.put("passed")
    except BaseException as exc:
        detail = str(exc) if isinstance(exc, AssertionError) else "Research Gold reader failed"
        output.put(("failed", type(exc).__name__, detail))
        raise
    finally:
        if session is not None:
            session.close()


def test_real_quack_research_gold_snapshot_authorizes_one_query():
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    server = ctx.Process(
        target=_research_gold_server, args=(port, status_send, stop)
    )
    reader = None
    server.start()
    status_send.close()
    try:
        assert status_recv.poll(30), "Research Gold Quack readiness timed out"
        message = status_recv.recv()
        assert message[0] == "ready", f"Research Gold Quack failed: {message[0]!r}"
        _, uri, token = message
        reader = ctx.Process(
            target=_research_gold_reader, args=(uri, token, output)
        )
        reader.start()
        assert output.get(timeout=30) == "passed"
        reader.join(timeout=10)
        assert reader.exitcode == 0
        stop.set()
        assert status_recv.poll(20), "Research Gold Quack shutdown timed out"
        assert status_recv.recv()[0] == "stopped"
        server.join(timeout=10)
        assert server.exitcode == 0
    finally:
        stop.set()
        for child in (reader, server):
            if child is not None:
                child.join(timeout=5)
                if child.is_alive():
                    child.terminate()
                    child.join(timeout=5)
        status_recv.close()
        output.close()
        output.join_thread()


def _black76_quack_receipt():
    import hashlib
    import json
    from datetime import UTC, datetime, timedelta

    from nse_quant.analytics import constant_maturity_inputs as cm
    from nse_quant.data_platform import research_gold_black76 as adapter
    from nse_quant.data_platform.native_option_chain_snapshot import canonical

    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar: dict[str, Any] = {
        "source": "integration-calendar", "available_at": at, "closes": []
    }
    forwards: list[dict[str, Any]] = []
    rates: dict[str, Any] = {}
    observations: list[dict[str, Any]] = []
    for expiry_days in (25, 40, 80, 100):
        close = at + timedelta(days=expiry_days)
        close_text = close.isoformat()
        calendar["closes"].append(close)
        rates[close_text] = {
            "annual_rate": 0.05,
            "convention": "annual_continuously_compounded",
            "source": "integration-rate",
            "available_at": at,
        }
        forwards.append({
            "expiry_close": close_text,
            "kind": "matched_forward_observation",
            "evidence": {
                "underlying": "NIFTY",
                "forward": 22000.0,
                "source": "integration-forward",
                "source_time": at,
                "received_at": at,
            },
        })
        for option_type in ("CE", "PE"):
            for strike in (
                20000.0, 20500.0, 21000.0, 21500.0, 22000.0,
                22500.0, 23000.0, 23500.0, 24000.0,
            ):
                premium = cm.black76_price(
                    22000.0, strike, expiry_days / 365, 0.05, 0.25, option_type
                )
                quote: dict[str, Any] = {
                    "instrument": {
                        "tradingsymbol": f"NIFTY-{expiry_days}-{option_type}-{strike}",
                        "instrument_token": len(observations) + 1,
                        "underlying": "NIFTY",
                        "expiry": close.date().isoformat(),
                        "strike": strike,
                        "option_type": option_type,
                        "lot_size": 25,
                    },
                    "ltp": premium,
                    "bid": premium,
                    "ask": premium,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": at.isoformat(),
                    "trade_ts": None,
                    "received_at": at.isoformat(),
                }
                observations.append({
                    "instrument_token": quote["instrument"]["instrument_token"],
                    "underlying": "NIFTY",
                    "expiry": close.date().isoformat(),
                    "strike": strike,
                    "option_type": option_type,
                    "bid": premium,
                    "ask": premium,
                    "ts": at.isoformat(),
                    "quality_status": "VALID",
                    "payload_json": json.dumps(
                        quote, sort_keys=True, separators=(",", ":")
                    ),
                })

    def wrapped(kind, data):
        raw = canonical({"kind": kind, "data": data})
        return raw, hashlib.sha256(raw).hexdigest()

    source: dict[str, Any] = {
        "version": "research_option_chain_observations@1",
        "artifact_id": "a" * 64,
        "underlying": "NIFTY",
        "available_at": at.isoformat(),
        "decision_eligibility_asserted": False,
        "observations": observations,
    }
    source_sha = adapter._sha(adapter._canonical(source))
    calendar_raw, calendar_sha = wrapped("calendar", calendar)
    forward_raw, forward_sha = wrapped("forward", forwards)
    rate_raw, rate_sha = wrapped("rate", rates)
    artifact = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=source_sha,
        snapshot_ts=at,
        calendar_artifact=calendar_raw,
        calendar_sha256=calendar_sha,
        forward_artifact=forward_raw,
        forward_sha256=forward_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    raw_artifact = adapter._canonical(artifact)
    return {
        "status": "AVAILABLE",
        "artifact": artifact,
        "artifact_sha256": hashlib.sha256(raw_artifact).hexdigest(),
        "available_at": at.isoformat(),
        "decision_eligibility_asserted": False,
    }


def _research_black76_server(port, status, stop):
    import duckdb

    from nse_quant.data_platform.research_gold_black76_quack import (
        ResearchBlack76SnapshotPublisher,
        serve_research_black76_snapshot,
    )

    conn = duckdb.connect(":memory:")
    uri = None
    try:
        publisher = ResearchBlack76SnapshotPublisher(conn)
        publisher.initialize()
        publisher.publish(_black76_quack_receipt())
        uri, token = serve_research_black76_snapshot(conn, port=port)
        status.send(("ready", uri, token))
        stop.wait(20)
        status.send(("stopped",))
    except BaseException as exc:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise
    finally:
        try:
            if uri is not None:
                conn.execute("CALL quack_stop(?)", [uri])
        finally:
            conn.close()
            status.close()


def _research_black76_reader(uri, token, output):
    from nse_quant.data_platform.research_gold_black76_quack import (
        connect_research_black76_reader,
        read_research_black76_snapshot,
    )

    session = None
    try:
        session = connect_research_black76_reader(uri, token)
        receipt = read_research_black76_snapshot(session)
        assert receipt["status"] == "AVAILABLE"
        assert receipt["artifact"]["version"] == "research-gold-black76-surface@1"
        assert receipt["decision_eligibility_asserted"] is False
        for sql in (
            "SELECT * FROM research_black76_surface_slot",
            "DELETE FROM research_black76_surface_slot",
        ):
            try:
                session.execute(sql).fetchall()
            except Exception:
                pass
            else:
                raise AssertionError("unauthorized Research Black-76 SQL succeeded")
        read_research_black76_snapshot(session)
        output.put("passed")
    except BaseException as exc:
        detail = str(exc) if isinstance(exc, AssertionError) else "Research Black-76 reader failed"
        output.put(("failed", type(exc).__name__, detail))
        raise
    finally:
        if session is not None:
            session.close()


def test_real_quack_research_black76_snapshot_authorizes_one_query():
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    server = ctx.Process(
        target=_research_black76_server, args=(port, status_send, stop)
    )
    reader = None
    server.start()
    status_send.close()
    try:
        assert status_recv.poll(30), "Research Black-76 Quack readiness timed out"
        message = status_recv.recv()
        assert message[0] == "ready", f"Research Black-76 Quack failed: {message[0]!r}"
        _, uri, token = message
        reader = ctx.Process(
            target=_research_black76_reader, args=(uri, token, output)
        )
        reader.start()
        assert output.get(timeout=30) == "passed"
        reader.join(timeout=10)
        assert reader.exitcode == 0
        stop.set()
        assert status_recv.poll(20), "Research Black-76 Quack shutdown timed out"
        assert status_recv.recv()[0] == "stopped"
        server.join(timeout=10)
        assert server.exitcode == 0
    finally:
        stop.set()
        for child in (reader, server):
            if child is not None:
                child.join(timeout=5)
                if child.is_alive():
                    child.terminate()
                    child.join(timeout=5)
        status_recv.close()
        output.close()
        output.join_thread()


def _market_state_payload(generation: int) -> dict[str, Any]:
    from datetime import UTC, datetime, timedelta

    published_at = datetime.now(UTC)
    return {
        "schema_version": "market_state_v1",
        "snapshot_id": f"market-state-{generation}",
        "run_id": "quack-market-state-integration",
        "source_ts": (published_at - timedelta(milliseconds=10)).isoformat(),
        "published_at": published_at.isoformat(),
        "complete": True,
        "decision_eligibility_asserted": False,
        "history_manifest": {
            "manifest_id": f"history-{generation}",
            "content_sha256": f"{generation:064x}",
        },
    }


def _market_state_server(port, status, stop):
    import duckdb

    from nse_quant.market_data.quack_snapshot_boundary import (
        MarketStateSnapshotPublisher,
        serve,
    )

    connection = duckdb.connect(":memory:")
    uri = None
    generation = 0
    try:
        publisher = MarketStateSnapshotPublisher(connection)
        publisher.initialize()
        publisher.publish(_market_state_payload(generation), max_age_seconds=30)
        uri, token = serve(
            connection,
            port=port,
            memory_limit="256MB",
            threads=2,
            service="market_state_snapshot",
        )
        status.send(("ready", uri, token))

        while not stop.wait(0.05):
            generation += 1
            publisher.publish(_market_state_payload(generation), max_age_seconds=30)

        status.send(("stopped", generation))
    except BaseException as exc:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            status.send(("failed", type(exc).__name__))
        raise
    finally:
        try:
            if uri is not None:
                connection.execute("CALL quack_stop(?)", [uri])
        finally:
            connection.close()
            status.close()


def _market_state_reader(uri, token, output):
    from nse_quant.market_data.quack_snapshot_boundary import (
        MarketStateSnapshotUnavailable,
        connect_reader,
        read_market_state_snapshot,
    )

    session = None
    try:
        session = connect_reader(uri, token)
        seen: set[str] = set()
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline and len(seen) < 3:
            payload = read_market_state_snapshot(
                session,
                max_age_seconds=5,
                now=datetime.now(UTC),
            )
            assert payload["schema_version"] == "market_state_v1"
            assert payload["complete"] is True
            assert payload["decision_eligibility_asserted"] is False
            assert isinstance(payload["history_manifest"], dict)
            seen.add(payload["snapshot_id"])
            time.sleep(0.1)

        assert len(seen) >= 3, "reader did not observe advancing market-state publications"

        for sql in (
            "SELECT * FROM market_state_snapshot_slot",
            "DELETE FROM market_state_snapshot_slot",
        ):
            try:
                session.execute(sql).fetchall()
            except Exception:
                continue
            raise AssertionError("unauthorized market-state SQL succeeded")

        # A denied query must not poison the authorized read session.
        payload = read_market_state_snapshot(
            session,
            max_age_seconds=5,
            now=datetime.now(UTC),
        )
        assert payload["decision_eligibility_asserted"] is False
        output.put(("passed", len(seen)))
    except BaseException as exc:
        detail = str(exc) if isinstance(exc, AssertionError) else "market-state reader operation failed"
        output.put(("failed", type(exc).__name__, detail))
        raise
    finally:
        if session is not None:
            session.close()


def _market_state_wrong_token(uri, token, output):
    from nse_quant.market_data.quack_snapshot_boundary import (
        connect_reader,
        read_market_state_snapshot,
    )

    wrong = ("A" if token[0] != "A" else "B") + token[1:]
    session = None
    try:
        session = connect_reader(uri, wrong)
        read_market_state_snapshot(
            session,
            max_age_seconds=5,
            now=datetime.now(UTC),
        )
    except Exception:
        output.put("rejected")
    else:
        output.put("accepted")
    finally:
        if session is not None:
            session.close()


def test_real_quack_market_state_service_supports_concurrent_readers_and_rejects_writes():
    """Exercise the exact market_state_v1 service used by kite_stream/paper_loop."""
    ctx = mp.get_context("spawn")
    status_recv, status_send = ctx.Pipe(duplex=False)
    output = ctx.Queue()
    stop = ctx.Event()

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    server = ctx.Process(target=_market_state_server, args=(port, status_send, stop))
    children = []
    server.start()
    status_send.close()

    try:
        assert status_recv.poll(30), (
            f"market-state Quack readiness timed out; alive={server.is_alive()}, "
            f"exitcode={server.exitcode}"
        )
        message = status_recv.recv()
        assert message[0] == "ready", f"market-state Quack startup failed: {message[0]!r}"
        _, uri, token = message

        readers = [
            ctx.Process(target=_market_state_reader, args=(uri, token, output))
            for _ in range(3)
        ]
        for reader in readers:
            reader.start()
            children.append(reader)

        results = [output.get(timeout=30) for _ in readers]
        assert all(result[0] == "passed" for result in results), results
        for reader in readers:
            reader.join(timeout=10)
            assert reader.exitcode == 0

        wrong_token = ctx.Process(
            target=_market_state_wrong_token,
            args=(uri, token, output),
        )
        wrong_token.start()
        children.append(wrong_token)
        assert output.get(timeout=20) == "rejected"
        wrong_token.join(timeout=10)
        assert wrong_token.exitcode == 0

        # The authorized service must continue serving after rejected credentials.
        final_reader = ctx.Process(
            target=_market_state_reader,
            args=(uri, token, output),
        )
        final_reader.start()
        children.append(final_reader)
        final_result = output.get(timeout=30)
        assert final_result[0] == "passed", final_result
        final_reader.join(timeout=10)
        assert final_reader.exitcode == 0

        stop.set()
        assert status_recv.poll(20), "market-state Quack shutdown status timed out"
        final_status = status_recv.recv()
        assert final_status[0] == "stopped", final_status
        assert final_status[1] >= 3, final_status
        server.join(timeout=10)
        assert server.exitcode == 0
    finally:
        stop.set()
        for child in [*children, server]:
            child.join(timeout=5)
            if child.is_alive():
                child.terminate()
                child.join(timeout=5)
        status_recv.close()
        output.close()
        output.join_thread()

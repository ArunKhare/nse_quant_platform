"""Opt-in real Quack integration test; requires the optional quack extra."""

from __future__ import annotations

import os
import socket
from datetime import UTC, datetime, timedelta

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("NSE_QUANT_RUN_QUACK_INTEGRATION") != "1",
    reason="set NSE_QUANT_RUN_QUACK_INTEGRATION=1 with the optional quack extra",
)


def _available_loopback_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def test_market_state_quack_authentication_allowlist_and_reader_lifecycle() -> None:
    import duckdb

    from nse_quant.market_data.quack_snapshot_boundary import (
        MarketStateSnapshotPublisher,
        MarketStateSnapshotUnavailable,
        connect_reader,
        read_market_state_snapshot,
        serve,
    )

    server_connection = duckdb.connect(":memory:")
    publisher = MarketStateSnapshotPublisher(server_connection)
    publisher.initialize()
    uri, token = serve(
        server_connection,
        port=_available_loopback_port(),
        memory_limit="512MB",
        threads=2,
        service="market_state_snapshot",
    )
    published_at = datetime.now(UTC) - timedelta(milliseconds=20)
    payload = {
        "schema_version": "market_state_v1",
        "snapshot_id": "integration-snapshot",
        "run_id": "integration-capture",
        "source_ts": (published_at - timedelta(seconds=1)).isoformat(),
        "published_at": published_at.isoformat(),
        "complete": True,
        "decision_eligibility_asserted": False,
        "history_manifest": {"manifest_id": "integration-history"},
    }
    publisher.publish(payload, max_age_seconds=30)

    reader = connect_reader(uri, token)
    try:
        observed = read_market_state_snapshot(reader, max_age_seconds=30)
        assert observed["snapshot_id"] == payload["snapshot_id"]

        # The server must reject any query other than its exact authorized slot read.
        with pytest.raises(duckdb.Error):
            reader.execute("SELECT 1").fetchall()
    finally:
        reader.close()
        server_connection.close()

    with pytest.raises(RuntimeError, match="quack_reader_closed"):
        reader.execute("SELECT 1")


def test_market_state_quack_wrong_token_is_rejected_by_server() -> None:
    import duckdb

    from nse_quant.market_data.quack_snapshot_boundary import (
        MarketStateSnapshotPublisher,
        connect_reader,
        serve,
    )

    server_connection = duckdb.connect(":memory:")
    try:
        MarketStateSnapshotPublisher(server_connection).initialize()
        uri, token = serve(
            server_connection,
            port=_available_loopback_port(),
            memory_limit="512MB",
            threads=2,
            service="market_state_snapshot",
        )
        wrong_token = ("A" if token[0] != "A" else "B") + token[1:]
        reader = connect_reader(uri, wrong_token)
        try:
            with pytest.raises(duckdb.Error):
                reader.execute(
                    "SELECT payload FROM market_state_snapshot_slot WHERE slot = 1"
                ).fetchall()
        finally:
            reader.close()
    finally:
        server_connection.close()

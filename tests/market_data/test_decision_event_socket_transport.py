import socket
import time
from datetime import UTC, datetime

import pytest

from nse_quant.market_data.decision_event_transport import (
    DecisionEventPublisher,
    DecisionEventServer,
    MarketEventEnvelope,
)


def test_authenticated_tcp_publisher_delivers_ordered_events() -> None:
    received: list[MarketEventEnvelope] = []
    token = "A" * 43
    server = DecisionEventServer(
        host="127.0.0.1", port=0, token=token, on_event=received.append,
    )
    server.start()
    publisher = DecisionEventPublisher(
        host="127.0.0.1", port=server.port, token=token,
        session_id="tcp-session", maxsize=8, connect_retry_seconds=0.01,
    )
    try:
        deadline = time.monotonic() + 2
        while not publisher.connected and time.monotonic() < deadline:
            time.sleep(0.01)
        assert publisher.connected
        assert server.connected
        now = datetime.now(UTC)
        assert publisher.publish(123, {"ltp": 100.0}, received_at=now) is not None
        assert publisher.publish(123, {"ltp": 101.0}, received_at=now) is not None
        deadline = time.monotonic() + 2
        while len(received) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert [event.sequence for event in received] == [1, 2]
        assert [event.payload()["ltp"] for event in received] == [100.0, 101.0]
        assert server.fault is None
    finally:
        publisher.close()
        server.close()


def test_server_rejects_invalid_authentication() -> None:
    server = DecisionEventServer(
        host="127.0.0.1", port=0, token="A" * 43, on_event=lambda event: None,
    )
    server.start()
    client = socket.create_connection(("127.0.0.1", server.port), timeout=1)
    try:
        client.sendall(b'{"token":"wrong"}\n')
        deadline = time.monotonic() + 1
        while server.fault is None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server.fault == "DECISION_EVENT_AUTH_REJECTED"
    finally:
        client.close()
        server.close()


def test_server_rejects_non_loopback_binding() -> None:
    with pytest.raises(ValueError, match="loopback"):
        DecisionEventServer(
            host="0.0.0.0", port=0, token="A" * 43, on_event=lambda event: None,
        )


def test_server_rejects_initial_sequence_gap() -> None:
    import json

    token = "B" * 43
    server = DecisionEventServer(
        host="127.0.0.1", port=0, token=token, on_event=lambda event: None,
    )
    server.start()
    client = socket.create_connection(("127.0.0.1", server.port), timeout=1)
    try:
        client.sendall(json.dumps({"token": token}).encode("utf-8") + b"\n")
        assert client.recv(128) == b'{"status":"ok"}\n'
        now = datetime.now(UTC)
        frame = {
            "session_id": "gap-session",
            "sequence": 2,
            "instrument_token": 123,
            "received_at": now.isoformat(),
            "exchange_ts": None,
            "payload_json": '{"ltp":100.0}',
        }
        client.sendall(json.dumps(frame).encode("utf-8") + b"\n")
        deadline = time.monotonic() + 1
        while server.fault is None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server.fault == "DECISION_EVENT_INITIAL_SEQUENCE_INVALID"
    finally:
        client.close()
        server.close()

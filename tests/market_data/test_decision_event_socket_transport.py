import socket
import time
from datetime import UTC, datetime

import pytest

from nse_quant.market_data.decision_event_transport import (
    DecisionEventInbox,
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



def test_decision_event_inbox_applies_bounded_batches_to_incremental_hot_state() -> None:
    inbox = DecisionEventInbox(maxsize=4, max_instruments=2)
    now = datetime.now(UTC)
    first = MarketEventEnvelope.build(
        session_id="paper-session",
        sequence=1,
        instrument_token=101,
        received_at=now,
        normalized_tick={"ltp": 100.0},
    )
    second = MarketEventEnvelope.build(
        session_id="paper-session",
        sequence=2,
        instrument_token=101,
        received_at=now,
        normalized_tick={"ltp": 101.0},
    )
    third = MarketEventEnvelope.build(
        session_id="paper-session",
        sequence=3,
        instrument_token=202,
        received_at=now,
        normalized_tick={"ltp": 200.0},
    )
    inbox.enqueue(first)
    inbox.enqueue(second)
    inbox.enqueue(third)

    batch = inbox.wait_and_drain(max_events=8, timeout_seconds=0.1)

    assert [event.sequence for event in batch] == [1, 2, 3]
    state = inbox.latest_state()
    assert set(state) == {101, 202}
    assert state[101].sequence == 2
    assert state[101].payload()["ltp"] == 101.0
    assert state[202].payload()["ltp"] == 200.0
    assert inbox.diagnostics() == {
        "received_events": 3,
        "applied_events": 3,
        "queue_depth": 0,
        "instrument_count": 2,
        "session_id": "paper-session",
        "last_enqueued_sequence": 3,
        "last_sequence": 3,
        "fault": None,
    }


def test_decision_event_inbox_latches_overflow_instead_of_dropping_events() -> None:
    from nse_quant.market_data.decision_event_transport import DecisionEventTransportError

    inbox = DecisionEventInbox(maxsize=1)
    now = datetime.now(UTC)
    inbox.enqueue(
        MarketEventEnvelope.build(
            session_id="overflow-session",
            sequence=1,
            instrument_token=101,
            received_at=now,
            normalized_tick={"ltp": 100.0},
        )
    )
    with pytest.raises(DecisionEventTransportError, match="INBOX_OVERFLOW"):
        inbox.enqueue(
            MarketEventEnvelope.build(
                session_id="overflow-session",
                sequence=2,
                instrument_token=101,
                received_at=now,
                normalized_tick={"ltp": 101.0},
            )
        )
    assert inbox.fault == "DECISION_EVENT_INBOX_OVERFLOW"



def test_authenticated_receiver_delivers_into_paper_runtime_inbox() -> None:
    inbox = DecisionEventInbox(maxsize=8)
    token = "C" * 43
    server = DecisionEventServer(
        host="127.0.0.1",
        port=0,
        token=token,
        on_event=inbox.enqueue,
        on_fault=inbox.latch_fault,
    )
    server.start()
    publisher = DecisionEventPublisher(
        host="127.0.0.1",
        port=server.port,
        token=token,
        session_id="paper-runtime-session",
        maxsize=8,
        connect_retry_seconds=0.01,
    )
    try:
        deadline = time.monotonic() + 2
        while not publisher.connected and time.monotonic() < deadline:
            time.sleep(0.01)
        assert publisher.connected
        now = datetime.now(UTC)
        assert publisher.publish(256265, {"last_price": 25000.0}, received_at=now) is not None
        batch = inbox.wait_and_drain(max_events=8, timeout_seconds=2)
        assert len(batch) == 1
        assert batch[0].sequence == 1
        assert inbox.latest_state()[256265].payload()["last_price"] == 25000.0
        assert inbox.fault is None
        assert server.fault is None
    finally:
        publisher.close()
        server.close()



def test_decision_event_inbox_latches_sequence_gap_and_requires_new_session() -> None:
    from nse_quant.market_data.decision_event_transport import DecisionEventTransportError

    inbox = DecisionEventInbox(maxsize=8)
    now = datetime.now(UTC)

    first = MarketEventEnvelope.build(
        session_id="recovery-session-a",
        sequence=1,
        instrument_token=256265,
        received_at=now,
        normalized_tick={"last_price": 25000.0, "event_kind": "spot"},
    )
    gap = MarketEventEnvelope.build(
        session_id="recovery-session-a",
        sequence=3,
        instrument_token=256265,
        received_at=now,
        normalized_tick={"last_price": 25002.0, "event_kind": "spot"},
    )
    inbox.enqueue(first)

    with pytest.raises(DecisionEventTransportError, match="SEQUENCE_GAP"):
        inbox.enqueue(gap)

    assert inbox.fault == "DECISION_EVENT_SEQUENCE_GAP"
    assert inbox.latest_state() == {}
    with pytest.raises(DecisionEventTransportError, match="SEQUENCE_GAP"):
        inbox.wait_and_drain(max_events=8, timeout_seconds=0)


def test_decision_event_inbox_rejects_session_rollover_without_restart() -> None:
    from nse_quant.market_data.decision_event_transport import DecisionEventTransportError

    inbox = DecisionEventInbox(maxsize=8)
    now = datetime.now(UTC)
    inbox.enqueue(
        MarketEventEnvelope.build(
            session_id="recovery-session-a",
            sequence=1,
            instrument_token=256265,
            received_at=now,
            normalized_tick={"last_price": 25000.0, "event_kind": "spot"},
        )
    )

    with pytest.raises(DecisionEventTransportError, match="SESSION_MISMATCH"):
        inbox.enqueue(
            MarketEventEnvelope.build(
                session_id="recovery-session-b",
                sequence=1,
                instrument_token=256265,
                received_at=now,
                normalized_tick={"last_price": 25001.0, "event_kind": "spot"},
            )
        )

    assert inbox.fault == "DECISION_EVENT_SESSION_MISMATCH"
    assert inbox.diagnostics()["session_id"] == "recovery-session-a"
    assert inbox.diagnostics()["last_enqueued_sequence"] == 1


def test_new_inbox_accepts_fresh_session_after_operator_restart() -> None:
    old_inbox = DecisionEventInbox(maxsize=8)
    now = datetime.now(UTC)
    old_inbox.enqueue(
        MarketEventEnvelope.build(
            session_id="old-runtime-session",
            sequence=1,
            instrument_token=256265,
            received_at=now,
            normalized_tick={"last_price": 25000.0, "event_kind": "spot"},
        )
    )
    old_inbox.latch_fault("DECISION_EVENT_CLIENT_DISCONNECTED")

    # Recovery is a new paper-runtime process/inbox, not an in-place reset.
    recovered_inbox = DecisionEventInbox(maxsize=8)
    recovered_event = MarketEventEnvelope.build(
        session_id="new-runtime-session",
        sequence=1,
        instrument_token=256265,
        received_at=datetime.now(UTC),
        normalized_tick={"last_price": 25005.0, "event_kind": "spot"},
    )
    recovered_inbox.enqueue(recovered_event)
    batch = recovered_inbox.wait_and_drain(max_events=8, timeout_seconds=0.1)

    assert [event.event_id for event in batch] == ["new-runtime-session:1"]
    assert recovered_inbox.latest_state()[256265].payload()["event_kind"] == "spot"
    assert recovered_inbox.fault is None

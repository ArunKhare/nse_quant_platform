from datetime import UTC, datetime

from nse_quant.market_data.decision_event_transport import (
    MarketEventContinuity,
    MarketEventEnvelope,
    MarketEventQueue,
)


def _tick(price: float = 100.0) -> dict:
    return {"ltp": price, "exchange_ts": "2026-12-02T10:00:00+00:00"}


def test_queue_publishes_immutable_session_sequenced_events() -> None:
    event_queue = MarketEventQueue(session_id="session-1", maxsize=2)
    received_at = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)
    first = event_queue.publish(256265, _tick(), received_at=received_at)
    second = event_queue.publish(256266, _tick(101.0), received_at=received_at)

    assert first is not None and first.event_id == "session-1:1"
    assert second is not None and second.sequence == 2
    payload = first.payload()
    payload["ltp"] = -1
    assert first.payload()["ltp"] == 100.0
    assert event_queue.queue_depth == 2


def test_queue_overflow_latches_fault_and_never_silently_resumes() -> None:
    event_queue = MarketEventQueue(session_id="session-1", maxsize=1)
    received_at = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)
    assert event_queue.publish(1, _tick(), received_at=received_at) is not None
    assert event_queue.publish(1, _tick(101), received_at=received_at) is None
    assert event_queue.fault == "DECISION_EVENT_QUEUE_OVERFLOW"
    assert event_queue.publish(1, _tick(102), received_at=received_at) is None
    assert event_queue.dropped_count == 2


def test_continuity_rejects_gap_and_requires_explicit_resynchronization() -> None:
    event_queue = MarketEventQueue(session_id="session-1", maxsize=4)
    received_at = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)
    first = event_queue.publish(1, _tick(), received_at=received_at)
    assert first is not None
    continuity = MarketEventContinuity(session_id="session-1")
    assert continuity.accept(first)
    gap = MarketEventEnvelope.build(
        session_id="session-1", sequence=3, instrument_token=1,
        received_at=received_at, normalized_tick=_tick(103),
    )
    assert not continuity.accept(gap)
    assert continuity.fault == "DECISION_EVENT_SEQUENCE_GAP"
    continuity.resynchronize(session_id="session-1", snapshot_sequence=3)
    fourth = MarketEventEnvelope.build(
        session_id="session-1", sequence=4, instrument_token=1,
        received_at=received_at, normalized_tick=_tick(104),
    )
    assert continuity.accept(fourth)
    assert continuity.last_sequence == 4


def test_continuity_rejects_duplicate_sequence() -> None:
    received_at = datetime(2026, 12, 2, 10, 0, tzinfo=UTC)
    event = MarketEventEnvelope.build(
        session_id="session-1", sequence=1, instrument_token=1,
        received_at=received_at, normalized_tick=_tick(),
    )
    continuity = MarketEventContinuity(session_id="session-1")
    assert continuity.accept(event)
    assert not continuity.accept(event)
    assert continuity.fault == "DECISION_EVENT_DUPLICATE_OR_OUT_OF_ORDER"

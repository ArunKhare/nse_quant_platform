"""Per-session retry backoff for receipt-preload out-of-memory failures."""

from __future__ import annotations

import pytest

from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


@pytest.fixture
def consumer() -> MedallionCaptureConsumer:
    instance = MedallionCaptureConsumer.__new__(MedallionCaptureConsumer)
    instance._session_failures = {}
    return instance


def test_backoff_escalates_then_caps(consumer: MedallionCaptureConsumer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(consumer_module.time, "monotonic", lambda: 1000.0)
    schedule = consumer_module._SESSION_RETRY_BACKOFF_SECONDS

    delays = [consumer._note_session_preload_failure("s1")[1] for _ in range(len(schedule) + 2)]

    assert delays[: len(schedule)] == list(schedule)
    assert delays[len(schedule) :] == [schedule[-1], schedule[-1]]


def test_attempt_count_and_deadline_are_recorded(
    consumer: MedallionCaptureConsumer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(consumer_module.time, "monotonic", lambda: 50.0)

    attempts, delay = consumer._note_session_preload_failure("s1")

    assert attempts == 1
    assert consumer._session_failures["s1"] == (1, 50.0 + delay)


def test_sessions_are_tracked_independently(consumer: MedallionCaptureConsumer) -> None:
    consumer._note_session_preload_failure("s1")
    consumer._note_session_preload_failure("s1")
    attempts, _ = consumer._note_session_preload_failure("s2")

    assert attempts == 1
    assert consumer._session_failures["s1"][0] == 2

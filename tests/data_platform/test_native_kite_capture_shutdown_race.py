from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from threading import Event, Thread
from typing import Any, Literal, cast

import pytest

from nse_quant.data_platform.native_kite_capture import (
    RawFrameJournal,
    RawFrameJournalWorker,
)

SubmitKind = Literal["submit_tick", "submit_observation"]

AUDIT_JOB_ID = "audit-job-1"
SAMPLE_INSTRUMENT_REF = "NSE:NIFTY26DECFUT"
# Adjust if RawFrameJournalWorker._run() requires additional tick/payload fields.
SAMPLE_TICK: dict[str, Any] = {
    "instrument_token": 256265,
    "last_price": 24000.0,
}
SAMPLE_PAYLOAD = b'{"instrument_token":256265,"last_price":24000.0}'
SAMPLE_PAYLOAD_FORMAT = "kite_ws_text_bytes"


class _FakeJournal:
    def __init__(self, *, block_next_append: bool = False) -> None:
        self.session_id = "test-shutdown-race"
        self.source = "kite_websocket"
        self.batches: list[tuple[Any, ...]] = []
        self.close_calls: list[tuple[bool, str]] = []
        self.in_append = Event()
        self.release_append = Event()
        self.on_close: Callable[[], None] | None = None
        self._block_next_append = block_next_append

    def append_batch(self, batch: tuple[Any, ...]) -> None:
        self.batches.append(batch)
        if self._block_next_append:
            self._block_next_append = False
            self.in_append.set()
            assert self.release_append.wait(timeout=5.0)

    def close(self, *, clean: bool, audit_job_id: str, interrupted: bool = False) -> None:
        del interrupted
        self.close_calls.append((clean, audit_job_id))
        if self.on_close is not None:
            self.on_close()


def _make_worker(journal: _FakeJournal) -> RawFrameJournalWorker:
    return RawFrameJournalWorker(
        cast(RawFrameJournal, journal),
        audit_job_id=AUDIT_JOB_ID,
        close_timeout_seconds=5.0,
    )


def _submit(worker: RawFrameJournalWorker, kind: SubmitKind) -> bool:
    received_at = datetime.now(UTC)
    if kind == "submit_tick":
        return worker.submit_tick(
            SAMPLE_TICK,
            received_at=received_at,
            instrument_ref=SAMPLE_INSTRUMENT_REF,
        )
    return worker.submit_observation(
        SAMPLE_PAYLOAD,
        payload_format=SAMPLE_PAYLOAD_FORMAT,
        received_at=received_at,
        instrument_ref=SAMPLE_INSTRUMENT_REF,
    )


@pytest.mark.parametrize("submit_kind", ["submit_tick", "submit_observation"])
def test_late_submit_during_and_after_clean_close_does_not_fail_session(
    submit_kind: SubmitKind,
) -> None:
    journal = _FakeJournal(block_next_append=True)
    worker = _make_worker(journal)
    closer_results: list[bool] = []
    during_journal_close: list[tuple[bool, bool]] = []
    closer: Thread | None = None

    try:
        # 1. Queue one valid item and pause writer inside append_batch().
        assert _submit(worker, submit_kind) is True
        assert journal.in_append.wait(timeout=5.0)

        # Hook the pre-_closed.set() moment inside journal.close().
        journal.on_close = lambda: during_journal_close.append((worker.closed, _submit(worker, submit_kind)))

        # 2. Start close(clean=True) in a helper thread and wait until _stop is set
        #    (confirming _closing=True and _accepting=False are already applied).
        closer = Thread(target=lambda: closer_results.append(worker.close(clean=True)))
        closer.start()
        deadline = time.monotonic() + 5.0
        while not worker._stop.is_set() and time.monotonic() < deadline:
            time.sleep(0.005)
        assert worker._stop.is_set()

        # 3. Drain window (94ca9ae2...): before journal.close() and before _closed.set().
        assert worker.closed is False
        assert _submit(worker, submit_kind) is False
    finally:
        journal.release_append.set()
        if closer is not None:
            closer.join(timeout=5.0)

    assert closer is not None and not closer.is_alive()
    assert during_journal_close == [(False, False)]
    assert closer_results == [True]
    assert worker.closed is True

    # 4. Post-close window (ba7c6129...): after _closed.set() and close() returned.
    assert _submit(worker, submit_kind) is False

    assert worker.failed is False
    assert worker.last_error is None
    assert worker.submitted_count == 1
    assert worker.durable_count == 1
    assert worker.rejected_count == 0
    assert journal.close_calls == [(True, AUDIT_JOB_ID)]


@pytest.mark.parametrize("submit_kind", ["submit_tick", "submit_observation"])
def test_submit_after_mark_failed_still_rejects_and_fails_closed(
    submit_kind: SubmitKind,
) -> None:
    journal = _FakeJournal()
    worker = _make_worker(journal)

    worker.mark_failed("OSError")
    assert _submit(worker, submit_kind) is False
    assert worker.close(clean=True) is False

    assert worker.failed is True
    assert worker.last_error == "OSError"
    assert worker.rejected_count == 1
    assert journal.close_calls == [(False, AUDIT_JOB_ID)]


@pytest.mark.parametrize("submit_kind", ["submit_tick", "submit_observation"])
def test_submit_when_not_accepting_outside_close_still_fails_closed(
    submit_kind: SubmitKind,
) -> None:
    journal = _FakeJournal()
    worker = _make_worker(journal)

    with worker._lock:
        worker._accepting = False

    assert _submit(worker, submit_kind) is False
    assert worker.close(clean=True) is False

    assert worker.failed is True
    assert worker.last_error == "INTAKE_NOT_ACCEPTING"
    assert worker.rejected_count == 1
    assert journal.close_calls == [(False, AUDIT_JOB_ID)]

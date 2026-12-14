"""Native journal/callback tests without a broker, SDK or operational database."""

from __future__ import annotations

import base64
import json
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from nse_quant.data_platform import native_kite_capture as module
from nse_quant.data_platform.kite_capture_cli import drive_ticker, main


def journal(tmp_path, **kwargs):
    return module.RawFrameJournal(tmp_path / "session", "session-1", **kwargs)


def append(store, payload=b"\x00raw\xff"):
    return store.append(
        payload,
        received_at=datetime(2026, 10, 30, tzinfo=UTC),
        payload_format="kite_ws_binary_payload",
    )


def read_envelopes(paths):
    return [
        json.loads(line)
        for segment in paths
        for line in segment.path.read_text(encoding="utf-8").splitlines()
    ]


def test_exact_bytes_and_receipt_identity(tmp_path):
    store = journal(tmp_path)
    assert append(store) == "frame-000000000001"
    assert append(store) == "frame-000000000002"
    store.close(clean=True, audit_job_id="job-1")
    segments = module.verify_sealed_session(store.directory)
    events = read_envelopes(segments)
    assert len(events) == 2
    assert all(base64.b64decode(item["payload_base64"]) == b"\x00raw\xff" for item in events)
    assert events[0]["exchange_ts"] is None and events[0]["origin_kind"] == "live_provider"


def test_record_rotation_preserves_order(tmp_path):
    store = journal(tmp_path, max_segment_records=1)
    for _ in range(3):
        append(store)
    store.close(clean=True, audit_job_id="job-1")
    segments = module.verify_sealed_session(store.directory)
    assert len(segments) == 3
    assert [item["source_record_id"] for item in read_envelopes(segments)] == [
        "frame-000000000001",
        "frame-000000000002",
        "frame-000000000003",
    ]


def test_byte_rotation(tmp_path):
    store = journal(tmp_path, max_segment_bytes=2048)
    append(store, b"x" * 800)
    append(store, b"x" * 800)
    store.close(clean=True, audit_job_id="job-1")
    assert len(module.verify_sealed_session(store.directory)) == 2


def test_corrupt_segment_fails(tmp_path):
    store = journal(tmp_path)
    append(store)
    store.close(clean=True, audit_job_id="job-1")
    path = store.directory / "segment-000001.jsonl"
    path.write_bytes(path.read_bytes() + b"tampered")
    with pytest.raises(module.CaptureFailure):
        module.verify_sealed_session(store.directory)


def test_extra_unsealed_file_fails(tmp_path):
    store = journal(tmp_path)
    append(store)
    store.close(clean=True, audit_job_id="job-1")
    (store.directory / "segment-000002.jsonl").write_bytes(b"partial")
    with pytest.raises(module.CaptureFailure, match="Unsealed"):
        module.verify_sealed_session(store.directory)


def test_failed_session_not_drainable(tmp_path):
    store = journal(tmp_path)
    append(store)
    store.close(clean=False, audit_job_id="job-1")
    with pytest.raises(module.CaptureFailure, match="cleanly"):
        module.verify_sealed_session(store.directory)
    assert (store.directory / "segment-000001.jsonl").exists()


def test_fsync_failure_is_fatal_and_bytes_are_not_deleted(tmp_path, monkeypatch):
    store = journal(tmp_path)

    def fail_sync(fd):
        raise OSError("injected fsync failure")

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "fsync", fail_sync)
        with pytest.raises(OSError, match="injected"):
            append(store)
    with pytest.raises(module.CaptureFailure):
        append(store)
    store.close(clean=False, audit_job_id="job-1")
    assert (store.directory / "segment-000001.jsonl").stat().st_size > 0
    with pytest.raises(module.CaptureFailure):
        module.verify_sealed_session(store.directory)


def test_session_capacity_fails_closed(tmp_path):
    store = journal(tmp_path, max_segment_bytes=2048, max_session_bytes=2048)
    append(store, b"x" * 800)
    with pytest.raises(module.CaptureFailure, match="budget"):
        append(store, b"x" * 800)
    store.close(clean=False, audit_job_id="job-1")


def test_existing_session_directory_is_not_reused(tmp_path):
    store = journal(tmp_path)
    with pytest.raises(FileExistsError):
        journal(tmp_path)
    store.close(clean=True, audit_job_id="job-1")


def test_closed_journal_rejects_append(tmp_path):
    store = journal(tmp_path)
    store.close(clean=True, audit_job_id="job-1")
    with pytest.raises(module.CaptureFailure):
        append(store)


class FakeTicker:
    MODE_FULL = "full"
    on_message: Callable[..., None] | None = None
    on_connect: Callable[..., None] | None = None
    on_error: Callable[..., None] | None = None
    on_close: Callable[..., None] | None = None

    def __init__(self, connect=True):
        self.connect_ok = connect
        self.subscriptions = []
        self.mode = None
        self.close_calls = 0

    def subscribe(self, tokens):
        self.subscriptions = tokens

    def set_mode(self, mode, tokens):
        self.mode = mode

    def connect(self, threaded):
        assert threaded
        if self.connect_ok:
            assert self.on_connect is not None
            assert self.on_message is not None
            self.on_connect(self, {})
            self.on_message(self, b"raw-binary", True)

    def close(self):
        self.close_calls += 1
        if self.on_close:
            self.on_close(self, 1000, "closed")


def test_native_controller_captures_before_close(tmp_path):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123, 456))
    ticker = FakeTicker()
    drive_ticker(
        ticker,
        callbacks,
        seconds=0.001,
        connect_timeout=0.01,
        close_timeout=0.01,
        request_close=ticker.close,
    )
    assert ticker.subscriptions == [123, 456] and ticker.mode == ticker.MODE_FULL
    assert not callbacks.failed.is_set()
    store.close(clean=True, audit_job_id="job-1")
    item = read_envelopes(module.verify_sealed_session(store.directory))[0]
    assert base64.b64decode(item["payload_base64"]) == b"raw-binary"


def test_frames_during_graceful_shutdown_are_still_persisted(tmp_path):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123,))
    callbacks.stopping.set()
    callbacks.on_message(FakeTicker(), b"last-frame", True)
    store.close(clean=True, audit_job_id="job-1")
    assert len(read_envelopes(module.verify_sealed_session(store.directory))) == 1


def test_text_reencoding_is_explicit(tmp_path):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123,))
    callbacks.on_message(FakeTicker(), "text-message", False)
    store.close(clean=True, audit_job_id="job-1")
    item = read_envelopes(module.verify_sealed_session(store.directory))[0]
    assert item["payload_format"] == "kite_ws_text_reencoded_utf8"


def test_disconnect_is_not_silently_reconnected(tmp_path):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123,))
    ticker = FakeTicker()
    callbacks.on_close(ticker, 1006, "connection lost")
    assert callbacks.failed.is_set() and callbacks.failure_code == "UNEXPECTED_DISCONNECT"
    store.close(clean=False, audit_job_id="job-1")


def test_connect_timeout_is_not_clean(tmp_path):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123,))
    ticker = FakeTicker(connect=False)
    with pytest.raises(module.CaptureFailure, match="connect"):
        drive_ticker(
            ticker,
            callbacks,
            seconds=0.001,
            connect_timeout=0.001,
            close_timeout=0.01,
            request_close=ticker.close,
        )
    store.close(clean=False, audit_job_id="job-1")


def test_persistence_error_stops_callback(tmp_path, monkeypatch):
    store = journal(tmp_path)
    callbacks = module.KiteRawCallbacks(store, (123,))

    def fail_append(*args, **kwargs):
        raise OSError("storage unavailable")

    monkeypatch.setattr(store, "append", fail_append)
    ticker = FakeTicker()
    with pytest.raises(OSError):
        callbacks.on_message(ticker, b"raw", True)
    assert callbacks.failed.is_set() and ticker.close_calls == 1
    store.close(clean=False, audit_job_id="job-1")


def test_plan_never_creates_files_or_loads_auth(tmp_path, capsys):
    root = tmp_path / "journals"
    assert main(["--tokens", "123", "--journal-root", str(root)]) == 0
    assert '"PLANNED"' in capsys.readouterr().out
    assert not root.exists()


@pytest.mark.parametrize("tokens", [(), (0,), (123, 123)])
def test_invalid_tokens(tmp_path, tokens):
    store = journal(tmp_path)
    with pytest.raises(ValueError):
        module.KiteRawCallbacks(store, tokens)
    store.close(clean=True, audit_job_id="job-1")


def test_async_intake_worker_persists_decoded_ticks_and_reports_durability(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
        queue_capacity=4,
    )
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick(
        {"instrument_token": 123, "last_price": 245.5, "exchange_timestamp": received_at},
        received_at=received_at,
        instrument_ref="NSE:RELIANCE:SPOT:123",
    )
    assert worker.submit_tick(
        {"instrument_token": 456, "last_price": 12.25},
        received_at=received_at,
    )

    assert worker.close(clean=True)
    assert worker.submitted_count == 2
    assert worker.durable_count == 2
    assert worker.pending_count == 0
    assert worker.closed and not worker.failed

    events = read_envelopes(module.verify_sealed_session(journal_store.directory))
    assert [item["source_record_id"] for item in events] == [
        "frame-000000000001",
        "frame-000000000002",
    ]
    assert all(item["payload_format"] == "kite_decoded_tick_json@1" for item in events)
    assert events[0]["exchange_ts"] == received_at.isoformat()
    assert events[0]["instrument_ref"] == "NSE:RELIANCE:SPOT:123"
    decoded = [json.loads(base64.b64decode(item["payload_base64"])) for item in events]
    assert decoded[0]["instrument_token"] == 123
    assert decoded[0]["exchange_timestamp"] == received_at.isoformat()


def test_subscription_manifest_is_pinned_and_verified_with_decoded_ticks(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(journal_store, audit_job_id="capture-job")
    manifest_hash = worker.set_instrument_manifest(
        {123: "NSE:RELIANCE:SPOT:123", 456: "NFO:NIFTY:FUT:2026-12-31:456"}
    )
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick(
        {"instrument_token": 123, "last_price": 245.5},
        received_at=received_at,
        instrument_ref="NSE:RELIANCE:SPOT:123",
    )
    assert worker.close(clean=True)
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["instrument_manifest_sha256"] == manifest_hash
    segments = module.verify_sealed_session(journal_store.directory)
    assert len(segments) == 1


def test_subscription_manifest_mismatch_fails_sealed_session_verification(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(journal_store, audit_job_id="capture-job")
    worker.set_instrument_manifest({123: "NSE:RELIANCE:SPOT:123"})
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick(
        {"instrument_token": 123, "last_price": 245.5},
        received_at=received_at,
        instrument_ref="NSE:TCS:SPOT:123",
    )
    assert worker.close(clean=True)
    with pytest.raises(module.CaptureFailure, match="pinned instrument manifest"):
        module.verify_sealed_session(journal_store.directory)


def test_subscription_manifest_must_be_pinned_before_tick_intake(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(journal_store, audit_job_id="capture-job")
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick({"instrument_token": 123}, received_at=received_at)
    with pytest.raises(module.CaptureFailure, match="before tick intake"):
        worker.set_instrument_manifest({123: "NSE:RELIANCE:SPOT:123"})
    assert worker.close(clean=True)


def test_async_intake_worker_queue_overflow_is_explicit_and_not_clean(tmp_path, monkeypatch):
    journal_store = journal(tmp_path)
    append_started = threading.Event()
    release_append = threading.Event()
    original_append = journal_store.append_batch

    def blocked_append(*args, **kwargs):
        append_started.set()
        assert release_append.wait(timeout=2)
        return original_append(*args, **kwargs)

    monkeypatch.setattr(journal_store, "append_batch", blocked_append)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
        queue_capacity=1,
    )
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick({"instrument_token": 123}, received_at=received_at)
    assert append_started.wait(timeout=1)
    assert worker.submit_tick({"instrument_token": 456}, received_at=received_at)
    assert not worker.submit_tick({"instrument_token": 789}, received_at=received_at)
    assert worker.failed
    assert worker.last_error == "CAPTURE_INTAKE_QUEUE_FULL"

    release_append.set()
    assert not worker.close(clean=True)
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["status"] == "FAILED"
    assert worker.durable_count == 2
    assert worker.rejected_count == 1
    assert final["records"] == 2


def test_async_intake_worker_persistence_failure_is_not_acknowledged(tmp_path, monkeypatch):
    journal_store = journal(tmp_path)
    failed = threading.Event()

    def fail_append(*args, **kwargs):
        failed.set()
        raise OSError("disk unavailable")

    monkeypatch.setattr(journal_store, "append_batch", fail_append)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    assert worker.submit_tick(
        {"instrument_token": 123},
        received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
    )
    assert failed.wait(timeout=1)
    assert not worker.close(clean=True)
    assert worker.failed
    assert worker.durable_count == 0
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["status"] == "FAILED"


def test_async_intake_worker_rejects_non_json_tick_without_raising(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    assert worker.submit_tick(
        {"instrument_token": 123, "invalid": object()},
        received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
    )
    assert not worker.close(clean=True)
    assert worker.failed
    assert worker.rejected_count == 1
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["status"] == "FAILED"


def test_async_intake_worker_owns_journal_writes_on_background_thread(tmp_path, monkeypatch):
    journal_store = journal(tmp_path)
    append_threads: list[int] = []
    caller_thread = threading.get_ident()
    original_append = journal_store.append_batch

    def recording_append(*args, **kwargs):
        append_threads.append(threading.get_ident())
        return original_append(*args, **kwargs)

    monkeypatch.setattr(journal_store, "append_batch", recording_append)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    assert worker.submit_tick(
        {"instrument_token": 123},
        received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
    )
    assert worker.close(clean=True)
    assert append_threads and caller_thread not in append_threads


def test_async_intake_worker_drains_accepted_records_on_unclean_shutdown(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_tick({"instrument_token": 123}, received_at=received_at)
    assert worker.submit_tick({"instrument_token": 456}, received_at=received_at)

    assert not worker.close(clean=False)
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["status"] == "FAILED"
    assert final["records"] == 2
    assert worker.durable_count == 2


def test_acknowledgement_checkpoint_detects_payload_hash_tampering(tmp_path):
    store = journal(tmp_path)
    append(store, b"first-payload")
    store.close(clean=True, audit_job_id="job-1")
    ack_path = store.directory / "ack-000000000001.json"
    ack = json.loads(ack_path.read_text())
    ack["payload_sha256"][0] = "0" * 64
    ack_path.write_text(json.dumps(ack))
    with pytest.raises(module.CaptureFailure, match="acknowledgement"):
        module.verify_sealed_session(store.directory)


def test_acknowledgement_checkpoint_is_required_for_new_journal_sessions(tmp_path):
    store = journal(tmp_path)
    append(store, b"durable-payload")
    store.close(clean=True, audit_job_id="job-1")
    (store.directory / "ack-000000000001.json").unlink()
    with pytest.raises(module.CaptureFailure, match="acknowledgement count"):
        module.verify_sealed_session(store.directory)


def test_batched_journal_append_creates_one_ack_for_ordered_records(tmp_path):
    store = journal(tmp_path)
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    records = tuple(
        (
            payload,
            received_at,
            "kite_decoded_tick_json@1",
            None,
            None,
            str(token),
        )
        for token, payload in ((123, b"first"), (456, b"second"))
    )
    assert store.append_batch(records) == (
        "frame-000000000001",
        "frame-000000000002",
    )
    store.close(clean=True, audit_job_id="job-1")
    assert json.loads((store.directory / "session_final.json").read_text())[
        "acknowledgement_count"
    ] == 1
    events = read_envelopes(module.verify_sealed_session(store.directory))
    assert [item["instrument_ref"] for item in events] == ["123", "456"]


def test_acknowledgement_rejects_inaccurate_segment_coverage(tmp_path):
    store = journal(tmp_path, max_segment_records=1)
    received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
    store.append_batch(
        (
            (b"first", received_at, "kite_decoded_tick_json@1", None, None, "123"),
            (b"second", received_at, "kite_decoded_tick_json@1", None, None, "456"),
        )
    )
    store.close(clean=True, audit_job_id="job-1")
    ack_path = store.directory / "ack-000000000001.json"
    ack = json.loads(ack_path.read_text(encoding="utf-8"))
    ack["segments"] = ["segment-000001.jsonl"]
    ack_path.write_text(json.dumps(ack), encoding="utf-8")
    with pytest.raises(module.CaptureFailure, match="acknowledgement contract"):
        module.verify_sealed_session(store.directory)


def test_async_intake_submission_does_not_serialize_on_callback_thread(tmp_path, monkeypatch):
    journal_store = journal(tmp_path)
    encoding_started = threading.Event()
    release_encoding = threading.Event()
    submitted = threading.Event()
    original_encode = module.RawFrameJournalWorker._encode_tick

    def blocked_encode(
        cls: type[module.RawFrameJournalWorker],
        tick: dict[str, Any],
        received_at: datetime,
        instrument_ref: str | None = None,
    ) -> tuple[bytes, datetime, str, datetime | None, str | None, str | None]:
        encoding_started.set()
        assert release_encoding.wait(timeout=2)
        return original_encode(tick, received_at, instrument_ref)

    monkeypatch.setattr(
        module.RawFrameJournalWorker,
        "_encode_tick",
        classmethod(blocked_encode),
    )
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    def submit() -> None:
        assert worker.submit_tick(
            {"instrument_token": 123},
            received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
        )
        submitted.set()

    submitter = threading.Thread(target=submit)
    submitter.start()
    assert submitted.wait(timeout=0.2)
    assert encoding_started.wait(timeout=1)
    release_encoding.set()
    submitter.join(timeout=1)
    assert not submitter.is_alive()
    assert worker.close(clean=True)

def test_async_intake_worker_preserves_native_source_observation_bytes(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    payload = b'{"source_label":"native","snapshot":{"underlying":"NIFTY"}}'
    received_at = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    assert worker.submit_observation(
        payload,
        payload_format="native-option-chain-snapshot@1",
        received_at=received_at,
        instrument_ref="NIFTY:2026-12-03",
    )
    assert worker.close(clean=True)
    events = read_envelopes(module.verify_sealed_session(journal_store.directory))
    assert len(events) == 1
    assert base64.b64decode(events[0]["payload_base64"]) == payload
    assert events[0]["payload_format"] == "native-option-chain-snapshot@1"
    assert events[0]["instrument_ref"] == "NIFTY:2026-12-03"
    assert events[0]["payload_sha256"] == module.hashlib.sha256(payload).hexdigest()


def test_async_intake_worker_rejects_invalid_native_observation(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    with pytest.raises(ValueError, match="1 byte to 1 MiB"):
        worker.submit_observation(
            b"",
            payload_format="native-option-chain-snapshot@1",
            received_at=datetime(2026, 11, 30, 10, 0, tzinfo=UTC),
        )
    assert worker.close(clean=False) is False

def test_mark_failed_closes_intake_and_prevents_clean_session(tmp_path):
    journal_store = journal(tmp_path)
    worker = module.RawFrameJournalWorker(
        journal_store,
        audit_job_id="capture-job",
    )
    worker.mark_failed("NATIVE_OPTION_CHAIN_ENCODE_FAILED:ValueError")
    assert worker.failed
    assert not worker.submit_tick(
        {"instrument_token": 123},
        received_at=datetime(2026, 11, 30, 10, 0, tzinfo=UTC),
    )
    assert not worker.close(clean=True)
    final = json.loads((journal_store.directory / "session_final.json").read_text())
    assert final["status"] == "FAILED"
    assert worker.last_error == "INTAKE_NOT_ACCEPTING" or worker.last_error.startswith(
        "NATIVE_OPTION_CHAIN_ENCODE_FAILED:"
    )



def test_source_specific_journal_preserves_provider_identity(tmp_path):
    store = module.RawFrameJournal(
        tmp_path / "historical-session",
        "historical-session",
        source="kite_rest_historical",
        origin_kind="historical_import",
    )
    worker = module.RawFrameJournalWorker(
        store,
        audit_job_id="capture-job",
        queue_capacity=2,
    )
    received_at = datetime(2026, 10, 30, 10, 1, tzinfo=UTC)
    payload = b'{"date":"2026-10-30T10:00:00+05:30","open":100}'
    assert worker.submit_observation(
        payload,
        payload_format="kite_historical_candle_json@1",
        received_at=received_at,
        exchange_ts=received_at,
        instrument_ref="NSE:NIFTY:256265",
    )
    assert worker.close(clean=True)
    start = json.loads((store.directory / "session_start.json").read_text())
    event = read_envelopes(module.verify_sealed_session(store.directory))[0]
    assert start["source"] == "kite_rest_historical"
    assert start["origin_kind"] == "historical_import"
    assert event["source"] == "kite_rest_historical"
    assert event["payload_format"] == "kite_historical_candle_json@1"
    assert base64.b64decode(event["payload_base64"]) == payload
    assert event["instrument_ref"] == "NSE:NIFTY:256265"
    assert event["origin_kind"] == "historical_import"


def test_websocket_tick_submission_rejects_non_websocket_journal(tmp_path):
    store = module.RawFrameJournal(
        tmp_path / "historical-session",
        "historical-session",
        source="kite_rest_historical",
        origin_kind="historical_import",
    )
    worker = module.RawFrameJournalWorker(store, audit_job_id="capture-job")
    with pytest.raises(module.CaptureFailure, match="kite_websocket journal"):
        worker.submit_tick(
            {"instrument_token": 123},
            received_at=datetime(2026, 10, 30, 10, 0, tzinfo=UTC),
        )
    assert worker.close(clean=True)

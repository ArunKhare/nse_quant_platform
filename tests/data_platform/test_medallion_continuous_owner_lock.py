"""Process-level tests for the continuous Medallion owner lock lifecycle."""

from __future__ import annotations

from multiprocessing import get_context
from pathlib import Path
from typing import Any

import pytest

from nse_quant.data_platform.medallion_capture_consumer import (
    MedallionCaptureConsumer,
    MedallionOwnerAlreadyRunning,
)


def _hold_run_forever_lock(
    journal_root: Path,
    medallion_root: Path,
    ready_connection: Any,
    release: Any,
) -> None:
    """Pause run_forever during store opening while its process lock is held."""
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="continuous-owner-test",
        code_revision="test-revision",
        poll_seconds=0.01,
    )

    def block_store_open() -> None:
        ready_connection.send("RUN_FOREVER_LOCK_HELD")
        if not release.wait(30):
            raise TimeoutError("Test did not release the continuous owner")
        raise RuntimeError("TEST_OWNER_STOP")

    # Replace only the first operation inside run_forever. The real
    # run_forever context manager still acquires and owns the OS lock.
    setattr(consumer, "_open_store", block_store_open)
    try:
        consumer.run_forever()
    except RuntimeError as exc:
        if str(exc) != "TEST_OWNER_STOP":
            raise
    finally:
        ready_connection.close()


def _consumer(journal_root: Path, medallion_root: Path) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="competing-owner-test",
        code_revision="test-revision",
        poll_seconds=0.01,
    )


def test_run_forever_holds_exclusive_process_lock_until_exit(tmp_path: Path) -> None:
    """A competing process is rejected until the continuous owner exits."""
    journal_root = tmp_path / "journals"
    medallion_root = tmp_path / "medallion"
    journal_root.mkdir()
    context = get_context("spawn")
    ready_receiver, ready_sender = context.Pipe(duplex=False)
    release = context.Event()
    process = context.Process(
        target=_hold_run_forever_lock,
        args=(journal_root, medallion_root, ready_sender, release),
    )
    competitor = _consumer(journal_root, medallion_root)

    try:
        process.start()
        ready_sender.close()
        assert ready_receiver.poll(30), "Continuous owner did not reach its locked store-open stage"
        assert ready_receiver.recv() == "RUN_FOREVER_LOCK_HELD"

        with pytest.raises(MedallionOwnerAlreadyRunning):
            with competitor._owner_lock():
                pass

        release.set()
        process.join(timeout=10)
        assert not process.is_alive()
        assert process.exitcode == 0

        # OS lock release is automatic when the continuous owner exits.
        with competitor._owner_lock():
            pass
    finally:
        release.set()
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
        ready_receiver.close()
        ready_sender.close()

"""Read-only OS lock and sidecar inventory tests."""

from __future__ import annotations

from multiprocessing import get_context
from pathlib import Path
from typing import Any

import pytest

from nse_quant.ops import market_data_writer_ownership as ownership
from nse_quant.ops.market_data_writer_ownership import (
    inspect_market_data_writer_ownership,
    probe_process_lock,
)
from nse_quant.ops.paper_loop_lock import OperationalProcessLock


def _hold_operational_lock(path: Path, ready: Any, stop: Any) -> None:
    lock = OperationalProcessLock(path, role="kite_stream")
    lock.acquire()
    ready.set()
    stop.wait(15)
    lock.release()


def test_missing_lock_is_not_mistaken_for_an_active_owner(tmp_path):
    result = probe_process_lock(tmp_path / "missing.lock")

    assert result["status"] == "MISSING"


def test_held_process_lock_is_detected_across_processes(tmp_path):
    path = tmp_path / "kite_stream.lock"
    context = get_context("spawn")
    ready = context.Event()
    stop = context.Event()
    process = context.Process(target=_hold_operational_lock, args=(path, ready, stop))
    process.start()
    try:
        assert ready.wait(10)
        assert probe_process_lock(path)["status"] == "HELD"
    finally:
        stop.set()
        process.join(timeout=10)
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
    assert process.exitcode == 0


def test_unheld_persistent_lock_file_is_not_mistaken_for_an_active_owner(tmp_path):
    path = tmp_path / "owner.lock"
    path.write_bytes(b"0")

    result = probe_process_lock(path)

    assert result["status"] == "NOT_HELD"
    assert path.read_bytes() == b"0"


def test_unsupported_os_lock_error_is_not_reported_as_held(tmp_path, monkeypatch):
    path = tmp_path / "unsupported.lock"
    path.write_bytes(b"0")

    def unsupported(_handle):
        raise OSError(95, "locking is unsupported")

    monkeypatch.setattr(ownership, "_try_lock", unsupported)

    assert probe_process_lock(path)["status"] == "UNPROBEABLE"


def test_ownership_report_finds_sidecar_database_without_calling_it_an_active_writer(tmp_path):
    data_root = tmp_path / "data"
    medallion_root = data_root / "medallion"
    medallion_root.mkdir(parents=True)
    (medallion_root / "medallion.duckdb").write_bytes(b"db")
    (medallion_root / "bronze").mkdir()
    sidecar = medallion_root / "bronze" / "legacy_capture.duckdb"
    sidecar.write_bytes(b"sidecar")
    journal = medallion_root / "bronze" / "journals" / "session-1"
    journal.mkdir(parents=True)
    (journal / "audit.duckdb").write_bytes(b"audit")

    report = inspect_market_data_writer_ownership(
        data_root=data_root,
        medallion_root=medallion_root,
    )

    assert report["status"] == "REVIEW_REQUIRED"
    assert report["unified_medallion_db_present"] is True
    assert report["unexpected_sidecar_databases"] == [str(sidecar)]
    assert report["unsafe_sidecar_database_symlinks"] == []
    assert "audit.duckdb" not in str(report["unexpected_sidecar_databases"])


def test_symlinked_lock_is_rejected(tmp_path):
    target = tmp_path / "target.lock"
    target.write_bytes(b"0")
    link = tmp_path / "linked.lock"
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("Symlink creation is unavailable on this Windows environment")

    assert probe_process_lock(link)["status"] == "UNSAFE_SYMLINK"

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

from nse_quant.ops.paper_loop_lock import OperationalProcessLock, PaperLoopProcessLock


def _attempt_lock_from_child(path: Path) -> subprocess.CompletedProcess[str]:
    project_root = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    source_root = str(project_root / "src")
    env["PYTHONPATH"] = source_root + os.pathsep + env.get("PYTHONPATH", "")
    code = (
        "from nse_quant.ops.paper_loop_lock import PaperLoopProcessLock; "
        f"lock = PaperLoopProcessLock({str(path)!r}); "
        "lock.acquire(); lock.release()"
    )
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=project_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_operational_paper_loop_lock_excludes_second_process_and_releases(tmp_path: Path) -> None:
    lock_path = tmp_path / "paper-loop.lock"
    owner = PaperLoopProcessLock(lock_path)
    owner.acquire()
    try:
        competing = _attempt_lock_from_child(lock_path)
        assert competing.returncode != 0
        assert "paper_loop_already_running" in competing.stderr
    finally:
        owner.release()

    restarted = _attempt_lock_from_child(lock_path)
    assert restarted.returncode == 0, restarted.stderr


def test_lock_release_is_idempotent_and_reacquirable(tmp_path: Path) -> None:
    lock = PaperLoopProcessLock(tmp_path / "paper-loop.lock")
    lock.acquire()
    lock.release()
    lock.release()

    with PaperLoopProcessLock(tmp_path / "paper-loop.lock"):
        pass


def test_process_lock_is_released_after_owner_process_is_terminated(tmp_path: Path) -> None:
    lock_path = tmp_path / "paper-loop-crash.lock"
    project_root = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    source_root = str(project_root / "src")
    env["PYTHONPATH"] = source_root + os.pathsep + env.get("PYTHONPATH", "")
    code = (
        "import time; "
        "from nse_quant.ops.paper_loop_lock import PaperLoopProcessLock; "
        f"lock = PaperLoopProcessLock({str(lock_path)!r}); "
        "lock.acquire(); time.sleep(60)"
    )
    owner = subprocess.Popen(
        [sys.executable, "-c", code],
        cwd=project_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if lock_path.exists() and lock_path.stat().st_size > 1:
                break
            if owner.poll() is not None:
                raise AssertionError("lock owner exited before acquiring the process lock")
            time.sleep(0.05)
        else:
            raise AssertionError("lock owner did not publish its owner metadata")

        owner.terminate()
        owner.wait(timeout=10)
        restarted = _attempt_lock_from_child(lock_path)
        assert restarted.returncode == 0, restarted.stderr
    finally:
        if owner.poll() is None:
            owner.kill()
            owner.wait(timeout=10)



def test_kite_stream_lock_excludes_a_second_market_data_writer(tmp_path: Path) -> None:
    lock_path = tmp_path / "market-data.lock"
    owner = OperationalProcessLock(lock_path, role="kite_stream")
    owner.acquire()
    try:
        project_root = Path(__file__).resolve().parents[2]
        env = os.environ.copy()
        source_root = str(project_root / "src")
        env["PYTHONPATH"] = source_root + os.pathsep + env.get("PYTHONPATH", "")
        code = (
            "from nse_quant.ops.paper_loop_lock import OperationalProcessLock; "
            f"lock = OperationalProcessLock({str(lock_path)!r}, role='kite_stream'); "
            "lock.acquire(); lock.release()"
        )
        competing = subprocess.run(
            [sys.executable, "-c", code],
            cwd=project_root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert competing.returncode != 0
        assert "kite_stream_already_running" in competing.stderr
    finally:
        owner.release()

    with OperationalProcessLock(lock_path, role="kite_stream"):
        pass

"""Cross-process single-writer locks for operational process roles."""

from __future__ import annotations

import json
import os
import socket
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Protocol, cast
from uuid import uuid4


class _PosixFileLocking(Protocol):
    LOCK_EX: int
    LOCK_NB: int
    LOCK_UN: int

    def flock(self, fd: int, operation: int) -> None: ...


def _lock_posix(handle: IO[bytes]) -> None:
    import fcntl

    locking = cast(_PosixFileLocking, fcntl)
    locking.flock(handle.fileno(), locking.LOCK_EX | locking.LOCK_NB)


def _unlock_posix(handle: IO[bytes]) -> None:
    import fcntl

    locking = cast(_PosixFileLocking, fcntl)
    locking.flock(handle.fileno(), locking.LOCK_UN)


class OperationalProcessLock:
    """Hold an OS-released single-writer lock for one operational process role.

    The lock file is intentionally persistent: ownership is represented by the
    kernel lock, not by file existence or a stale PID record. The OS releases
    the lock after normal exit, termination, or process crash.
    """

    def __init__(self, path: str | Path, *, role: str) -> None:
        if not role or not role.replace("_", "").isalnum() or not role[0].islower():
            raise ValueError("invalid_operational_lock_role")
        self.path = Path(path).expanduser().resolve()
        self.role = role
        self._handle: IO[bytes] | None = None
        self.owner_id = uuid4().hex

    def acquire(self) -> None:
        if self._handle is not None:
            raise RuntimeError(f"{self.role}_process_lock_already_acquired")

        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.path.open("a+b")
        locked = False
        try:
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b" ")
                handle.flush()
            handle.seek(0)

            if os.name == "nt":
                import msvcrt

                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    locked = True
                except OSError as exc:
                    raise RuntimeError(f"{self.role}_already_running") from exc
            else:
                try:
                    _lock_posix(handle)
                    locked = True
                except OSError as exc:
                    raise RuntimeError(f"{self.role}_already_running") from exc

            metadata = {
                "role": self.role,
                "owner_id": self.owner_id,
                "pid": os.getpid(),
                "hostname": socket.gethostname(),
                "acquired_at": datetime.now(UTC).isoformat(),
            }
            handle.seek(1)
            handle.truncate()
            handle.write(json.dumps(metadata, sort_keys=True).encode("utf-8"))
            handle.flush()
            self._handle = handle
        except BaseException:
            if locked:
                try:
                    if os.name == "nt":
                        import msvcrt

                        handle.seek(0)
                        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        _unlock_posix(handle)
                finally:
                    handle.close()
            else:
                handle.close()
            raise

    def release(self) -> None:
        handle = self._handle
        if handle is None:
            return
        self._handle = None
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                _unlock_posix(handle)
        finally:
            handle.close()

    def __enter__(self) -> OperationalProcessLock:
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


class PaperLoopProcessLock(OperationalProcessLock):
    """Compatibility wrapper for the paper-loop single-writer lock."""

    def __init__(self, path: str | Path) -> None:
        super().__init__(path, role="paper_loop")

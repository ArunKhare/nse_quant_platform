"""Cross-process single-writer locks for operational process roles."""

from __future__ import annotations

import logging
import os
import socket
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Protocol, cast
from uuid import uuid4

from nse_quant.data_platform.json_codec import JSONDecodeError, dumps_bytes, loads

logger = logging.getLogger(__name__)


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


def _read_holder_metadata(path: Path) -> dict[str, Any] | None:
    """Best-effort read of the current lock holder metadata for diagnostics."""
    try:
        raw = path.read_bytes()
        if len(raw) <= 1:
            return None
        parsed = loads(raw[1:])
        return parsed if isinstance(parsed, dict) else None
    except (OSError, ValueError, JSONDecodeError):
        return None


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

            try:
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    _lock_posix(handle)
                locked = True
            except OSError as exc:
                holder = _read_holder_metadata(self.path)
                logger.warning(
                    "Operational lock contention role=%s path=%s pid=%s holder=%s",
                    self.role,
                    self.path,
                    os.getpid(),
                    holder,
                )
                raise RuntimeError(f"{self.role}_already_running") from exc

            metadata = {
                "role": self.role,
                "owner_id": self.owner_id,
                "pid": os.getpid(),
                "ppid": os.getppid(),
                "hostname": socket.gethostname(),
                "acquired_at": datetime.now(UTC).isoformat(),
            }
            handle.seek(1)
            handle.truncate()
            handle.write(dumps_bytes(metadata, sort_keys=True))
            handle.flush()
            self._handle = handle
            logger.info(
                "Operational lock acquired role=%s path=%s pid=%s ppid=%s owner_id=%s",
                self.role,
                self.path,
                metadata["pid"],
                metadata["ppid"],
                self.owner_id,
            )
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
            logger.info(
                "Operational lock released role=%s path=%s pid=%s owner_id=%s",
                self.role,
                self.path,
                os.getpid(),
                self.owner_id,
            )
        except OSError:
            logger.exception(
                "Operational lock release failed role=%s path=%s pid=%s",
                self.role,
                self.path,
                os.getpid(),
            )
            raise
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

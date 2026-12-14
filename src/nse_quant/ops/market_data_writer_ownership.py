"""Read-only inspection of the governed live-capture and Medallion owner locks."""

from __future__ import annotations

import errno
import json
import os
import socket
from pathlib import Path
from typing import Any


def _try_lock(handle: Any) -> None:
    handle.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        fcntl = __import__("fcntl")

        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock(handle: Any) -> None:
    handle.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        fcntl = __import__("fcntl")

        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def probe_process_lock(path: Path) -> dict[str, object]:
    """Probe the OS lock without creating or modifying the persistent lock file."""
    if path.is_symlink():
        return {"status": "UNSAFE_SYMLINK", "path": str(path)}
    if not path.exists():
        return {"status": "MISSING", "path": str(path)}
    if not path.is_file() or path.stat().st_size < 1:
        return {"status": "UNPROBEABLE", "path": str(path), "reason": "LOCK_FILE_EMPTY_OR_NOT_REGULAR"}
    try:
        with path.open("r+b") as handle:
            try:
                _try_lock(handle)
            except OSError as exc:
                conflict_errnos = {
                    errno.EACCES,
                    errno.EAGAIN,
                    errno.EDEADLK,
                    getattr(errno, "EDEADLOCK", errno.EDEADLK),
                }
                if exc.errno not in conflict_errnos:
                    return {
                        "status": "UNPROBEABLE",
                        "path": str(path),
                        "reason": type(exc).__name__,
                    }
                metadata: dict[str, object] = {}
                try:
                    handle.seek(1)
                    raw = handle.read(4096)
                    decoded = json.loads(raw) if raw.strip() else None
                    if isinstance(decoded, dict):
                        metadata = {
                            key: decoded[key]
                            for key in ("role", "pid", "hostname", "owner_id", "acquired_at")
                            if key in decoded
                        }
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    metadata = {}
                return {"status": "HELD", "path": str(path), **metadata}
            else:
                _unlock(handle)
                return {"status": "NOT_HELD", "path": str(path)}
    except OSError as exc:
        return {
            "status": "UNPROBEABLE",
            "path": str(path),
            "reason": type(exc).__name__,
        }


def inspect_market_data_writer_ownership(
    *,
    data_root: Path,
    medallion_root: Path,
) -> dict[str, Any]:
    """Inspect lock ownership and persistent sidecar DB inventory without writes."""
    data = data_root.expanduser()
    root = medallion_root.expanduser()
    if data.is_symlink() or root.is_symlink():
        raise ValueError("MARKET_DATA_OWNERSHIP_ROOT_SYMLINK")
    owner_db = root / "medallion.duckdb"
    kite_lock = probe_process_lock(data / "kite_stream.lock")
    owner_lock = probe_process_lock(root / ".locks" / "medallion-store-owner.lock")

    sidecars: list[str] = []
    unsafe_sidecar_symlinks: list[str] = []
    if root.is_dir():
        for directory, dirnames, filenames in os.walk(root, followlinks=False):
            current = Path(directory)
            dirnames[:] = [
                name for name in dirnames
                if not (current / name).is_symlink() and name not in {"journals", "manifests", ".locks"}
            ]
            for filename in filenames:
                candidate = current / filename
                if filename.lower().endswith(".duckdb") and candidate != owner_db:
                    if candidate.is_symlink():
                        unsafe_sidecar_symlinks.append(str(candidate))
                    else:
                        sidecars.append(str(candidate))
    sidecars.sort()
    unsafe_sidecar_symlinks.sort()
    locks_held = kite_lock["status"] == "HELD" and owner_lock["status"] == "HELD"
    database_present = owner_db.is_file() and not owner_db.is_symlink()
    status = (
        "PASS"
        if locks_held and database_present and not sidecars and not unsafe_sidecar_symlinks
        else "REVIEW_REQUIRED"
    )
    return {
        "status": status,
        "observed_host": socket.gethostname(),
        "unified_medallion_db": str(owner_db),
        "unified_medallion_db_present": database_present,
        "writers": {
            "kite_stream": kite_lock,
            "medallion_store_owner": owner_lock,
        },
        "unexpected_sidecar_databases": sidecars,
        "unsafe_sidecar_database_symlinks": unsafe_sidecar_symlinks,
        "scope_limitations": [
            "OS lock probes verify only the two governed process-role locks.",
            "A PASS does not enumerate arbitrary processes or prove absence of every possible DuckDB reader.",
            "A sidecar database path is an inventory finding, not proof that it currently has an active writer.",
            "Redis heartbeat telemetry is supplementary and is not substituted for OS lock ownership.",
        ],
        "decision_eligibility_asserted": False,
        "trading_authority": False,
    }

"""Local, write-once lifecycle evidence and bounded maintenance policy."""

from __future__ import annotations

import csv
import os
import shutil
import subprocess
import sys
import time
import tomllib
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform.bronze_lifecycle_evidence import Doc, Store, checked, require, safe_id
from nse_quant.data_platform.bronze_parquet_reader import RoutingCache, RowCheck
from nse_quant.data_platform.json_codec import dumps_pretty, dumps_str, sha256_file
from nse_quant.ops.market_data_writer_ownership import probe_process_lock

# Only the current run's progress mirror is replaceable. Never retry an event or a data operation.
_PROGRESS_DELAYS = (0.025, 0.050, 0.100, 0.200, 0.400, 0.800)


@dataclass(frozen=True)
class Policy:
    max_sessions: int = 10
    max_runtime_minutes: int = 180
    chunk_rows: int = 250_000
    checkpoint_every_chunks: int = 4
    max_chunks: int = 0
    minimum_archive_age_days: int = 7
    minimum_free_gib: int = 40
    memory_limit_gib: int = 20
    plan_ttl_hours: int = 24
    threads: int = 4
    compare_workers: int = 4
    hash_workers: int = 4
    window_rows: int = 100_000

    @classmethod
    def load(cls, config: Path | None, overrides: Doc) -> Policy:
        values = tomllib.loads(config.read_text(encoding="utf-8")) if config else {}
        keys = asdict(cls())
        require(not values.keys() - keys.keys(), "UNKNOWN_POLICY_KEY")
        values.update({k: v for k, v in overrides.items() if k in keys and v is not None})
        for k, v in values.items():
            require(
                type(v) is int and v >= (0 if k in {"minimum_archive_age_days", "max_chunks"} else 1),
                f"INVALID_POLICY:{k}",
            )
        result = cls(**values)
        require(
            result.plan_ttl_hours <= 24
            and result.threads <= 64
            and result.compare_workers <= 4
            and result.hash_workers <= 8
            and result.window_rows <= 250_000
            and result.window_rows * result.compare_workers <= 500_000
            and result.chunk_rows <= 1_000_000
            and result.max_sessions <= 1000
            and result.max_runtime_minutes <= 1440
            and result.memory_limit_gib <= 512
            and result.minimum_archive_age_days <= 36_500,
            "UNBOUNDED_POLICY",
        )
        return result


def now() -> str:
    return datetime.now(UTC).isoformat()


def other_writers(store: Store, *, initial: bool = False) -> None:
    """The store-owner lock is already held. Also exclude capture and legacy operators."""
    for lock in (
        store.root.parent / "kite_stream.lock",
        store.root.parent / "operational" / "paper_orders.lock",
        store.root / ".locks" / "medallion-reconciliation.lock",
    ):
        require(
            probe_process_lock(checked(lock))["status"] in {"NOT_HELD", "MISSING"}, f"BUSY_OR_UNCERTAIN:{lock.name}"
        )
    if initial and os.name == "nt":
        # Legacy one-off jobs can close DuckDB between sessions without holding a role lock.
        check = r"""
        $ErrorActionPreference = 'Stop'
        $legacy = '(^|[\\/\s"])(tierA_remaining[\w.-]*|offload_bronze_parquet|plan_bronze_lifecycle|' +
                  'verify_silver_parity|replay_pruned_silver_session|run_medallion_store_owner|run_paper_loop)\.py($|[\s"])'
        $busy = Get-CimInstance Win32_Process | Where-Object {
            $_.Name -eq 'duckdb.exe' -or
            ($_.Name -match '^(pythonw?|uv)\.exe$' -and $_.CommandLine -match $legacy)
        }
        if ($busy) { exit 1 }
        """
        try:
            result = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", check],
                capture_output=True,
                timeout=30,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("WINDOWS_JOB_PROBE_TIMED_OUT") from exc
        require(result.returncode == 0, "WINDOWS_DATA_JOB_ACTIVE_OR_CHECK_FAILED")


def write(path: Path, data: Doc) -> None:
    checked(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as f:
        f.write(dumps_pretty(data, allow_nan=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def copy_checked(src: Path, dst: Path) -> None:
    """Never overwrite an earlier recovery copy, including a conflicting backup."""
    digest = sha256_file(checked(src))
    checked(dst)
    if not dst.exists():
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(f".{dst.name}.{uuid.uuid4().hex}.tmp")
        try:
            with src.open("rb") as inp, tmp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            require(sha256_file(tmp) == digest, "COPY_FAILED")
            require(not dst.exists(), "BACKUP_TARGET_CHANGED")
            os.replace(tmp, dst)
        finally:
            tmp.unlink(missing_ok=True)
    require(not src.samefile(dst) and sha256_file(dst) == digest, "BACKUP_MISMATCH")


class Run:
    def __init__(self, store: Store, policy: Policy, mode: str, backup: Path | None, parent: str | None):
        self.store = store
        self.policy = policy
        self.mode = mode
        self.parent = parent
        self.routing = RoutingCache()
        self.backup = backup
        self.id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:12]
        self.path = checked(store.runs / self.id)
        self.path.mkdir(parents=True)
        self.deadline = time.monotonic() + 60 * policy.max_runtime_minutes
        self.results: list[Doc] = []
        self.initial_free = shutil.disk_usage(store.root).free
        self.initial_size = store.db.stat().st_size
        self.metrics: Doc = {}
        self.imported: dict[str, Path] = {}
        self.current = ""
        write(
            self.path / "run_manifest.json",
            {
                "version": 1,
                "run_id": self.id,
                "mode": mode,
                "db": str(store.db),
                "started_at": now(),
                "parent": parent,
                "policy": asdict(policy),
                "backup": str(backup) if backup else None,
            },
        )
        write(
            self.path / "preflight.json",
            {
                "owner_lock": "HELD_BY_LIFECYCLE",
                "other_locks": "CLEAR",
                "free_bytes": self.initial_free,
                "reserve_bytes": self.policy.minimum_free_gib * 1024**3,
                "db_bytes": self.initial_size,
            },
        )
        self.event("STARTED", evidence=str(self.path), backup=str(backup) if backup else "BACKUP_DISABLED")

    def limit(self, extra: int = 0) -> None:
        require(time.monotonic() < self.deadline, "RUNTIME_LIMIT")
        other_writers(self.store)
        require(
            shutil.disk_usage(self.store.root).free >= extra + self.policy.minimum_free_gib * 1024**3, "DISK_RESERVE"
        )

    def session(self, sid: str) -> Path:
        return self.path / "sessions" / safe_id(sid)

    def comparison(self, sid: str, stage: str) -> RowCheck:
        """Log only fully compared windows. Interrupted comparisons restart from the first window."""
        started = time.monotonic()
        last = started
        reported = 0
        workers = min(self.policy.compare_workers, self.policy.threads)

        def report(done: int, total: int) -> None:
            nonlocal last, reported
            current = time.monotonic()
            require(current < self.deadline, "RUNTIME_LIMIT")
            if done in {0, total} or current - last >= 10 or (done - reported) * 10 >= total:
                other_writers(self.store)
                elapsed = current - started
                self.event(
                    "ROW_CHECK",
                    session_id=sid,
                    phase=stage,
                    worker_limit=workers,
                    checked=done,
                    total=total,
                    seconds=round(elapsed, 2),
                    rows_per_second=int(done / max(elapsed, 0.001)),
                )
                last = current
                reported = done

        return RowCheck(workers=workers, window=self.policy.window_rows, report=report)

    def event(self, stage: str, **fields: Any) -> None:
        entry = {"utc": now(), "run_id": self.id, "session_id": self.current, "stage": stage, **fields}
        with (self.path / "events.jsonl").open("a", encoding="utf-8") as f:
            f.write(dumps_str(entry, allow_nan=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self._publish_progress(entry)
        print(stage, self.current, fields, flush=True)

    def _publish_progress(self, entry: Doc) -> None:
        """Retry only a Windows rename of the same closed, synced file, never the JSONL append."""
        target = checked(self.path / "progress.json")
        tmp = target.with_name(f".progress.json.{uuid.uuid4().hex}.tmp")
        stream = tmp.open("xb")
        try:
            with stream:
                stream.write((dumps_pretty(entry, allow_nan=False) + "\n").encode("utf-8"))
                stream.flush()
                os.fsync(stream.fileno())
            for attempt in range(len(_PROGRESS_DELAYS) + 1):
                try:
                    os.replace(tmp, target)
                    return
                except OSError as exc:
                    code = getattr(exc, "winerror", None)
                    if code not in (5, 32, 33):
                        raise
                    if attempt == len(_PROGRESS_DELAYS):
                        # No subsequent work may start with a failed progress publication.
                        if entry["stage"] not in {"PASS", "BLOCKED"}:
                            raise
                        # The durable terminal event already exists. Don't lose the original
                        # verdict or its summary because a reader still holds the old snapshot.
                        self.metrics.update(progress_stale=True, progress_winerror=code)
                        print(
                            f"WARNING: progress.json is stale (WinError {code}); "
                            "check events.jsonl, summary.json and SHA256SUMS.",
                            file=sys.stderr,
                            flush=True,
                        )
                        return
                    self.metrics["progress_replace_retries"] = self.metrics.get("progress_replace_retries", 0) + 1
                    time.sleep(_PROGRESS_DELAYS[attempt])
        finally:
            tmp.unlink(missing_ok=True)

    def finish(self, status: str, error: str = "") -> None:
        self.event(status, error=error)
        summary: Doc = {
            "status": status,
            "run_id": self.id,
            "mode": self.mode,
            "finished_at": now(),
            "error": error,
            "observed_free_delta": shutil.disk_usage(self.store.root).free - self.initial_free,
            "db_file_size_delta": self.store.db.stat().st_size - self.initial_size,
            "backup": str(self.backup) if self.backup else "BACKUP_DISABLED",
            **self.metrics,
            "sessions": self.results,
        }
        for key in (
            "pruned_rows",
            "archived_bytes",
            "archived_source_bytes",
            "unlinked_bytes",
            "unlinked_files",
            "verified_parquet_rows",
        ):
            summary[key] = sum(row.get(key, 0) for row in self.results)
        write(self.path / "summary.json", summary)
        with (self.path / "summary.csv").open("x", newline="", encoding="utf-8") as out:
            columns = [
                "session_id",
                "status",
                "action",
                "reason",
                "kind",
                "pruned_rows",
                "archived_bytes",
                "archived_source_bytes",
                "unlinked_bytes",
                "unlinked_files",
                "verified_parquet_rows",
            ]
            writer = csv.DictWriter(out, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(self.results)
        partial = self.path / ".checksums.pending"
        with partial.open("x", encoding="utf-8") as f:
            for p in sorted(self.path.rglob("*")):
                if p.is_file() and p != partial:
                    f.write(f"{sha256_file(p)}  {p.relative_to(self.path).as_posix()}\n")
            f.flush()
            os.fsync(f.fileno())
        partial.rename(self.path / "SHA256SUMS")

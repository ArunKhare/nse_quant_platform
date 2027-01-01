"""Read-only live CLI dashboard for medallion_store_owner runs.

Tails logs/medallion-store-owner.log incrementally, inspects journal directories
and DuckDB file sizes via stat() only (never opens medallion.duckdb), and
renders a single-screen terminal summary covering all five operational metric groups.
"""

from __future__ import annotations

import argparse
import contextlib
import ctypes
import json
import os
import re
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

IST = timezone(timedelta(hours=5, minutes=30))

_SLOW_APPEND_RE = re.compile(
    r"Bronze slow append\s+"
    r"batch_key=kite:(?P<session>[^:]+):segment-(?P<seg>\d+)\.jsonl:\S+\s+"
    r"inserted=(?P<inserted>\d+)\s+"
    r"artifact_ms=(?P<art>[\d.]+)\s+"
    r"dedup_ms=(?P<dedup>[\d.]+)\s+"
    r"insert_ms=(?P<ins>[\d.]+)\s+"
    r"commit_ms=(?P<commit>[\d.]+)\s+"
    r"total_ms=(?P<total>[\d.]+)"
)


class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def _get_process_rss_bytes(pid: int | None) -> int | None:
    """Return WorkingSetSize in bytes for a Windows PID without external deps."""
    if pid is None or os.name != "nt":
        return None
    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    PROCESS_VM_READ = 0x0010
    kernel32 = ctypes.windll.kernel32
    psapi = ctypes.windll.psapi
    handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, False, pid)
    if not handle:
        return None
    try:
        counters = _PROCESS_MEMORY_COUNTERS()
        counters.cb = ctypes.sizeof(counters)
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
            return int(counters.WorkingSetSize)
        return None
    finally:
        kernel32.CloseHandle(handle)


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _fmt_bytes(num: int | None) -> str:
    if num is None:
        return "n/a"
    val = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if val < 1024.0:
            return f"{val:.2f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.2f} PiB"


def _fmt_age(seconds: float | None) -> str:
    if seconds is None:
        return "n/a"
    s = max(0, int(seconds))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m {s % 60:02d}s"
    h, rem = divmod(s, 3600)
    return f"{h}h {rem // 60:02d}m"


def _percentile(values: deque[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def _progress_bar(done: int, total: int, width: int = 24) -> str:
    if total <= 0:
        return "[" + ("-" * width) + "]   0.0%"
    ratio = min(1.0, max(0.0, done / total))
    filled = int(round(ratio * width))
    return "[" + ("#" * filled) + ("-" * (width - filled)) + f"] {ratio * 100:5.1f}%"


def _iter_json_objects(line: str) -> list[dict[str, Any]]:
    """Extract one or more JSON objects from a log line (handles concatenated JSON)."""
    out: list[dict[str, Any]] = []
    decoder = json.JSONDecoder()
    idx = 0
    n = len(line)
    while idx < n:
        start = line.find("{", idx)
        if start == -1:
            break
        try:
            obj, end = decoder.raw_decode(line, start)
        except json.JSONDecodeError:
            idx = start + 1
            continue
        if isinstance(obj, dict):
            out.append(obj)
        idx = end
    return out


@dataclass
class OwnerDashboardState:
    # 1. Owner liveness & cycle health
    pid: int | None = None
    run_id: str | None = None
    started_at: datetime | None = None
    last_heartbeat_at: datetime | None = None
    current_stage: str = "unknown"
    elapsed_seconds: float | None = None
    restart_count: int = 0
    failed_count: int = 0
    last_failure: str | None = None
    last_cycle_seconds: float | None = None
    last_cycle_at: datetime | None = None
    stage_timings: dict[str, tuple[float, str]] = field(default_factory=dict)
    duckdb_memory_limit: str = "n/a"
    duckdb_checkpoint_threshold: str = "n/a"

    # 2. Capture & Bronze ingestion
    active_session: str | None = None
    active_session_total_segments: int | None = None
    active_session_latest_seg: int = 0
    last_preload_session: str | None = None
    last_preload_batches: int | None = None
    last_preload_ms: float | None = None
    seg_progress_points: deque[tuple[datetime, int]] = field(default_factory=lambda: deque(maxlen=400))
    dedup_ms_window: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    insert_ms_window: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    commit_ms_window: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    total_ms_window: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    open_captures: dict[str, dict[str, Any]] = field(default_factory=dict)
    completed_sessions: set[str] = field(default_factory=set)

    # 3. Reference & Silver replay
    rate_status: str = "n/a"
    rate_session_day: str | None = None
    deferred_silver_count: int | None = None
    deferred_large_count: int | None = None
    already_completed_count: int | None = None
    last_silver_replay: str | None = None

    # 4. Gold coverage & decision context
    gold_coverage_status: str = "n/a"
    gold_verified: list[str] = field(default_factory=list)
    gold_missing: list[str] = field(default_factory=list)
    decision_context_status: str = "n/a"
    decision_context_reason: str = ""
    family_freshness: dict[str, tuple[str, float | None]] = field(default_factory=dict)

    def _reset_session_metrics(self, session_id: str, total_segments: int | None = None) -> None:
        if self.active_session != session_id:
            self.active_session = session_id
            self.active_session_latest_seg = 0
            self.seg_progress_points.clear()
            self.dedup_ms_window.clear()
            self.insert_ms_window.clear()
            self.commit_ms_window.clear()
            self.total_ms_window.clear()
        if total_segments is not None:
            self.active_session_total_segments = total_segments

    def consume(self, obj: dict[str, Any]) -> None:
        event = obj.get("event")
        ts = _parse_iso(obj.get("timestamp"))

        if event == "OWNER_STARTING":
            self.restart_count += 1
            self.pid = obj.get("pid")
            self.run_id = obj.get("run_id")
            self.started_at = ts
            self.last_heartbeat_at = ts
            self.current_stage = "starting"
            self.elapsed_seconds = 0.0
            self.failed_count = 0
            self.last_failure = None
            self.open_captures.clear()
            return

        if event == "OWNER_PROCESS_ALIVE":
            self.pid = obj.get("pid", self.pid)
            self.last_heartbeat_at = ts or self.last_heartbeat_at
            self.current_stage = str(obj.get("current_stage", self.current_stage))
            if obj.get("elapsed_seconds") is not None:
                self.elapsed_seconds = float(obj["elapsed_seconds"])
            return

        if event == "OWNER_FAILED":
            self.failed_count += 1
            err = obj.get("error_type", "Error")
            reason = str(obj.get("reason", "")).splitlines()[0][:90]
            self.last_failure = f"{err}: {reason}"
            return

        if event == "DUCKDB_CONNECTION_SETTINGS":
            self.duckdb_memory_limit = str(obj.get("memory_limit", self.duckdb_memory_limit))
            self.duckdb_checkpoint_threshold = str(obj.get("checkpoint_threshold", self.duckdb_checkpoint_threshold))
            return

        if event == "OWNER_CYCLE_TIMING":
            if obj.get("cycle_seconds") is not None:
                self.last_cycle_seconds = float(obj["cycle_seconds"])
            self.last_cycle_at = ts
            raw_stages = obj.get("stage_timings")
            if isinstance(raw_stages, dict):
                self.stage_timings = {
                    k: (float(v.get("elapsed_seconds", 0.0)), str(v.get("status", "")))
                    for k, v in raw_stages.items()
                    if isinstance(v, dict)
                }
            return

        if event == "CAPTURE_SESSION_PRELOAD_COMPLETED":
            self.last_preload_session = obj.get("session_id")
            self.last_preload_batches = obj.get("batch_rows")
            if obj.get("duration_ms") is not None:
                self.last_preload_ms = float(obj["duration_ms"])
            if self.last_preload_session:
                self._reset_session_metrics(self.last_preload_session)
                if self.last_preload_batches:
                    self.active_session_latest_seg = max(self.active_session_latest_seg, int(self.last_preload_batches))
            return

        if event in ("CAPTURE_SESSION_DISCOVERED", "CAPTURE_SESSION_INGESTION_STARTED"):
            sid = obj.get("session_id")
            if sid:
                seg_count = obj.get("segment_count")
                self._reset_session_metrics(sid, int(seg_count) if seg_count is not None else None)
                preloaded = obj.get("preloaded_committed_segments")
                if preloaded is not None:
                    self.active_session_latest_seg = max(self.active_session_latest_seg, int(preloaded))
            return

        if event == "CAPTURE_SESSION_COMPLETED":
            sid = obj.get("session_id")
            if sid:
                self.completed_sessions.add(str(sid))
            return

        if event == "CAPTURE_SESSION_WAITING_FOR_CLOSE":
            sid = obj.get("session_id")
            if sid:
                self.open_captures[str(sid)] = {
                    "sealed": obj.get("sealed_segments", 0),
                    "files": obj.get("segment_files", 0),
                    "last_update": _parse_iso(obj.get("last_capture_file_update")),
                }
            return

        if event == "CAPTURE_SESSION_SCAN_SUMMARY":
            self.already_completed_count = obj.get("already_completed")
            counts = obj.get("status_counts")
            if isinstance(counts, dict):
                self.deferred_silver_count = int(counts.get("SILVER_REPLAY_DEFERRED", 0))
                self.deferred_large_count = int(counts.get("LARGE_SESSION_DEFERRED_FOR_INITIAL_GOLD", 0))
            return

        if event == "CAPTURE_SESSION_SILVER_REPLAYED":
            sid = str(obj.get("session_id", ""))[:16]
            ms = float(obj.get("duration_ms", 0.0))
            st = obj.get("silver_status", "")
            self.last_silver_replay = f"{sid} ({ms:.0f} ms, {st})"
            return

        if event == "LOG_MESSAGE":
            msg = str(obj.get("message", ""))
            m = _SLOW_APPEND_RE.search(msg)
            if m:
                sid = m.group("session")
                seg = int(m.group("seg"))
                dedup = float(m.group("dedup"))
                ins = float(m.group("ins"))
                commit = float(m.group("commit"))
                total = float(m.group("total"))
                self._reset_session_metrics(sid)
                if seg > self.active_session_latest_seg:
                    self.active_session_latest_seg = seg
                if ts is not None:
                    self.seg_progress_points.append((ts, seg))
                # Exclude one-time Bloom warmup (>5s) from steady-state percentiles
                if dedup < 5000.0:
                    self.dedup_ms_window.append(dedup)
                    self.insert_ms_window.append(ins)
                    self.commit_ms_window.append(commit)
                    self.total_ms_window.append(total)
            return

        # Direct JSON payloads without an "event" wrapper
        status = obj.get("status")
        if status in ("SESSION_RATE_FROZEN", "SESSION_RATE_REPLAYED"):
            self.rate_status = str(status)
            self.rate_session_day = obj.get("session_id")
            return

        family = obj.get("family")
        if family == "gold_coverage":
            self.gold_coverage_status = str(status or "n/a")
            self.gold_verified = list(obj.get("verified_member_families") or [])
            self.gold_missing = list(obj.get("missing_or_invalid_families") or [])
            return

        if family == "decision_context":
            self.decision_context_status = str(status or "n/a")
            self.decision_context_reason = str(obj.get("reason") or "")
            freshness = obj.get("freshness")
            if isinstance(freshness, dict) and isinstance(freshness.get("families"), dict):
                self.family_freshness = {
                    fname: (
                        str(finfo.get("status", "n/a")),
                        float(finfo["market_age_seconds"]) if finfo.get("market_age_seconds") is not None else None,
                    )
                    for fname, finfo in freshness["families"].items()
                    if isinstance(finfo, dict)
                }

    def rolling_segs_per_min(self, window_seconds: float = 300.0) -> float | None:
        if len(self.seg_progress_points) < 2:
            return None
        t1, s1 = self.seg_progress_points[-1]
        cutoff = t1 - timedelta(seconds=window_seconds)
        t0, s0 = self.seg_progress_points[0]
        for pt_t, pt_s in self.seg_progress_points:
            if pt_t >= cutoff:
                t0, s0 = pt_t, pt_s
                break
        dt = (t1 - t0).total_seconds()
        if dt < 10.0 or s1 <= s0:
            return None
        return (s1 - s0) / (dt / 60.0)


def _scan_journals_disk(journals_dir: Path) -> list[tuple[str, bool, int]]:
    if not journals_dir.exists():
        return []
    rows: list[tuple[str, bool, int]] = []
    for entry in journals_dir.iterdir():
        if not entry.is_dir():
            continue
        closed = (entry / "session_final.json").exists()
        seg_count = sum(1 for _ in entry.glob("segment-*.jsonl"))
        rows.append((entry.name, closed, seg_count))
    rows.sort(key=lambda r: r[2], reverse=True)
    return rows


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            with contextlib.suppress(OSError):
                total += p.stat().st_size
    return total


def _file_size_bytes(path: Path) -> int | None:
    try:
        return path.stat().st_size
    except OSError:
        return None


def _latest_journal_mtime(journals_dir: Path, session_id: str) -> datetime | None:
    session_dir = journals_dir / session_id
    if not session_dir.exists():
        return None
    latest: float | None = None
    for p in session_dir.glob("segment-*.jsonl"):
        try:
            mt = p.stat().st_mtime
        except OSError:
            continue
        if latest is None or mt > latest:
            latest = mt
    return datetime.fromtimestamp(latest, tz=UTC) if latest is not None else None


def _render_dashboard(
    state: OwnerDashboardState,
    *,
    db_path: Path,
    wal_path: Path,
    tmp_dir: Path,
    journal_rows: list[tuple[str, bool, int]],
    journals_path: Path,
) -> str:
    now_utc = datetime.now(UTC)
    now_ist = now_utc.astimezone(IST)
    hb_age = (now_utc - state.last_heartbeat_at).total_seconds() if state.last_heartbeat_at else None
    rss_bytes = _get_process_rss_bytes(state.pid)
    db_size = _file_size_bytes(db_path)
    wal_size = _file_size_bytes(wal_path) or 0
    tmp_size = _dir_size_bytes(tmp_dir)

    rate = state.rolling_segs_per_min()
    dedup_p50 = _percentile(state.dedup_ms_window, 50)
    dedup_p95 = _percentile(state.dedup_ms_window, 95)
    ins_p50 = _percentile(state.insert_ms_window, 50)
    commit_p50 = _percentile(state.commit_ms_window, 50)

    # Resolve active session total segments from disk if not yet logged
    total_segs = state.active_session_total_segments
    if total_segs is None and state.active_session:
        for sid, _, cnt in journal_rows:
            if sid == state.active_session:
                total_segs = cnt
                break

    # Build alerts
    alerts: list[str] = []

    if hb_age is not None and hb_age > 30.0:
        alerts.append(f"HEARTBEAT STALE ({_fmt_age(hb_age)})")
    if state.failed_count > 0:
        alerts.append(f"OWNER_FAILED={state.failed_count} ({state.last_failure})")
    if dedup_p95 is not None and dedup_p95 > 200.0:
        alerts.append(f"DEDUP P95 HIGH ({dedup_p95:.1f} ms)")
    if wal_size > 2 * 1024**3:
        alerts.append(f"WAL LARGE ({_fmt_bytes(wal_size)})")
    if tmp_size > 1 * 1024**3:
        alerts.append(f"DUCKDB_TMP SPILL ({_fmt_bytes(tmp_size)})")

    market_open = (now_ist.weekday() < 5) and ((9, 15) <= (now_ist.hour, now_ist.minute) <= (15, 30))
    for sid, info in state.open_captures.items():
        if sid.endswith("-historical-1m") or sid.endswith("-historical-day"):
            continue
        disk_upd = _latest_journal_mtime(journals_path, sid)
        upd = disk_upd or info.get("last_update")
        if market_open and upd is not None and (now_utc - upd).total_seconds() > 60.0:
            alerts.append(f"OPEN CAPTURE STALLED {sid[:10]} ({_fmt_age((now_utc - upd).total_seconds())})")

    lines: list[str] = []
    w = 96
    lines.append("=" * w)
    lines.append(
        f" MEDALLION STORE OWNER MONITOR   |   {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}   |   Ctrl+C to exit"
    )
    lines.append("=" * w)
    if alerts:
        lines.append(" ALERTS: " + "  ||  ".join(alerts))
    else:
        lines.append(" ALERTS: OK (no thresholds breached)")

    # 1. Owner Liveness & Cycle
    lines.append("-" * w)
    lines.append(" 1. OWNER LIVENESS & CYCLE HEALTH")
    lines.append(
        f"    PID: {state.pid or 'n/a':<8}  Stage: {state.current_stage:<16}  "
        f"Heartbeat age: {_fmt_age(hb_age):<8}  Uptime: {_fmt_age(state.elapsed_seconds):<10}  "
        f"Restarts: {state.restart_count}  Failed: {state.failed_count}"
    )
    cyc = f"{state.last_cycle_seconds:.1f}s" if state.last_cycle_seconds is not None else "n/a"
    top_stages = sorted(state.stage_timings.items(), key=lambda kv: kv[1][0], reverse=True)[:4]
    stage_str = ", ".join(f"{k}={v[0]:.1f}s" for k, v in top_stages) if top_stages else "n/a"
    lines.append(f"    Last cycle: {cyc:<8}  Slowest stages: {stage_str}")

    # 2. Capture & Bronze Ingestion
    lines.append("-" * w)
    lines.append(" 2. CAPTURE & BRONZE INGESTION")
    if state.active_session:
        bar = _progress_bar(state.active_session_latest_seg, total_segs or 0)
        rem = max(0, (total_segs or 0) - state.active_session_latest_seg)
        eta_str = "n/a"
        if rate and rate > 0 and rem > 0:
            eta_dt = now_ist + timedelta(minutes=rem / rate)
            eta_str = f"~{rem / rate:.0f}m ({eta_dt.strftime('%H:%M IST')})"
        rate_str = f"{rate:.1f} segs/min" if rate is not None else "warming up"
        lines.append(
            f"    Active session: {state.active_session[:16]}...  "
            f"{state.active_session_latest_seg}/{total_segs or '?'} {bar}  Rate: {rate_str}  ETA: {eta_str}"
        )
    else:
        lines.append("    Active session: none yet in log")

    d50 = f"{dedup_p50:.1f}ms" if dedup_p50 is not None else "n/a"
    d95 = f"{dedup_p95:.1f}ms" if dedup_p95 is not None else "n/a"
    i50 = f"{ins_p50:.1f}ms" if ins_p50 is not None else "n/a"
    c50 = f"{commit_p50:.1f}ms" if commit_p50 is not None else "n/a"
    preload_str = (
        f"{state.last_preload_ms / 1000:.1f}s ({state.last_preload_batches} batches)"
        if state.last_preload_ms is not None
        else "n/a"
    )
    lines.append(
        f"    Append (slow-log sample): dedup p50/p95={d50}/{d95}  insert p50={i50}  "
        f"commit p50={c50}  Last preload: {preload_str}"
    )

    if state.open_captures:
        open_parts = []
        for sid, info in list(state.open_captures.items())[:3]:
            upd = _latest_journal_mtime(journals_path, sid) or info.get("last_update")
            age = (now_utc - upd).total_seconds() if upd else None
            open_parts.append(f"{sid[:12]}..({info['sealed']} segs, upd {_fmt_age(age)} ago)")
        lines.append("    Open captures: " + " | ".join(open_parts))

    top_closed = [(s, cnt) for s, cl, cnt in journal_rows if cl and cnt >= 1000][:4]
    if top_closed:
        lines.append("    Largest closed on disk: " + ", ".join(f"{s[:10]}..={cnt}" for s, cnt in top_closed))

    # 3. Reference & Silver Replay
    lines.append("-" * w)
    lines.append(" 3. REFERENCE DATA & SILVER REPLAY")
    lines.append(
        f"    NIFTY rate: {state.rate_status} ({state.rate_session_day or 'n/a'})   "
        f"Deferred Silver: {state.deferred_silver_count if state.deferred_silver_count is not None else 'n/a'}   "
        f"Deferred Large: {state.deferred_large_count if state.deferred_large_count is not None else 'n/a'}   "
        f"Completed: {state.already_completed_count if state.already_completed_count is not None else 'n/a'}"
    )
    if state.last_silver_replay:
        lines.append(f"    Last Silver replay: {state.last_silver_replay}")

    # 4. Gold Coverage & Decision Context
    lines.append("-" * w)
    lines.append(" 4. GOLD COVERAGE & DECISION CONTEXT")
    lines.append(
        f"    Coverage: {state.gold_coverage_status:<12}  "
        f"Verified: {', '.join(state.gold_verified) or 'none'}   "
        f"Missing/Invalid: {', '.join(state.gold_missing) or 'none'}"
    )
    dc_reason = f" ({state.decision_context_reason})" if state.decision_context_reason else ""
    lines.append(f"    Decision context: {state.decision_context_status}{dc_reason}")
    if state.family_freshness:
        fam_str = "  ".join(f"{k}={st}({_fmt_age(age)})" for k, (st, age) in sorted(state.family_freshness.items()))
        lines.append(f"    Freshness: {fam_str}")

    # 5. DuckDB & Host Storage
    lines.append("-" * w)
    lines.append(" 5. DUCKDB & HOST RESOURCES (STAT-ONLY)")
    lines.append(
        f"    Owner RSS: {_fmt_bytes(rss_bytes):<12} (DuckDB limit: {state.duckdb_memory_limit})   "
        f"DB: {_fmt_bytes(db_size):<11}  WAL: {_fmt_bytes(wal_size):<10}  tmp spill: {_fmt_bytes(tmp_size)}"
    )
    lines.append("=" * w)
    return "\n".join(lines)


def main() -> int:
    if os.name == "nt":
        os.system("")
    parser = argparse.ArgumentParser(description="Live read-only monitor for medallion_store_owner.")
    parser.add_argument(
        "--log",
        type=Path,
        default=Path("logs/medallion-store-owner.log"),
        help="Path to medallion-store-owner.log",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data/medallion"),
        help="Path to data/medallion directory",
    )
    parser.add_argument("--refresh", type=float, default=5.0, help="Refresh interval in seconds")
    parser.add_argument("--once", action="store_true", help="Print a single snapshot and exit")
    # parser.add_argument(
    #     "--journal-dir",
    #     type=Path,
    #     default=Path("data/medallion/bronze/journals"),
    #     help="Path to journals directory"
    #     )
    args = parser.parse_args()

    state = OwnerDashboardState()
    offset = 0
    db_path = args.data_dir / "medallion.duckdb"
    wal_path = args.data_dir / "medallion.duckdb.wal"
    tmp_dir = args.data_dir / "duckdb_tmp"
    journals_dir = args.data_dir / "bronze" / "journals"

    last_disk_scan = 0.0
    journal_rows: list[tuple[str, bool, int]] = []

    try:
        while True:
            if args.log.exists():
                size = args.log.stat().st_size
                if size < offset:
                    offset = 0  # log rotated or truncated
                    state = OwnerDashboardState()
                with args.log.open("r", encoding="utf-8", errors="replace") as fh:
                    fh.seek(offset)
                    for line in fh:
                        for obj in _iter_json_objects(line):
                            state.consume(obj)
                    offset = fh.tell()

            now_mono = time.monotonic()
            if now_mono - last_disk_scan >= 30.0 or not journal_rows:
                journal_rows = _scan_journals_disk(journals_dir)
                last_disk_scan = now_mono

            screen = _render_dashboard(
                state,
                db_path=db_path,
                wal_path=wal_path,
                tmp_dir=tmp_dir,
                journal_rows=journal_rows,
                journals_path=journals_dir,
            )
            if not args.once:
                sys.stdout.write("\x1b[2J\x1b[H")
            sys.stdout.write(screen + "\n")
            sys.stdout.flush()

            if args.once:
                return 0
            time.sleep(max(1.0, args.refresh))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

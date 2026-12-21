#!/usr/bin/env python3
"""Read-only helpers for Unified Medallion filesystem and operational DB metrics.

Excludes the retired split reference_data.duckdb path and treats data/market_state
strictly as an external/optional boundary note.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

OPERATIONAL_DB_NAMES = (
    "decisions.duckdb",
    "market_data.duckdb",
    "paper_orders.duckdb",
)


def _iso_from_mtime(mtime: float | None) -> str | None:
    if mtime is None:
        return None
    return datetime.fromtimestamp(mtime, tz=UTC).isoformat()


def _safe_stat(path: Path) -> os.stat_result | None:
    try:
        if path.is_symlink():
            return None
        return path.stat()
    except OSError:
        return None


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def collect_journals_and_quarantine(journals_root: Path) -> dict[str, Any]:
    """Collect read-only session, segment, seal, ack, and quarantine metrics."""
    if not journals_root.exists() or journals_root.is_symlink():
        return {
            "exists": False,
            "path": str(journals_root),
            "session_dirs": 0,
            "status_counts": {"OPEN": 0, "CLOSED": 0, "INTERRUPTED": 0, "FAILED": 0, "OTHER": 0},
            "segments": 0,
            "seals": 0,
            "unsealed_segments": 0,
            "acks": 0,
            "segment_bytes": 0,
            "finalized_records": 0,
            "quarantine": {
                "sessions_with_quarantine": 0,
                "files": 0,
                "bytes": 0,
                "symlinks": 0,
                "by_ext": {},
                "oldest_mtime_utc": None,
                "newest_mtime_utc": None,
            },
        }

    sessions = [p for p in sorted(journals_root.iterdir()) if p.is_dir() and not p.is_symlink()]
    status_counts = {"OPEN": 0, "CLOSED": 0, "INTERRUPTED": 0, "FAILED": 0, "OTHER": 0}
    total_segments = 0
    total_seals = 0
    total_acks = 0
    total_segment_bytes = 0
    total_records = 0

    quarantine_files = 0
    quarantine_bytes = 0
    quarantine_symlinks = 0
    sessions_with_quarantine = 0
    quarantine_ext_counts: dict[str, int] = {}
    oldest_q_mtime: float | None = None
    newest_q_mtime: float | None = None

    for session_dir in sessions:
        segs = [p for p in session_dir.glob("segment-*.jsonl") if p.is_file() and not p.is_symlink()]
        seals = [p for p in session_dir.glob("*.seal.json") if p.is_file() and not p.is_symlink()]
        acks = [p for p in session_dir.glob("ack-*.json") if p.is_file() and not p.is_symlink()]

        total_segments += len(segs)
        total_seals += len(seals)
        total_acks += len(acks)
        for seg in segs:
            st = _safe_stat(seg)
            if st is not None:
                total_segment_bytes += st.st_size

        q_dir = session_dir / "quarantine"
        if q_dir.exists():
            if q_dir.is_symlink():
                quarantine_symlinks += 1
            elif q_dir.is_dir():
                entries = [p for p in q_dir.rglob("*") if p.is_file() or p.is_symlink()]
                if entries:
                    sessions_with_quarantine += 1
                for entry in entries:
                    if entry.is_symlink():
                        quarantine_symlinks += 1
                        continue
                    st = _safe_stat(entry)
                    if st is None:
                        continue
                    quarantine_files += 1
                    quarantine_bytes += st.st_size
                    ext = entry.suffix.lower() or "<none>"
                    quarantine_ext_counts[ext] = quarantine_ext_counts.get(ext, 0) + 1
                    oldest_q_mtime = st.st_mtime if oldest_q_mtime is None else min(oldest_q_mtime, st.st_mtime)
                    newest_q_mtime = st.st_mtime if newest_q_mtime is None else max(newest_q_mtime, st.st_mtime)

        final_path = session_dir / "session_final.json"
        if not final_path.exists():
            status_counts["OPEN"] += 1
        elif not final_path.is_symlink():
            try:
                final_doc = json.loads(final_path.read_bytes())
                state = str(final_doc.get("status", "OTHER"))
                status_counts[state if state in status_counts else "OTHER"] += 1
                total_records += int(final_doc.get("records") or 0)
            except (OSError, ValueError, TypeError):
                status_counts["OTHER"] += 1

    return {
        "exists": True,
        "path": str(journals_root.resolve()),
        "session_dirs": len(sessions),
        "status_counts": status_counts,
        "segments": total_segments,
        "seals": total_seals,
        "unsealed_segments": max(0, total_segments - total_seals),
        "acks": total_acks,
        "segment_bytes": total_segment_bytes,
        "finalized_records": total_records,
        "quarantine": {
            "sessions_with_quarantine": sessions_with_quarantine,
            "files": quarantine_files,
            "bytes": quarantine_bytes,
            "symlinks": quarantine_symlinks,
            "by_ext": dict(sorted(quarantine_ext_counts.items())),
            "oldest_mtime_utc": _iso_from_mtime(oldest_q_mtime),
            "newest_mtime_utc": _iso_from_mtime(newest_q_mtime),
        },
    }


def collect_dir_metrics(dir_path: Path, *, pattern: str = "*.json") -> dict[str, Any]:
    """Collect read-only file/byte/age metrics for manifests or relay folders."""
    if not dir_path.exists() or dir_path.is_symlink():
        return {
            "exists": False,
            "path": str(dir_path),
            "files": 0,
            "symlinks": 1 if dir_path.is_symlink() else 0,
            "bytes": 0,
            "oldest_mtime_utc": None,
            "newest_mtime_utc": None,
        }

    files = 0
    symlinks = 0
    total_bytes = 0
    oldest: float | None = None
    newest: float | None = None

    for entry in dir_path.rglob(pattern):
        if entry.is_symlink():
            symlinks += 1
            continue
        if not entry.is_file():
            continue
        st = _safe_stat(entry)
        if st is None:
            continue
        files += 1
        total_bytes += st.st_size
        oldest = st.st_mtime if oldest is None else min(oldest, st.st_mtime)
        newest = st.st_mtime if newest is None else max(newest, st.st_mtime)

    return {
        "exists": True,
        "path": str(dir_path.resolve()),
        "files": files,
        "symlinks": symlinks,
        "bytes": total_bytes,
        "oldest_mtime_utc": _iso_from_mtime(oldest),
        "newest_mtime_utc": _iso_from_mtime(newest),
    }


def collect_operational_db_metrics(db_path: Path) -> dict[str, Any]:
    """Collect read-only table & row counts from an operational DuckDB file."""
    if not db_path.exists() or db_path.is_symlink():
        return {
            "path": str(db_path),
            "exists": False,
            "bytes": 0,
            "status": "MISSING",
            "tables": [],
            "total_rows": 0,
        }

    stat = _safe_stat(db_path)
    size_bytes = stat.st_size if stat is not None else 0
    conn: duckdb.DuckDBPyConnection | None = None
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
        table_rows = conn.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_catalog = current_database()
              AND table_type = 'BASE TABLE'
            ORDER BY table_schema, table_name
            """
        ).fetchall()
        tables: list[dict[str, Any]] = []
        total_rows = 0
        for schema, table in table_rows:
            fqn = f"{_quote_ident(str(schema))}.{_quote_ident(str(table))}"
            row = conn.execute(f"SELECT count(*) FROM {fqn}").fetchone()
            cnt = int(row[0]) if row is not None and len(row) > 0 else 0
            total_rows += cnt
            tables.append({"schema": str(schema), "table": str(table), "row_count": cnt})
        return {
            "path": str(db_path.resolve()),
            "exists": True,
            "bytes": size_bytes,
            "status": "OK",
            "table_count": len(tables),
            "total_rows": total_rows,
            "tables": tables,
        }
    except duckdb.Error as exc:
        return {
            "path": str(db_path.resolve()),
            "exists": True,
            "bytes": size_bytes,
            "status": "LOCKED_OR_UNREADABLE",
            "error": type(exc).__name__,
            "table_count": 0,
            "total_rows": 0,
            "tables": [],
        }
    finally:
        if conn is not None:
            conn.close()


def collect_all_supporting_metrics(data_root: Path = Path("data")) -> dict[str, Any]:
    """Collect journals (+quarantine), manifests, relay, and operational DB metrics."""
    medallion_root = data_root / "medallion"
    operational_root = data_root / "operational"

    operational_dbs = {name: collect_operational_db_metrics(operational_root / name) for name in OPERATIONAL_DB_NAMES}

    return {
        "collected_at_utc": datetime.now(UTC).isoformat(),
        "journals": collect_journals_and_quarantine(medallion_root / "bronze" / "journals"),
        "manifests": collect_dir_metrics(medallion_root / "bronze" / "manifests", pattern="*.json"),
        "decision_context_relay": collect_dir_metrics(medallion_root / "decision_context_relay", pattern="*"),
        "operational_dbs": operational_dbs,
        "boundaries": {
            "reference_data_duckdb": "RETIRED_SPLIT_PATH_EXCLUDED",
            "market_state": "EXTERNAL_OPTIONAL_BOUNDARY",
        },
    }

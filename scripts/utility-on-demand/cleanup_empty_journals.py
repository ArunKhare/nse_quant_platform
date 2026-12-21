from __future__ import annotations

import argparse
import json
import shutil
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def dir_size_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def inspect_and_cleanup(
    journals_dir: Path,
    report_dir: Path,
    *,
    apply: bool = False,
    include_empty_closed: bool = False,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    status_counts: Counter[str] = Counter()

    total_bytes_before = 0
    bytes_freed = 0
    preserved_failed_bytes = 0
    preserved_failed_records = 0

    removed_empty_failed_dirs: list[str] = []
    removed_empty_closed_dirs: list[str] = []
    removed_empty_segments: list[str] = []
    preserved_failed_sessions: list[dict[str, Any]] = []

    for session_dir in sorted(p for p in journals_dir.iterdir() if p.is_dir()):
        size_bytes = dir_size_bytes(session_dir)
        total_bytes_before += size_bytes

        final_path = session_dir / "session_final.json"
        if not final_path.is_file():
            status = "OPEN"
            final_data: dict[str, Any] = {}
        else:
            try:
                final_data = json.loads(final_path.read_bytes())
                status = str(final_data.get("status") or "UNKNOWN")
            except Exception:
                final_data = {}
                status = "CORRUPT_FINAL"

        status_counts[status] += 1
        segments = sorted(session_dir.glob("segment-*.jsonl"))
        non_empty_segments = [s for s in segments if s.stat().st_size > 0]
        empty_segments = [s for s in segments if s.stat().st_size == 0]

        # 1. Remove completely empty FAILED session directories
        if status == "FAILED" and not non_empty_segments:
            removed_empty_failed_dirs.append(session_dir.name)
            bytes_freed += size_bytes
            if apply:
                shutil.rmtree(session_dir)
            continue

        # 2. Optionally remove empty CLOSED session directories (off by default to keep audit receipts)
        if include_empty_closed and status == "CLOSED" and not non_empty_segments:
            removed_empty_closed_dirs.append(session_dir.name)
            bytes_freed += size_bytes
            if apply:
                shutil.rmtree(session_dir)
            continue

        # 3. Track non-empty FAILED sessions (preserved so quotes are not lost)
        if status == "FAILED" and non_empty_segments:
            preserved_failed_bytes += size_bytes
            preserved_failed_records += int(final_data.get("records") or 0)
            preserved_failed_sessions.append(
                {
                    "session_id": session_dir.name,
                    "closed_at": final_data.get("closed_at"),
                    "segments": len(non_empty_segments),
                    "records": int(final_data.get("records") or 0),
                    "size_mb": round(size_bytes / (1024 * 1024), 2),
                }
            )

        # 4. Remove 0-byte unsealed segment files inside non-OPEN sessions
        if status != "OPEN":
            for seg in empty_segments:
                seal = seg.with_name(seg.name + ".seal.json")
                if not seal.is_file():
                    removed_empty_segments.append(f"{session_dir.name}/{seg.name}")
                    if apply:
                        seg.unlink(missing_ok=True)

    report = {
        "timestamp": now.isoformat(),
        "mode": "APPLY" if apply else "DRY_RUN",
        "journals_dir": str(journals_dir),
        "metrics": {
            "total_session_dirs_scanned": sum(status_counts.values()),
            "status_counts": dict(status_counts),
            "empty_failed_dirs_removed": len(removed_empty_failed_dirs),
            "empty_closed_dirs_removed": len(removed_empty_closed_dirs),
            "empty_unsealed_segments_removed": len(removed_empty_segments),
            "non_empty_failed_dirs_preserved": len(preserved_failed_sessions),
            "preserved_failed_records": preserved_failed_records,
            "preserved_failed_gb": round(preserved_failed_bytes / (1024**3), 2),
            "disk_before_gb": round(total_bytes_before / (1024**3), 2),
            "disk_freed_mb": round(bytes_freed / (1024**2), 2),
            "disk_after_gb": round((total_bytes_before - bytes_freed) / (1024**3), 2),
        },
        "removed_empty_failed_dirs": removed_empty_failed_dirs,
        "removed_empty_closed_dirs": removed_empty_closed_dirs,
        "removed_empty_segments": removed_empty_segments,
        "preserved_failed_sessions": preserved_failed_sessions,
    }

    report_dir.mkdir(parents=True, exist_ok=True)
    report_path = report_dir / f"journal-cleanup-{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    report["report_path"] = str(report_path)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean up empty Medallion journal segments/sessions.")
    parser.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    parser.add_argument("--report-dir", type=Path, default=Path("reports/medallion/cleanup"))
    parser.add_argument("--apply", action="store_true", help="Actually delete files (default is dry-run).")
    parser.add_argument(
        "--include-empty-closed",
        action="store_true",
        help="Also delete empty CLOSED session dirs (off by default).",
    )
    args = parser.parse_args()

    result = inspect_and_cleanup(
        args.journals_dir,
        args.report_dir,
        apply=args.apply,
        include_empty_closed=args.include_empty_closed,
    )
    m = result["metrics"]
    print(f"=== Journal Cleanup Report ({result['mode']}) ===")
    print(f"Scanned dirs               : {m['total_session_dirs_scanned']} {m['status_counts']}")
    print(f"Empty FAILED dirs removed  : {m['empty_failed_dirs_removed']}")
    print(f"Empty CLOSED dirs removed  : {m['empty_closed_dirs_removed']}")
    print(f"Empty 0B segments removed  : {m['empty_unsealed_segments_removed']}")
    print(
        f"FAILED dirs preserved      : {m['non_empty_failed_dirs_preserved']} "
        f"({m['preserved_failed_records']:,} records, {m['preserved_failed_gb']} GB)"
    )
    print(
        f"Disk usage                 : {m['disk_before_gb']} GB -> {m['disk_after_gb']} GB "
        f"(freed {m['disk_freed_mb']} MB)"
    )
    print(f"JSON report written to     : {result['report_path']}")


if __name__ == "__main__":
    main()

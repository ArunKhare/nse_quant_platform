from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb

from nse_quant.data_platform.json_codec import dumps_pretty, loads

_SEG_RE = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")


def _load_json(path: Path) -> dict[str, object] | None:
    if path.is_symlink() or not path.is_file():
        return None
    try:
        data = loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only Bronze offload/prune/archive planner.")
    parser.add_argument("--db-path", type=Path, default=Path("data/medallion/medallion.duckdb"))
    parser.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    parser.add_argument("--parquet-root", type=Path, default=Path("data/medallion/bronze_parquet"))
    parser.add_argument("--archive-root", type=Path, default=Path("data/medallion/archive/journals"))
    args = parser.parse_args()

    offload_by_sid: dict[str, dict[str, object]] = {}
    event_variants_root = args.parquet_root / "event_variants"
    if event_variants_root.exists():
        for manifest_path in event_variants_root.rglob("_offload_manifest.json"):
            payload = _load_json(manifest_path)
            session_id = payload.get("session_id") if payload else None
            if payload and isinstance(session_id, str):
                offload_by_sid[session_id] = payload

    conn = duckdb.connect(str(args.db_path), read_only=True)
    try:
        bronze_counts = {
            str(r[0]): int(r[1])
            for r in conn.execute(
                "SELECT capture_session_id, COUNT(*) FROM bronze.event_variants GROUP BY 1"
            ).fetchall()
            if r[0] is not None
        }
        silver_counts = {
            str(r[0]): int(r[1])
            for r in conn.execute(
                "SELECT capture_session_id, COUNT(*) FROM silver.market_observations GROUP BY 1"
            ).fetchall()
            if r[0] is not None
        }
    finally:
        conn.close()

    journal_sids = (
        {p.name for p in args.journals_dir.iterdir() if p.is_dir() and not p.is_symlink()}
        if args.journals_dir.exists()
        else set()
    )
    session_ids = sorted(journal_sids | set(offload_by_sid) | set(bronze_counts))

    plan: list[dict[str, object]] = []
    for sid in session_ids:
        jdir = args.journals_dir / sid
        sealed = (jdir / "session_final.json").is_file()
        seg_files = (
            [p for p in jdir.iterdir() if p.is_file() and not p.is_symlink() and _SEG_RE.match(p.name)]
            if jdir.is_dir()
            else []
        )
        seg_bytes = sum(p.stat().st_size for p in seg_files)

        offload = offload_by_sid.get(sid)
        archive_manifest = _load_json(args.archive_root / sid / "archive_manifest.json")
        b_rows = bronze_counts.get(sid, 0)
        s_rows = silver_counts.get(sid, 0)

        if not sealed:
            action = "SKIP_OPEN_OR_UNSEALED"
        elif offload is None:
            action = "READY_TO_OFFLOAD" if b_rows > 0 else "BLOCKED_NO_OFFLOAD_NO_BRONZE"
        elif b_rows > 0:
            action = "READY_TO_PRUNE"
        elif s_rows <= 0:
            action = "BLOCKED_VERIFY_SILVER_PARITY"
        elif archive_manifest is None:
            action = "READY_TO_ARCHIVE" if seg_files else "DONE_NO_SEGMENTS"
        elif not archive_manifest.get("originals_deleted") and seg_files:
            action = "READY_TO_UNLINK_SEGMENTS"
        else:
            action = "DONE"

        plan.append(
            {
                "session_id": sid,
                "action": action,
                "sealed": sealed,
                "bronze_rows": b_rows,
                "silver_rows": s_rows,
                "offload_pruned": bool(offload and offload.get("duckdb_pruned") is True),
                "segment_files": len(seg_files),
                "segment_bytes": seg_bytes,
                "archived": archive_manifest is not None,
            }
        )

    print(dumps_pretty({"sessions": plan}, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

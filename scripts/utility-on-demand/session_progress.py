#!/usr/bin/env python3
"""Show lock-free ingestion progress from journals and manifests (no DuckDB access)."""

from __future__ import annotations

import argparse
import json
import os
from collections import Counter
from dataclasses import dataclass
from pathlib import Path


@dataclass
class SessionInfo:
    session_id: str
    status: str
    segments: int
    seals: int
    unsealed: int
    manifests: int = 0


def scan_manifests(manifests_dir: Path) -> tuple[Counter[str], int, int]:
    """Return (per_session_manifest_counts, total_json_files, pending_temp_files)."""
    per_session: Counter[str] = Counter()
    total_json = 0
    pending_tmp = 0

    if not manifests_dir.exists():
        return per_session, total_json, pending_tmp

    for root, _, files in os.walk(manifests_dir):
        root_path = Path(root)
        for name in files:
            if name.startswith(".pending-"):
                pending_tmp += 1
                continue
            if not name.endswith(".json"):
                continue
            total_json += 1
            try:
                data = json.loads((root_path / name).read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
                continue
            if not isinstance(data, dict):
                continue

            sid = data.get("capture_session_id") or data.get("session_id")
            if not sid:
                batch_key = str(data.get("batch_key", ""))
                parts = batch_key.split(":")
                if len(parts) >= 3 and parts[0] == "kite":
                    sid = parts[1]
            if sid:
                per_session[str(sid)] += 1

    return per_session, total_json, pending_tmp


def inspect_session(session_dir: Path, manifests: int) -> SessionInfo:
    final_file = session_dir / "session_final.json"
    status = "OPEN"
    if final_file.exists():
        try:
            data = json.loads(final_file.read_text(encoding="utf-8"))
            status = str(data.get("status", "CLOSED")).upper()
        except (OSError, ValueError, TypeError):
            status = "CORRUPT_FINAL"

    segments = sum(1 for p in session_dir.glob("segment-*.jsonl") if p.is_file())
    seals = sum(1 for p in session_dir.glob("segment-*.seal.json") if p.is_file())
    return SessionInfo(
        session_id=session_dir.name,
        status=status,
        segments=segments,
        seals=seals,
        unsealed=max(0, segments - seals),
        manifests=manifests,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    parser.add_argument("--manifests-dir", type=Path, default=Path("data/medallion/manifests/capture_ingestion"))
    args = parser.parse_args()

    manifest_counts, total_manifests, pending_tmp = scan_manifests(args.manifests_dir)
    session_dirs = sorted(p for p in args.journals_dir.iterdir() if p.is_dir()) if args.journals_dir.exists() else []

    complete: list[SessionInfo] = []
    in_progress: list[SessionInfo] = []
    pending: list[SessionInfo] = []

    for sdir in session_dirs:
        info = inspect_session(sdir, manifests=manifest_counts.get(sdir.name, 0))
        if info.segments > 0 and info.manifests >= info.segments:
            complete.append(info)
        elif info.manifests > 0:
            in_progress.append(info)
        else:
            pending.append(info)

    print(f"Manifest files         : {total_manifests:,} json | {pending_tmp:,} .pending-* temp")
    print(f"Total journal sessions : {len(session_dirs)}")
    print(f"Manifested (complete)  : {len(complete)} sessions | {sum(x.segments for x in complete):,} segments")
    print(
        f"In progress (partial)  : {len(in_progress)} sessions | "
        f"{sum(x.manifests for x in in_progress):,}/{sum(x.segments for x in in_progress):,} segments"
    )
    print(f"Pending (0 manifests)  : {len(pending)} sessions | {sum(x.segments for x in pending):,} segments")

    remaining = in_progress + pending
    if remaining:
        print("\nIn-progress / Pending sessions:")
        print(f"{'SESSION_ID':<42} {'STATUS':<12} {'SEGS':>7} {'SEALS':>7} {'UNSEAL':>7} {'MANIF':>7}")
        for x in remaining:
            print(
                f"{x.session_id:<42} {x.status:<12} {x.segments:>7,} {x.seals:>7,} {x.unsealed:>7,} {x.manifests:>7,}"
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

import json
from pathlib import Path


def collect_journal_and_manifest_metrics(journals_root: Path, manifests_root: Path) -> dict:
    sessions = (
        [p for p in journals_root.iterdir() if p.is_dir() and not p.is_symlink()] if journals_root.exists() else []
    )
    status_counts = {"OPEN": 0, "CLOSED": 0, "INTERRUPTED": 0, "FAILED": 0, "OTHER": 0}
    total_segments = total_seals = total_acks = total_segment_bytes = total_records = 0
    quarantine_files = quarantine_bytes = quarantine_symlinks = sessions_with_quarantine = 0
    quarantine_ext_counts: dict[str, int] = {}
    oldest_q_mtime = newest_q_mtime = None

    for s in sessions:
        segs = list(s.glob("segment-*.jsonl"))
        seals = list(s.glob("*.seal.json"))
        acks = list(s.glob("ack-*.json"))
        total_segments += len(segs)
        total_seals += len(seals)
        total_acks += len(acks)
        total_segment_bytes += sum(p.stat().st_size for p in segs if p.is_file() and not p.is_symlink())

        q_dir = s / "quarantine"
        if q_dir.exists():
            if q_dir.is_symlink():
                quarantine_symlinks += 1
            elif q_dir.is_dir():
                entries = [p for p in q_dir.rglob("*") if p.is_file() or p.is_symlink()]
                if entries:
                    sessions_with_quarantine += 1
                for p in entries:
                    if p.is_symlink():
                        quarantine_symlinks += 1
                        continue
                    st_info = p.stat()
                    quarantine_files += 1
                    quarantine_bytes += st_info.st_size
                    ext = p.suffix.lower() or "<none>"
                    quarantine_ext_counts[ext] = quarantine_ext_counts.get(ext, 0) + 1
                    oldest_q_mtime = (
                        st_info.st_mtime if oldest_q_mtime is None else min(oldest_q_mtime, st_info.st_mtime)
                    )
                    newest_q_mtime = (
                        st_info.st_mtime if newest_q_mtime is None else max(newest_q_mtime, st_info.st_mtime)
                    )

        final_path = s / "session_final.json"
        if not final_path.exists():
            status_counts["OPEN"] += 1
        elif not final_path.is_symlink():
            final = json.loads(final_path.read_bytes())
            st = str(final.get("status", "OTHER"))
            status_counts[st if st in status_counts else "OTHER"] += 1
            total_records += int(final.get("records") or 0)

    manifest_files = (
        [p for p in manifests_root.rglob("*.json") if p.is_file() and not p.is_symlink()]
        if manifests_root.exists()
        else []
    )
    return {
        "journals": {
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
                "oldest_mtime": oldest_q_mtime,
                "newest_mtime": newest_q_mtime,
            },
        },
        "manifests": {
            "json_files": len(manifest_files),
            "total_bytes": sum(p.stat().st_size for p in manifest_files),
        },
    }


if __name__ == "__main__":
    journal_root = Path(r"data\medallion\bronze\journals")
    manifest_root = Path(r"data\medallion\manifest")
    collect_journal_and_manifest_metrics(journal_root, manifest_root)

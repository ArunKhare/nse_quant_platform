from __future__ import annotations

import argparse
import hashlib
import os
import re
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from nse_quant.data_platform.bronze_parity import DEFAULT_PAYLOAD_FORMAT, verify_session_parity
from nse_quant.data_platform.bronze_parquet_offload import (
    is_session_sealed,
    verify_archive_manifest,
    verify_offload_manifest,
)
from nse_quant.data_platform.json_codec import dumps_pretty, loads, sha256_hex

_SEG_RE = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")


def _load_json(path: Path) -> dict[str, object] | None:
    if path.is_symlink() or not path.is_file():
        return None
    try:
        data = loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _archive_parity_evidence_valid(manifest: dict[str, object], session_id: str) -> bool:
    evidence = manifest.get("parity_evidence")
    digest = manifest.get("parity_evidence_sha256")
    if not isinstance(evidence, dict) or not isinstance(digest, str) or len(digest) != 64:
        return False
    actual = sha256_hex(dumps_pretty(evidence, sort_keys=True, indent=2).encode("utf-8"))
    if actual != digest or evidence.get("session_id") != session_id:
        return False
    report = evidence.get("report")
    if not isinstance(report, dict) or report.get("session_id") != session_id:
        return False
    if report.get("payload_format") != DEFAULT_PAYLOAD_FORMAT:
        return False
    if any(
        report.get(flag) is not True
        for flag in ("parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe")
    ):
        return False
    diff = report.get("diff")
    if (
        not isinstance(diff, dict)
        or diff.get("missing_in_silver_distinct_events") != 0
        or diff.get("extra_in_silver_distinct_events") != 0
    ):
        return False
    file_count = manifest.get("file_count")
    segment_count = manifest.get("segment_count")
    seal_count = manifest.get("seal_count")
    deleted_count = manifest.get("deleted_file_count")
    if (
        manifest.get("originals_deleted") is not True
        or type(file_count) is not int or file_count <= 0
        or type(segment_count) is not int or type(seal_count) is not int
        or segment_count + seal_count != file_count
        or type(deleted_count) is not int or deleted_count != file_count
    ):
        return False
    try:
        verified_at = datetime.fromisoformat(str(evidence.get("verified_at_utc")))
        pruned_at = datetime.fromisoformat(str(manifest.get("bronze_pruned_at_utc")))
        unlinked_at = datetime.fromisoformat(str(manifest.get("last_unlink_at_utc")))
    except ValueError:
        return False
    return (
        verified_at.tzinfo is not None
        and pruned_at.tzinfo is not None
        and unlinked_at.tzinfo is not None
        and verified_at <= pruned_at <= unlinked_at
    )


def _parity_block(args: argparse.Namespace, sid: str, silver_rows: int) -> str | None:
    if silver_rows <= 0:
        return "NO_SILVER_ROWS"
    try:
        report = verify_session_parity(args.db_path, sid, DEFAULT_PAYLOAD_FORMAT, parquet_root=args.parquet_root)
    except (duckdb.Error, OSError, RuntimeError, ValueError):
        return "PARITY_UNAVAILABLE"
    if report.get("parity_ok") is not True:
        return "PARITY_FAILED"
    if report.get("duplicate_free") is not True:
        return "DUPLICATE_EVENTS"
    if report.get("source_identity_preserved") is not True:
        return "SOURCE_IDENTITY_NOT_VERIFIED"
    return None if report.get("compaction_safe") is True else "UNSAFE_COMPACTION"


def _recommend(
    args: argparse.Namespace,
    sid: str,
    *,
    sealed: bool,
    offload: dict[str, object] | None,
    bronze_rows: int,
    silver_rows: int,
    segment_names: set[str],
) -> tuple[str, str, bool]:
    """Return action, evidence/reason, and whether the archive was verified."""
    if not sealed:
        return "SKIP_OPEN_OR_UNSEALED", "MISSING_OR_UNSAFE_FINAL", False
    if offload is None:
        action = "READY_TO_OFFLOAD" if bronze_rows else "BLOCKED_NO_OFFLOAD_NO_BRONZE"
        return action, "MISSING_OFFLOAD_MANIFEST", False
    try:
        valid, reason = verify_offload_manifest(args.parquet_root, sid, require_pruned=bronze_rows == 0)
    except OSError:
        return "BLOCKED_INVALID_OFFLOAD", "OFFLOAD_IO_ERROR", False
    if not valid:
        action = {
            "AMBIGUOUS_OFFLOAD_MANIFEST": "BLOCKED_AMBIGUOUS_OFFLOAD",
            "OFFLOAD_NOT_MARKED_PRUNED": "BLOCKED_PRUNE_STATUS",
        }.get(reason, "BLOCKED_INVALID_OFFLOAD")
        return action, reason, False
    if bronze_rows:
        if offload.get("duckdb_pruned") is not False:
            return "BLOCKED_PRUNE_STATUS", "LIVE_ROWS_WITHOUT_UNPRUNED_MARKER", False
        block = _parity_block(args, sid, silver_rows)
        if block:
            return "BLOCKED_VERIFY_SILVER_PARITY", block, False
        return "READY_TO_PRUNE", reason, False

    archive_dir = args.archive_root / sid
    manifest_path = archive_dir / "archive_manifest.json"
    archive_path = archive_dir / "segments.tar.gz"
    if archive_dir.is_symlink():
        return "BLOCKED_INVALID_ARCHIVE", "INVALID_ARCHIVE_DIR", False
    if not any(p.exists() or p.is_symlink() for p in (manifest_path, archive_path)):
        if not segment_names:
            return "BLOCKED_INVALID_ARCHIVE", "NO_ARCHIVE_OR_ORIGINALS", False
        if silver_rows <= 0:
            return "BLOCKED_VERIFY_SILVER_PARITY", "NO_SILVER_ROWS", False
        return "READY_TO_ARCHIVE", "NO_ARCHIVE_YET", False
    try:
        valid, reason = verify_archive_manifest(archive_dir, expected_names=segment_names or None)
    except OSError:
        return "BLOCKED_INVALID_ARCHIVE", "ARCHIVE_IO_ERROR", False
    if not valid:
        return "BLOCKED_INVALID_ARCHIVE", reason, False
    manifest = _load_json(manifest_path)
    if not manifest or manifest.get("capture_session_id") != sid or not manifest.get("file_count"):
        return "BLOCKED_INVALID_ARCHIVE", "INVALID_ARCHIVE_IDENTITY_OR_COUNT", False
    originals_absent = not segment_names
    if manifest.get("originals_deleted") is not originals_absent:
        return "BLOCKED_ARCHIVE_STATE_MISMATCH", "ORIGINALS_MARKER_MISMATCH", True
    if not segment_names:
        if not _archive_parity_evidence_valid(manifest, sid):
            return "BLOCKED_VERIFY_SILVER_PARITY", "MISSING_OR_INVALID_ARCHIVE_PARITY_RECEIPT", True
        return "DONE", "VERIFIED_ARCHIVE_NO_ORIGINALS", True
    if not args.allow_unlink_archived:
        return "ARCHIVED_SEGMENTS_RETAINED", "UNLINK_NOT_REQUESTED", True
    block = _parity_block(args, sid, silver_rows)
    if block:
        return "BLOCKED_VERIFY_SILVER_PARITY", block, True
    return "READY_TO_UNLINK_SEGMENTS", "ARCHIVE_AND_PARITY_VERIFIED", True


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only Bronze offload/prune/archive planner.")
    parser.add_argument(
        "--allow-unlink-archived",
        action="store_true",
        help="Check Silver parity and report unlink eligibility only; never delete files",
    )
    parser.add_argument("--db-path", type=Path, default=Path("data/medallion/medallion.duckdb"))
    parser.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    parser.add_argument("--parquet-root", type=Path, default=Path("data/medallion/bronze_parquet"))
    parser.add_argument("--archive-root", type=Path, default=Path("data/medallion/archive/journals"))
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Directory for plan JSON reports (defaults to <db-parent>/lifecycle_plans)",
    )
    args = parser.parse_args()

    offload_by_sid: dict[str, dict[str, object]] = {}
    invalid_partitions: set[str] = set()
    event_variants_root = args.parquet_root / "event_variants"
    if event_variants_root.exists():
        for manifest_path in event_variants_root.rglob("_offload_manifest.json"):
            payload = _load_json(manifest_path)
            session_id = payload.get("session_id") if payload else None
            partition = manifest_path.parent.name
            if partition.startswith("session_id=") and partition.removeprefix("session_id=") != session_id:
                invalid_partitions.add(partition.removeprefix("session_id="))
                if isinstance(session_id, str):
                    invalid_partitions.add(session_id)
                continue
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
    session_ids = sorted(journal_sids | set(offload_by_sid) | set(bronze_counts) | invalid_partitions)

    plan: list[dict[str, object]] = []
    for sid in session_ids:
        if not sid or sid in {".", ".."} or Path(sid).name != sid or "/" in sid or "\\" in sid:
            plan.append({"session_id": sid, "action": "BLOCKED_INVALID_SESSION", "reason": "INVALID_SESSION_ID"})
            continue
        jdir = args.journals_dir / sid
        final = jdir / "session_final.json"
        sealed = not jdir.is_symlink() and not final.is_symlink() and final.is_file() and is_session_sealed(jdir)[0]
        seg_files = (
            [p for p in jdir.iterdir() if p.is_file() and not p.is_symlink() and _SEG_RE.match(p.name)]
            if jdir.is_dir() and not jdir.is_symlink()
            else []
        )
        seg_bytes = sum(p.stat().st_size for p in seg_files)

        offload = offload_by_sid.get(sid)
        b_rows = bronze_counts.get(sid, 0)
        s_rows = silver_counts.get(sid, 0)
        if sealed and sid in invalid_partitions:
            action, reason, archive_verified = "BLOCKED_INVALID_OFFLOAD", "INVALID_PARTITION_MANIFEST", False
        else:
            action, reason, archive_verified = _recommend(
                args,
                sid,
                sealed=sealed,
                offload=offload,
                bronze_rows=b_rows,
                silver_rows=s_rows,
                segment_names={p.name for p in seg_files},
            )

        journal_archive_manifest_sha256 = None
        journal_archive_tar_sha256 = None
        journal_archive_manifest_path = None
        if action == "DONE":
            receipt_path = args.archive_root / sid / "archive_manifest.json"
            receipt = _load_json(receipt_path)
            if receipt is None or receipt.get("capture_session_id") != sid:
                action, reason, archive_verified = (
                    "BLOCKED_INVALID_ARCHIVE",
                    "ARCHIVE_RECEIPT_CHANGED_AFTER_VERIFICATION",
                    False,
                )
            else:
                archive_sha = receipt.get("archive_sha256")
                if not isinstance(archive_sha, str) or len(archive_sha) != 64:
                    action, reason, archive_verified = (
                        "BLOCKED_INVALID_ARCHIVE",
                        "ARCHIVE_RECEIPT_DIGEST_INVALID",
                        False,
                    )
                else:
                    journal_archive_manifest_sha256 = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
                    journal_archive_tar_sha256 = archive_sha
                    journal_archive_manifest_path = str(receipt_path.resolve())

        plan.append(
            {
                "session_id": sid,
                "action": action,
                "reason": reason,
                "sealed": sealed,
                "bronze_rows": b_rows,
                "silver_rows": s_rows,
                "offload_pruned": bool(offload and offload.get("duckdb_pruned") is True),
                "segment_files": len(seg_files),
                "segment_bytes": seg_bytes,
                "archived": archive_verified,
                "journal_archive_manifest_path": journal_archive_manifest_path,
                "journal_archive_manifest_sha256": journal_archive_manifest_sha256,
                "journal_archive_tar_sha256": journal_archive_tar_sha256,
            }
        )

    now_utc = datetime.now(UTC)
    output_dir = args.output_dir or (args.db_path.parent / "lifecycle_plans")
    output_dir.mkdir(parents=True, exist_ok=True)
    stamp = now_utc.strftime("%Y%m%dT%H%M%SZ")
    plan_path = output_dir / f"bronze_lifecycle_plan_{stamp}.json"

    tmp_path = output_dir / f".{plan_path.name}.tmp"
    report_text = dumps_pretty(
        {
            "schema_version": "bronze-lifecycle-plan@2",
            "evidence_contract": "bronze-prune-parity-archive@1",
            "generated_at_utc": now_utc.isoformat(),
            "sessions": plan,
        },
        sort_keys=True,
        indent=2,
    )
    tmp_path.write_text(report_text + "\n", encoding="utf-8")
    os.replace(tmp_path, plan_path)

    counts: dict[str, int] = {}
    for item in plan:
        act = str(item["action"])
        counts[act] = counts.get(act, 0) + 1

    print(f"Plan written: {plan_path}")
    for act in sorted(counts):
        print(f"  {act}: {counts[act]}")
    for item in plan:
        if str(item["action"]).startswith(("READY_TO_", "BLOCKED_")):
            print(
                f"  [{item['action']}] {item['session_id']} "
                f"bronze={item.get('bronze_rows')} silver={item.get('silver_rows')} segs={item.get('segment_files')} "
                f"reason={item['reason']}"
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

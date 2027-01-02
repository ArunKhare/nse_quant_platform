from __future__ import annotations

import argparse
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from nse_quant.data_platform.bronze_parity import check_session_parity
from nse_quant.data_platform.bronze_parquet_offload import (
    archive_session_journals,
    delete_session_rows_by_sequence_chunks,
    is_session_sealed,
    offload_closed_session,
    read_offload_parity_report,
    store_offload_parity_report,
    update_offload_prune_status,
    verify_offload_manifest,
)
from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view
from nse_quant.data_platform.json_codec import dumps_pretty


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Offload sealed Bronze capture sessions to Hive-partitioned Parquet.")
    parser.add_argument("--db-path", type=Path, required=True, help="Path to medallion.duckdb")
    parser.add_argument("--journals-dir", type=Path, help="Capture journals root")
    parser.add_argument("--parquet-root", type=Path, required=True, help="Bronze Parquet root")
    parser.add_argument("--session-id", help="Target session_id to offload")
    parser.add_argument("--refresh-only", action="store_true", help="Only rebuild the verified unified view")
    parser.add_argument("--source", default="kite", help="Partition source label")
    parser.add_argument("--session-date", default="unknown", help="Partition session_date (YYYY-MM-DD)")
    parser.add_argument("--active-session-id", default=None, help="Guard against active owner session")
    parser.add_argument("--chunk-rows", type=int, default=250_000, help="Prune chunk size")
    parser.add_argument("--checkpoint-every-chunks", type=int, default=4, help="CHECKPOINT cadence")
    parser.add_argument("--max-chunks", type=int, default=None, help="Optional per-run prune cap")
    parser.add_argument("--dry-run", action="store_true", help="Report counts without writing Parquet")
    parser.add_argument(
        "--prune",
        action="store_true",
        help="Delete verified offloaded rows from DuckDB (stop owner first)",
    )
    parser.add_argument(
        "--create-union-view",
        action="store_true",
        help="Refresh bronze.event_variants_unified after offload",
    )
    parser.add_argument(
        "--archive-journals",
        action="store_true",
        help="Archive verified segment-*.jsonl* files to cold storage after full prune",
    )
    parser.add_argument(
        "--archive-root",
        type=Path,
        default=None,
        help="Cold archive root (defaults to <parquet-root>/../archive/journals)",
    )
    parser.add_argument(
        "--delete-archived-segments",
        action="store_true",
        help="Unlink source segment-*.jsonl* files after archive verification passes",
    )
    args = parser.parse_args(argv)
    if args.refresh_only:
        if any((args.session_id, args.prune, args.dry_run, args.archive_journals, args.delete_archived_segments)):
            parser.error("--refresh-only cannot be combined with session operations")
    elif not args.session_id or not args.journals_dir:
        parser.error("--session-id and --journals-dir are required for session operations")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if not args.db_path.is_file():
        raise FileNotFoundError(args.db_path)
    if args.refresh_only:
        with duckdb.connect(str(args.db_path)) as conn:
            routed = ensure_event_variants_union_view(conn, parquet_root=args.parquet_root)
        print(dumps_pretty({"status": "VIEW_REFRESHED", "parquet_sessions": routed}))
        return 0
    if args.delete_archived_segments and not args.archive_journals:
        raise ValueError("--delete-archived-segments requires --archive-journals")
    session_dir = args.journals_dir / args.session_id
    if args.prune or args.delete_archived_segments:
        sealed, reason = is_session_sealed(session_dir, active_session_id=args.active_session_id)
        if not sealed or session_dir.is_symlink() or (session_dir / "session_final.json").is_symlink():
            raise RuntimeError(f"Refusing unsafe session: {reason}")

    conn = duckdb.connect(str(args.db_path))
    try:
        result = offload_closed_session(
            conn,
            session_id=args.session_id,
            session_dir=session_dir,
            parquet_root=args.parquet_root,
            source=args.source,
            session_date=args.session_date,
            dry_run=args.dry_run,
            delete_from_duckdb=False,
            active_session_id=args.active_session_id,
        )

        payload: dict[str, object] = {
            "session_id": result.session_id,
            "status": result.status,
            "reason": result.reason,
            "row_count": result.row_count,
            "manifest_path": str(result.manifest_path) if result.manifest_path else None,
        }

        if args.prune and not args.dry_run:
            manifest_verified, manifest_reason = verify_offload_manifest(
                args.parquet_root,
                args.session_id,
                require_pruned=False,
            )
            if not manifest_verified:
                raise RuntimeError(f"Refusing to prune session {args.session_id}: {manifest_reason}")
            parity = read_offload_parity_report(args.parquet_root, args.session_id)
            if parity is None:
                remaining_before = conn.execute(
                    "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = ?",
                    [args.session_id],
                ).fetchone()
                if remaining_before is None or int(remaining_before[0] or 0) == 0:
                    raise RuntimeError(
                        "Refusing to create a prune parity receipt after Bronze rows are already gone; "
                        "independent pre-prune evidence is required"
                    )
                parity = check_session_parity(conn, args.session_id, args.parquet_root)
                parity_verified_at_utc = datetime.now(UTC).isoformat()
                if parity["compaction_safe"] is not True:
                    raise RuntimeError("Blocked unsafe compaction; inspect parity before pruning")
                store_offload_parity_report(
                    args.parquet_root,
                    args.session_id,
                    parity,
                    verified_at_utc=parity_verified_at_utc,
                )
            if parity["compaction_safe"] is not True:
                raise RuntimeError("Blocked unsafe compaction; inspect parity before pruning")
            routed = ensure_event_variants_union_view(
                conn, parquet_root=args.parquet_root, cutover_session=args.session_id
            )
            payload["union_view_offloaded_session_count"] = len(routed)
            prune_stats = delete_session_rows_by_sequence_chunks(
                conn,
                session_id=args.session_id,
                chunk_rows=args.chunk_rows,
                checkpoint_every_chunks=args.checkpoint_every_chunks,
                max_chunks=args.max_chunks,
                require_manifest_verified=True,
                manifest_verified=manifest_verified,
            )
            prune_payload: dict[str, object] = {
                "chunks_executed": prune_stats.chunks_executed,
                "rows_deleted": prune_stats.rows_deleted,
                "checkpoints_executed": prune_stats.checkpoints_executed,
                "last_deleted_sequence": prune_stats.last_deleted_sequence,
            }
            prune_payload["fully_pruned"] = update_offload_prune_status(
                conn,
                session_id=args.session_id,
                parquet_root=args.parquet_root,
            )
            payload["prune"] = prune_payload

        if args.create_union_view and not args.dry_run and not args.prune:
            offloaded_ids = ensure_event_variants_union_view(conn, parquet_root=args.parquet_root)
            payload["union_view_offloaded_session_count"] = len(offloaded_ids)

        if args.archive_journals and not args.dry_run:
            archive_root = args.archive_root or (args.parquet_root.parent / "archive" / "journals")
            archive_stats = archive_session_journals(
                session_id=args.session_id,
                session_dir=session_dir,
                archive_root=archive_root,
                parquet_root=args.parquet_root,
                conn=conn,
                delete_originals=args.delete_archived_segments,
            )
            if archive_stats.status == "SKIPPED":
                raise RuntimeError(f"Could not archive session {args.session_id}: {archive_stats.reason}")
            payload["archive"] = {
                "status": archive_stats.status,
                "reason": archive_stats.reason,
                "archive_path": str(archive_stats.archive_path) if archive_stats.archive_path else None,
                "manifest_path": str(archive_stats.manifest_path) if archive_stats.manifest_path else None,
                "file_count": archive_stats.file_count,
                "original_bytes": archive_stats.original_bytes,
                "archive_bytes": archive_stats.archive_bytes,
                "deleted_source_files": archive_stats.deleted_source_files,
            }

        print(dumps_pretty(payload, sort_keys=True, indent=2))
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb


@dataclass(frozen=True)
class OffloadManifest:
    session_id: str
    source: str
    session_date: str
    segment_count: int
    row_count: int
    min_ingest_sequence: int | None
    max_ingest_sequence: int | None
    parquet_files: list[dict[str, object]]
    manifest_sha256: str
    offloaded_at_utc: str
    duckdb_pruned: bool


@dataclass(frozen=True)
class OffloadResult:
    session_id: str
    status: str  # "DRY_RUN", "VERIFIED_STAGED", "OFFLOADED", "SKIPPED"
    reason: str
    manifest_path: Path | None = None
    row_count: int = 0


@dataclass(frozen=True)
class PruneStats:
    session_id: str
    chunks_executed: int
    rows_deleted: int
    checkpoints_executed: int
    last_deleted_sequence: int | None


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def is_session_sealed(session_dir: Path, *, active_session_id: str | None = None) -> tuple[bool, str]:
    session_id = session_dir.name
    if active_session_id and session_id == active_session_id:
        return False, "ACTIVE_OWNER_SESSION"
    if not (session_dir / "session_final.json").exists():
        return False, "MISSING_SESSION_FINAL"
    return True, "SEALED"


def delete_session_rows_by_sequence_chunks(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    table_name: str = "bronze.event_variants",
    chunk_rows: int = 250_000,
    checkpoint_every_chunks: int = 4,
    max_chunks: int | None = None,
    require_manifest_verified: bool = True,
    manifest_verified: bool = False,
    dry_run: bool = False,
) -> PruneStats:
    """Delete offloaded rows for one session in bounded ingest_sequence windows."""
    if chunk_rows <= 0:
        raise ValueError("chunk_rows must be positive")
    if checkpoint_every_chunks <= 0:
        raise ValueError("checkpoint_every_chunks must be positive")
    if require_manifest_verified and not manifest_verified:
        raise RuntimeError(f"Refusing to prune session {session_id}: Parquet manifest verification not confirmed")

    q_session = _sql_quote(session_id)
    cursor_seq: int | None = None
    chunks_executed = 0
    rows_deleted = 0
    checkpoints_executed = 0

    while True:
        if max_chunks is not None and chunks_executed >= max_chunks:
            break

        where_cursor = f"AND ingest_sequence > {int(cursor_seq)}" if cursor_seq is not None else ""
        bounds = conn.execute(
            f"""
            WITH slice_seqs AS (
                SELECT ingest_sequence
                FROM {table_name}
                WHERE capture_session_id = {q_session}
                  {where_cursor}
                ORDER BY ingest_sequence
                LIMIT {int(chunk_rows)}
            )
            SELECT
                COUNT(*)::BIGINT AS slice_count,
                MIN(ingest_sequence) AS slice_min,
                MAX(ingest_sequence) AS slice_max
            FROM slice_seqs
            """
        ).fetchone()

        if bounds is None:
            raise RuntimeError(f"Failed to read prune bounds for session {session_id}")
        slice_count = int(bounds[0] or 0)
        if slice_count == 0:
            break

        slice_min = int(bounds[1])
        slice_max = int(bounds[2])

        if not dry_run:
            conn.execute("BEGIN TRANSACTION")
            try:
                deleted_row = conn.execute(
                    f"""
                    WITH deleted AS (
                        DELETE FROM {table_name}
                        WHERE capture_session_id = {q_session}
                          AND ingest_sequence BETWEEN {slice_min} AND {slice_max}
                        RETURNING 1
                    )
                    SELECT COUNT(*)::BIGINT FROM deleted
                    """
                ).fetchone()
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

            chunk_deleted = int(deleted_row[0] or 0) if deleted_row else 0
            rows_deleted += chunk_deleted
        else:
            rows_deleted += slice_count

        chunks_executed += 1
        cursor_seq = slice_max

        if not dry_run and chunks_executed % checkpoint_every_chunks == 0:
            conn.execute("CHECKPOINT")
            checkpoints_executed += 1

    if not dry_run and chunks_executed > 0 and checkpoints_executed == 0:
        conn.execute("CHECKPOINT")
        checkpoints_executed += 1

    return PruneStats(
        session_id=session_id,
        chunks_executed=chunks_executed,
        rows_deleted=rows_deleted,
        checkpoints_executed=checkpoints_executed,
        last_deleted_sequence=cursor_seq,
    )


def offload_closed_session(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    session_dir: Path,
    parquet_root: Path,
    source: str = "kite",
    session_date: str = "unknown",
    expected_segments: int | None = None,
    dry_run: bool = True,
    delete_from_duckdb: bool = False,
    prune_chunk_rows: int = 250_000,
    checkpoint_every_chunks: int = 4,
    active_session_id: str | None = None,
) -> OffloadResult:
    """Export one closed Bronze session to partitioned Parquet with count/hash verification."""
    sealed, reason = is_session_sealed(session_dir, active_session_id=active_session_id)
    if not sealed:
        return OffloadResult(session_id=session_id, status="SKIPPED", reason=reason)

    partition_dir = (
        parquet_root
        / "event_variants"
        / f"source={source}"
        / f"session_date={session_date}"
        / f"session_id={session_id}"
    )
    manifest_path = partition_dir / "_offload_manifest.json"
    if manifest_path.exists() and not delete_from_duckdb:
        return OffloadResult(
            session_id=session_id,
            status="SKIPPED",
            reason="ALREADY_OFFLOADED",
            manifest_path=manifest_path,
        )

    q_session = _sql_quote(session_id)
    src_stats = conn.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT AS row_count,
            MIN(ingest_sequence) AS min_seq,
            MAX(ingest_sequence) AS max_seq
        FROM bronze.event_variants
        WHERE capture_session_id = {q_session}
        """
    ).fetchone()
    if src_stats is None:
        raise RuntimeError(f"Failed to read source row statistics for session {session_id}")
    row_count = int(src_stats[0] or 0)
    min_seq = src_stats[1]
    max_seq = src_stats[2]

    if row_count == 0:
        return OffloadResult(session_id=session_id, status="SKIPPED", reason="ZERO_ROWS")

    if dry_run:
        return OffloadResult(
            session_id=session_id,
            status="DRY_RUN",
            reason="WOULD_EXPORT_PARQUET",
            row_count=row_count,
        )

    parquet_root.mkdir(parents=True, exist_ok=True)
    stage_parent = Path(tempfile.mkdtemp(prefix=f".offload_{session_id}_", dir=str(parquet_root.parent)))
    stage_part = stage_parent / "part"
    stage_part.mkdir(parents=True, exist_ok=True)

    try:
        out_file = stage_part / "part-0000.parquet"
        q_out = _sql_quote(str(out_file))
        conn.execute(
            f"""
            COPY (
                SELECT *
                FROM bronze.event_variants
                WHERE capture_session_id = {q_session}
                ORDER BY ingest_sequence
            )
            TO {q_out} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
            """
        )

        q_glob = _sql_quote(str(stage_part / "*.parquet"))
        pq_stats = conn.execute(
            f"""
            SELECT
                COUNT(*)::BIGINT AS row_count,
                MIN(ingest_sequence) AS min_seq,
                MAX(ingest_sequence) AS max_seq
            FROM read_parquet({q_glob}, union_by_name=true)
            """
        ).fetchone()
        pq_rows = int(pq_stats[0] or 0) if pq_stats else 0
        pq_min = pq_stats[1] if pq_stats else None
        pq_max = pq_stats[2] if pq_stats else None

        if pq_rows != row_count or pq_min != min_seq or pq_max != max_seq:
            raise RuntimeError(
                f"Parquet verification mismatch for {session_id}: "
                f"duckdb=({row_count},{min_seq},{max_seq}) parquet=({pq_rows},{pq_min},{pq_max})"
            )

        partition_dir.mkdir(parents=True, exist_ok=True)
        final_file = partition_dir / "part-0000.parquet"
        shutil.move(str(out_file), str(final_file))
        file_digest = _sha256_file(final_file)

        manifest_payload: dict[str, object] = {
            "session_id": session_id,
            "source": source,
            "session_date": session_date,
            "segment_count": expected_segments if expected_segments is not None else -1,
            "row_count": row_count,
            "min_ingest_sequence": min_seq,
            "max_ingest_sequence": max_seq,
            "parquet_files": [
                {
                    "name": final_file.name,
                    "sha256": file_digest,
                    "bytes": final_file.stat().st_size,
                }
            ],
            "offloaded_at_utc": datetime.now(UTC).isoformat(),
            "duckdb_pruned": False,
        }
        manifest_bytes = json.dumps(manifest_payload, sort_keys=True, indent=2).encode("utf-8")
        manifest_payload["manifest_sha256"] = hashlib.sha256(manifest_bytes).hexdigest()

        tmp_manifest = partition_dir / f"._offload_manifest.{os.getpid()}.json"
        tmp_manifest.write_bytes(json.dumps(manifest_payload, sort_keys=True, indent=2).encode("utf-8"))
        os.replace(tmp_manifest, manifest_path)

        pruned = False
        if delete_from_duckdb:
            prune_stats = delete_session_rows_by_sequence_chunks(
                conn,
                session_id=session_id,
                table_name="bronze.event_variants",
                chunk_rows=prune_chunk_rows,
                checkpoint_every_chunks=checkpoint_every_chunks,
                require_manifest_verified=True,
                manifest_verified=manifest_path.exists(),
            )
            pruned = prune_stats.rows_deleted > 0 or row_count == 0
            manifest_payload["duckdb_pruned"] = pruned
            manifest_payload["pruned_rows"] = prune_stats.rows_deleted
            manifest_payload["prune_chunks"] = prune_stats.chunks_executed
            manifest_bytes = json.dumps(manifest_payload, sort_keys=True, indent=2).encode("utf-8")
            manifest_payload["manifest_sha256"] = hashlib.sha256(manifest_bytes).hexdigest()
            tmp_manifest.write_bytes(json.dumps(manifest_payload, sort_keys=True, indent=2).encode("utf-8"))
            os.replace(tmp_manifest, manifest_path)

        return OffloadResult(
            session_id=session_id,
            status="OFFLOADED" if pruned else "VERIFIED_STAGED",
            reason="PRUNED_AND_CHECKPOINTED" if pruned else "PARQUET_VERIFIED_NO_DELETE",
            manifest_path=manifest_path,
            row_count=row_count,
        )
    finally:
        shutil.rmtree(stage_parent, ignore_errors=True)

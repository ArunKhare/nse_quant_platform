from __future__ import annotations

import os
import re
import shutil
import tarfile
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from nse_quant.data_platform.json_codec import dumps_pretty, loads, sha256_file, sha256_hex

if TYPE_CHECKING:
    import duckdb

_SEGMENT_ARCHIVE_RE = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")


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


@dataclass(frozen=True)
class ArchiveStats:
    session_id: str
    status: str  # "ARCHIVED", "VERIFIED_EXISTING", "SKIPPED"
    reason: str
    archive_path: Path | None = None
    manifest_path: Path | None = None
    file_count: int = 0
    original_bytes: int = 0
    archive_bytes: int = 0
    deleted_source_files: int = 0


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _atomic_write_json(target: Path, payload: dict[str, object]) -> None:
    tmp = target.parent / f".{target.name}.{os.getpid()}.tmp"
    data = (dumps_pretty(payload, sort_keys=True, indent=2) + "\n").encode("utf-8")
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _set_manifest_sha256(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("manifest_sha256", None)
    payload["manifest_sha256"] = sha256_hex(dumps_pretty(unsigned, sort_keys=True, indent=2).encode("utf-8"))


def _build_parity_evidence(
    session_id: str,
    report: dict[str, object],
    verified_at_utc: str | None = None,
) -> tuple[dict[str, object], str] | None:
    """Create a content-pinned receipt only from the current strict parity contract."""
    if report.get("session_id") != session_id:
        return None
    if any(report.get(flag) is not True for flag in (
        "parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe"
    )):
        return None
    payload_format = report.get("payload_format")
    diff = report.get("diff")
    if not isinstance(payload_format, str) or not payload_format.strip() or not isinstance(diff, dict):
        return None
    if diff.get("missing_in_silver_distinct_events") != 0 or diff.get("extra_in_silver_distinct_events") != 0:
        return None
    verified_at = verified_at_utc or str(report.get("verified_at_utc") or datetime.now(UTC).isoformat())
    try:
        verified_clock = datetime.fromisoformat(verified_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    if verified_clock.tzinfo is None:
        return None
    evidence: dict[str, object] = {
        "session_id": session_id,
        "verified_at_utc": verified_clock.isoformat(),
        "report": report,
    }
    digest = sha256_hex(dumps_pretty(evidence, sort_keys=True, indent=2).encode("utf-8"))
    return evidence, digest


def _read_parity_evidence(
    payload: dict[str, object],
    session_id: str,
) -> tuple[dict[str, object] | None, str | None]:
    evidence = payload.get("parity_evidence")
    expected = payload.get("parity_evidence_sha256")
    if not isinstance(evidence, dict) or not isinstance(expected, str) or len(expected) != 64:
        return None, None
    actual = sha256_hex(dumps_pretty(evidence, sort_keys=True, indent=2).encode("utf-8"))
    if actual != expected or evidence.get("session_id") != session_id:
        return None, None
    verified_at = evidence.get("verified_at_utc")
    if not isinstance(verified_at, str):
        return None, None
    try:
        verified_clock = datetime.fromisoformat(verified_at.replace("Z", "+00:00"))
    except ValueError:
        return None, None
    if verified_clock.tzinfo is None:
        return None, None
    if payload.get("duckdb_pruned") is True:
        pruned_at = payload.get("pruned_at_utc")
        if not isinstance(pruned_at, str):
            return None, None
        try:
            pruned_clock = datetime.fromisoformat(pruned_at.replace("Z", "+00:00"))
        except ValueError:
            return None, None
        if pruned_clock.tzinfo is None or verified_clock > pruned_clock:
            return None, None
    report = evidence.get("report")
    if not isinstance(report, dict) or report.get("session_id") != session_id:
        return None, None
    if any(report.get(flag) is not True for flag in (
        "parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe"
    )):
        return None, None
    diff = report.get("diff")
    if (
        not isinstance(report.get("payload_format"), str)
        or not isinstance(diff, dict)
        or diff.get("missing_in_silver_distinct_events") != 0
        or diff.get("extra_in_silver_distinct_events") != 0
    ):
        return None, None
    return evidence, expected


def _find_offload_manifest(parquet_root: Path, session_id: str) -> tuple[Path, dict[str, object]]:
    event_root = parquet_root / "event_variants"
    if not event_root.is_dir() or event_root.is_symlink():
        raise RuntimeError(f"OFFLOAD_MANIFEST_ROOT_MISSING_OR_UNSAFE:{event_root}")
    matches: list[tuple[Path, dict[str, object]]] = []
    for path in sorted(event_root.rglob("_offload_manifest.json")):
        if path.is_symlink():
            continue
        try:
            payload = loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if isinstance(payload, dict) and payload.get("session_id") == session_id:
            matches.append((path, payload))
    if len(matches) != 1:
        raise RuntimeError(f"OFFLOAD_MANIFEST_MISSING_OR_AMBIGUOUS:{session_id}")
    return matches[0]


def read_offload_parity_report(parquet_root: Path, session_id: str) -> dict[str, object] | None:
    """Read a previously verified pre-prune parity report without rescanning events."""
    try:
        _, payload = _find_offload_manifest(parquet_root, session_id)
    except RuntimeError:
        return None
    evidence, _ = _read_parity_evidence(payload, session_id)
    report = evidence.get("report") if evidence is not None else None
    return report if isinstance(report, dict) else None


def store_offload_parity_report(
    parquet_root: Path,
    session_id: str,
    report: dict[str, object],
    *,
    verified_at_utc: str,
) -> str:
    """Persist a verified parity receipt before the first destructive prune chunk.

    The caller must first verify the session's Parquet offload manifest. This
    helper validates the content-addressed manifest identity and never re-runs
    event parity or hashes the Parquet payload files.
    """
    manifest_path, payload = _find_offload_manifest(parquet_root, session_id)
    if payload.get("duckdb_pruned") is not False:
        raise RuntimeError("PARITY_RECEIPT_REQUIRES_UNPRUNED_SOURCE_STATE")
    expected_manifest_sha = payload.get("manifest_sha256")
    unsigned = dict(payload)
    unsigned.pop("manifest_sha256", None)
    actual_manifest_sha = sha256_hex(dumps_pretty(unsigned, sort_keys=True, indent=2).encode("utf-8"))
    if not isinstance(expected_manifest_sha, str) or actual_manifest_sha != expected_manifest_sha:
        raise RuntimeError("OFFLOAD_MANIFEST_CONTENT_ADDRESS_MISMATCH")
    existing, _ = _read_parity_evidence(payload, session_id)
    if existing is not None:
        raise RuntimeError("PARITY_RECEIPT_ALREADY_PRESENT")
    if "parity_evidence" in payload or "parity_evidence_sha256" in payload:
        raise RuntimeError("EXISTING_PARITY_RECEIPT_INVALID")
    built = _build_parity_evidence(session_id, report, verified_at_utc)
    if built is None:
        raise RuntimeError("PARITY_REPORT_DOES_NOT_MEET_STRICT_RECEIPT_CONTRACT")
    evidence, evidence_sha256 = built
    payload["parity_evidence"] = evidence
    payload["parity_evidence_sha256"] = evidence_sha256
    _set_manifest_sha256(payload)
    _atomic_write_json(manifest_path, payload)
    persisted = loads(manifest_path.read_bytes())
    if not isinstance(persisted, dict):
        raise RuntimeError("PARITY_RECEIPT_READBACK_INVALID")
    verified, persisted_sha256 = _read_parity_evidence(persisted, session_id)
    if verified is None or persisted_sha256 != evidence_sha256:
        raise RuntimeError("PARITY_RECEIPT_READBACK_MISMATCH")
    return evidence_sha256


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
    # A retry with a different date/source must never re-export a partial live remainder.
    for existing in (parquet_root / "event_variants").rglob("_offload_manifest.json"):
        if existing == manifest_path:
            continue
        if existing.parent.name == f"session_id={session_id}":
            if manifest_path.exists() or delete_from_duckdb:
                raise RuntimeError(f"Conflicting offload partition for {session_id}")
            return OffloadResult(
                session_id=session_id, status="SKIPPED", reason="ALREADY_OFFLOADED", manifest_path=existing
            )
    if manifest_path.exists() and delete_from_duckdb:
        raise RuntimeError("Refusing to overwrite an existing offload; resume via the verified prune CLI")
    if manifest_path.exists():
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

    from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view

    # Freeze an old wildcard view before publishing a new partition.
    current = conn.execute(
        "SELECT sql FROM duckdb_views() WHERE schema_name='bronze' AND view_name='event_variants_unified'"
    ).fetchone()
    if not current or "*.parquet" in current[0]:
        ensure_event_variants_union_view(conn, parquet_root=parquet_root)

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
            FROM read_parquet({q_glob}, hive_partitioning=false, union_by_name=true)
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
        file_digest = sha256_file(final_file)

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
        _set_manifest_sha256(manifest_payload)
        _atomic_write_json(manifest_path, manifest_payload)

        pruned = False
        if delete_from_duckdb:
            from nse_quant.data_platform.bronze_parity import check_session_parity

            parity_report = check_session_parity(conn, session_id, parquet_root)
            evidence = _build_parity_evidence(session_id, parity_report, parity_verified_at_utc)
            if evidence is None:
                raise RuntimeError("Blocked unsafe compaction")
            manifest_payload["parity_evidence"], manifest_payload["parity_evidence_sha256"] = evidence
            _set_manifest_sha256(manifest_payload)
            _atomic_write_json(manifest_path, manifest_payload)
            ensure_event_variants_union_view(conn, parquet_root=parquet_root, cutover_session=session_id)
            prune_stats = delete_session_rows_by_sequence_chunks(
                conn,
                session_id=session_id,
                table_name="bronze.event_variants",
                chunk_rows=prune_chunk_rows,
                checkpoint_every_chunks=checkpoint_every_chunks,
                require_manifest_verified=True,
                manifest_verified=manifest_path.exists(),
            )
            remaining = conn.execute(
                "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = ?",
                [session_id],
            ).fetchone()
            pruned = remaining is not None and int(remaining[0] or 0) == 0
            manifest_payload["duckdb_pruned"] = pruned
            manifest_payload["pruned_rows"] = prune_stats.rows_deleted
            manifest_payload["prune_chunks"] = prune_stats.chunks_executed
            manifest_payload["pruned_at_utc"] = datetime.now(UTC).isoformat() if pruned else None
            _set_manifest_sha256(manifest_payload)
            _atomic_write_json(manifest_path, manifest_payload)

        return OffloadResult(
            session_id=session_id,
            status="OFFLOADED" if pruned else "VERIFIED_STAGED",
            reason="PRUNED_AND_CHECKPOINTED" if pruned else "PARQUET_VERIFIED_NO_DELETE",
            manifest_path=manifest_path,
            row_count=row_count,
        )
    finally:
        shutil.rmtree(stage_parent, ignore_errors=True)


def _verify_archive_against_manifest(
    archive_path: Path,
    manifest_path: Path,
    expected_names: set[str] | None = None,
) -> tuple[bool, str]:
    if (
        archive_path.is_symlink()
        or manifest_path.is_symlink()
        or not archive_path.is_file()
        or not manifest_path.is_file()
    ):
        return False, "MISSING_ARCHIVE_OR_MANIFEST"
    try:
        manifest = loads(manifest_path.read_bytes())
    except (OSError, ValueError):
        return False, "CORRUPT_MANIFEST"
    if not isinstance(manifest, dict):
        return False, "CORRUPT_MANIFEST"

    expected_sha = manifest.get("archive_sha256")
    expected_count = manifest.get("file_count")
    expected_bytes = manifest.get("archive_bytes")
    expected_members = manifest.get("members")
    if (
        not isinstance(expected_sha, str)
        or len(expected_sha) != 64
        or type(expected_count) is not int
        or type(expected_bytes) is not int
        or not isinstance(expected_members, list)
        or any(not isinstance(name, str) for name in expected_members)
        or len(expected_members) != expected_count
    ):
        return False, "INVALID_MANIFEST_FIELDS"

    if archive_path.stat().st_size != expected_bytes or sha256_file(archive_path) != expected_sha:
        return False, "ARCHIVE_SHA256_MISMATCH"

    try:
        names: list[str] = []
        with tarfile.open(archive_path, mode="r:gz") as tf:
            for member in tf.getmembers():
                if not member.isfile():
                    return False, "NON_FILE_TAR_MEMBER"
                if Path(member.name).name != member.name or member.name.startswith(("/", "\\")):
                    return False, "UNSAFE_TAR_MEMBER_PATH"
                names.append(member.name)
    except (tarfile.TarError, OSError, EOFError, ValueError):
        return False, "CORRUPT_TAR_STREAM"

    name_set = set(names)
    if len(names) != expected_count or len(name_set) != len(names):
        return False, "TAR_MEMBER_COUNT_MISMATCH"
    if name_set != set(expected_members):
        return False, "MANIFEST_MEMBER_SET_MISMATCH"
    if expected_names is not None and name_set != expected_names:
        return False, "TAR_MEMBER_SET_MISMATCH"

    return True, "VERIFIED"


def verify_archive_manifest(
    archive_dir: Path,
    *,
    expected_names: set[str] | None = None,
) -> tuple[bool, str]:
    """Check the archive with the writer's verifier, without creating or repairing it."""
    if archive_dir.is_symlink():
        return False, "INVALID_ARCHIVE_DIR"
    return _verify_archive_against_manifest(
        archive_dir / "segments.tar.gz", archive_dir / "archive_manifest.json", expected_names
    )


def _verify_offload_manifest(
    parquet_root: Path,
    session_id: str,
    *,
    require_pruned: bool = True,
) -> tuple[bool, str]:
    matches = sorted((parquet_root / "event_variants").rglob("_offload_manifest.json"))
    matching = []
    for path in matches:
        if path.is_symlink():
            continue
        try:
            payload = loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if not isinstance(payload, dict):
            continue
        if payload.get("session_id") == session_id:
            matching.append((path, payload))

    if not matching:
        return False, "MISSING_OFFLOAD_MANIFEST"
    if len(matching) > 1:
        return False, "AMBIGUOUS_OFFLOAD_MANIFEST"

    return verify_manifest_files(*matching[0], require_pruned=require_pruned)


def verify_manifest_files(manifest_path: Path, payload: dict[str, object], *, require_pruned: bool) -> tuple[bool, str]:
    """Validate the exact snapshot selected by a unique session lookup."""
    if require_pruned and payload.get("duckdb_pruned") is not True:
        return False, "OFFLOAD_NOT_MARKED_PRUNED"

    files = payload.get("parquet_files")
    if not isinstance(files, list) or not files:
        return False, "MISSING_PARQUET_FILES_IN_MANIFEST"

    seen: set[str] = set()
    for entry in files:
        if not isinstance(entry, dict):
            return False, "INVALID_PARQUET_ENTRY"
        name = entry.get("name")
        digest = entry.get("sha256")
        size = entry.get("bytes")
        if not isinstance(name, str) or Path(name).name != name or not isinstance(digest, str) or type(size) is not int:
            return False, "INVALID_PARQUET_ENTRY"
        if name in seen or not name.endswith(".parquet") or any(c in name for c in "*?[]/\\:"):
            return False, "INVALID_PARQUET_NAME"
        seen.add(name)
        pq_path = manifest_path.parent / name
        if pq_path.is_symlink() or not pq_path.is_file():
            return False, "MISSING_PARQUET_FILE"
        if pq_path.stat().st_size != size or sha256_file(pq_path) != digest:
            return False, "PARQUET_HASH_OR_SIZE_MISMATCH"

    return True, "OFFLOAD_VERIFIED"


def verify_offload_manifest(
    parquet_root: Path,
    session_id: str,
    *,
    require_pruned: bool = True,
) -> tuple[bool, str]:
    """Verify the unique session offload manifest and every referenced Parquet file."""
    return _verify_offload_manifest(parquet_root, session_id, require_pruned=require_pruned)


def update_offload_prune_status(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    parquet_root: Path,
) -> bool:
    """Record full-prune status while retaining the pre-prune parity receipt."""
    manifest_paths = sorted((parquet_root / "event_variants").rglob("_offload_manifest.json"))
    matches: list[tuple[Path, dict[str, object]]] = []
    for path in manifest_paths:
        try:
            payload = loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if isinstance(payload, dict) and payload.get("session_id") == session_id:
            matches.append((path, payload))
    if len(matches) != 1:
        return False

    manifest_path, payload = matches[0]
    pq_ok, _ = _verify_offload_manifest(parquet_root, session_id, require_pruned=False)
    if not pq_ok:
        return False
    remaining = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = ?",
        [session_id],
    ).fetchone()
    if remaining is None or type(remaining[0]) is not int:
        raise RuntimeError(f"Failed to read remaining Bronze rows for session {session_id}")
    row_count = payload.get("row_count")
    if type(row_count) is not int or row_count < 0:
        return False
    remaining_count = remaining[0]
    fully_pruned = remaining_count == 0
    payload["duckdb_pruned"] = fully_pruned
    payload["pruned_rows"] = row_count - remaining_count
    payload["pruned_at_utc"] = datetime.now(UTC).isoformat() if fully_pruned else None
    _set_manifest_sha256(payload)
    _atomic_write_json(manifest_path, payload)
    return fully_pruned


def archive_session_journals(
    *,
    session_id: str,
    session_dir: Path,
    archive_root: Path,
    parquet_root: Path,
    conn: duckdb.DuckDBPyConnection,
    delete_originals: bool = False,
) -> ArchiveStats:
    """Atomically archive verified segment/seal journals and optionally unlink originals."""
    src_resolved = session_dir.resolve()
    archive_root_resolved = archive_root.resolve()
    if (
        src_resolved == archive_root_resolved
        or src_resolved.is_relative_to(archive_root_resolved)
        or archive_root_resolved.is_relative_to(src_resolved)
    ):
        raise ValueError(f"Refusing overlapping archive_root {archive_root} and session_dir {session_dir}")
    if session_dir.name != session_id:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="SESSION_ID_MISMATCH")

    dst_dir = (archive_root / session_id).resolve()
    if dst_dir == src_resolved or src_resolved.is_relative_to(dst_dir) or dst_dir.is_relative_to(src_resolved):
        raise ValueError(f"Refusing overlapping archive_root {archive_root} and session_dir {session_dir}")

    final_path = session_dir / "session_final.json"
    if final_path.is_symlink() or not final_path.is_file():
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="MISSING_SESSION_FINAL")

    pq_ok, pq_reason = _verify_offload_manifest(parquet_root, session_id)
    if not pq_ok:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason=pq_reason)

    remaining = conn.execute(
        "SELECT COUNT(*)::BIGINT FROM bronze.event_variants WHERE capture_session_id = ?",
        [session_id],
    ).fetchone()
    if remaining is None or int(remaining[0] or 0) != 0:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="DUCKDB_NOT_FULLY_PRUNED")

    offload_matches: list[tuple[Path, dict[str, object]]] = []
    for candidate in sorted((parquet_root / "event_variants").rglob("_offload_manifest.json")):
        try:
            candidate_payload = loads(candidate.read_bytes())
        except (OSError, ValueError):
            continue
        if isinstance(candidate_payload, dict) and candidate_payload.get("session_id") == session_id:
            offload_matches.append((candidate, candidate_payload))
    if len(offload_matches) != 1:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="AMBIGUOUS_OR_MISSING_OFFLOAD_MANIFEST")
    offload_path, offload_payload = offload_matches[0]
    parity_evidence, parity_evidence_sha256 = _read_parity_evidence(offload_payload, session_id)

    if delete_originals and parity_evidence is None:
        return ArchiveStats(
            session_id=session_id,
            status="SKIPPED",
            reason="MISSING_PRE_PRUNE_PARITY_RECEIPT",
        )

    if session_dir.is_symlink() or not session_dir.is_dir():
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="INVALID_SESSION_DIR")
    files = sorted(
        p for p in session_dir.iterdir() if p.is_file() and not p.is_symlink() and _SEGMENT_ARCHIVE_RE.match(p.name)
    )
    archive_path = dst_dir / "segments.tar.gz"
    manifest_path = dst_dir / "archive_manifest.json"

    source_names = {p.name for p in files}
    manifest_names: set[str] | None = None
    if manifest_path.is_file() and not manifest_path.is_symlink():
        try:
            old_manifest = loads(manifest_path.read_bytes())
            if not isinstance(old_manifest, dict):
                old_manifest = {}
            members = old_manifest.get("members")
            if (
                isinstance(members, list)
                and all(isinstance(name, str) and _SEGMENT_ARCHIVE_RE.fullmatch(name) for name in members)
                and len(members) == len(set(members))
            ):
                manifest_names = set(members)
        except (OSError, ValueError):
            pass
    if manifest_names is not None and source_names and not source_names.issubset(manifest_names):
        return ArchiveStats(
            session_id=session_id,
            status="SKIPPED",
            reason="SOURCE_MEMBER_SET_MISMATCH",
            archive_path=archive_path,
            manifest_path=manifest_path,
        )
    expected_names = manifest_names or source_names
    if not expected_names:
        return ArchiveStats(
            session_id=session_id,
            status="SKIPPED",
            reason="NO_SEGMENT_FILES",
            archive_path=archive_path if archive_path.exists() else None,
            manifest_path=manifest_path if manifest_path.exists() else None,
        )

    existing_ok, _ = _verify_archive_against_manifest(archive_path, manifest_path, expected_names)

    if not existing_ok:
        if not files or (manifest_names is not None and source_names != manifest_names):
            return ArchiveStats(
                session_id=session_id,
                status="SKIPPED",
                reason="EXISTING_ARCHIVE_INVALID",
                archive_path=archive_path,
                manifest_path=manifest_path,
            )
        dst_dir.mkdir(parents=True, exist_ok=True)
        tmp_archive = dst_dir / f".segments.{os.getpid()}.tar.gz.tmp"
        original_bytes = sum(p.stat().st_size for p in files)
        segment_count = sum(1 for p in files if p.name.endswith(".jsonl"))
        seal_count = sum(1 for p in files if p.name.endswith(".seal.json"))

        try:
            with tarfile.open(tmp_archive, mode="w:gz", compresslevel=6) as tf:
                for p in files:
                    tf.add(p, arcname=p.name, recursive=False)
            os.replace(tmp_archive, archive_path)
        finally:
            if tmp_archive.exists():
                tmp_archive.unlink(missing_ok=True)

        archive_bytes = archive_path.stat().st_size
        archive_digest = sha256_file(archive_path)
        manifest_payload: dict[str, object] = {
            "capture_session_id": session_id,
            "archived_at_utc": datetime.now(UTC).isoformat(),
            "archive_file": str(archive_path),
            "archive_bytes": archive_bytes,
            "archive_sha256": archive_digest,
            "file_count": len(files),
            "members": sorted(expected_names),
            "segment_count": segment_count,
            "seal_count": seal_count,
            "original_bytes": original_bytes,
            "compression_ratio": round(original_bytes / archive_bytes, 2) if archive_bytes else None,
            "originals_deleted": False,
            "deleted_file_count": 0,
            "bronze_pruned_at_utc": offload_payload.get("pruned_at_utc"),
        }
        _atomic_write_json(manifest_path, manifest_payload)

        built_ok, built_reason = _verify_archive_against_manifest(archive_path, manifest_path, expected_names)
        if not built_ok:
            raise RuntimeError(f"Post-build archive verification failed for {session_id}: {built_reason}")
    else:
        existing_manifest = loads(manifest_path.read_bytes())
        if not isinstance(existing_manifest, dict):
            raise RuntimeError(f"Archive manifest changed during verification for {session_id}")
        manifest_payload = existing_manifest
        archive_bytes = archive_path.stat().st_size
        manifest_original_bytes = manifest_payload.get("original_bytes")
        if type(manifest_original_bytes) is not int or manifest_original_bytes < 0:
            raise RuntimeError(f"Archive manifest has invalid original_bytes for {session_id}")
        original_bytes = manifest_original_bytes

    deleted_count = 0
    failed_unlinks: list[str] = []
    if delete_originals:
        if parity_evidence is None or parity_evidence_sha256 is None:
            return ArchiveStats(session_id=session_id, status="SKIPPED", reason="PARITY_EVIDENCE_UNAVAILABLE")
        manifest_payload["parity_evidence"] = parity_evidence
        manifest_payload["parity_evidence_sha256"] = parity_evidence_sha256
        manifest_payload["bronze_pruned_at_utc"] = offload_payload.get("pruned_at_utc")
        for p in files:
            try:
                p.unlink()
                deleted_count += 1
            except OSError:
                failed_unlinks.append(p.name)

        previous_deleted_count = manifest_payload.get("deleted_file_count", 0)
        file_count = manifest_payload.get("file_count")
        if (
            type(previous_deleted_count) is not int or previous_deleted_count < 0
            or type(file_count) is not int or file_count <= 0
            or previous_deleted_count + deleted_count > file_count
        ):
            raise RuntimeError(f"Archive manifest has invalid deletion counts for {session_id}")
        cumulative_deleted_count = previous_deleted_count + deleted_count
        remaining_segments = [
            path for path in session_dir.iterdir()
            if _SEGMENT_ARCHIVE_RE.match(path.name)
        ]
        originals_deleted = (
            not failed_unlinks
            and not remaining_segments
            and cumulative_deleted_count == file_count
        )
        manifest_payload["originals_deleted"] = originals_deleted
        manifest_payload["deleted_file_count"] = cumulative_deleted_count
        if deleted_count > 0 or manifest_payload.get("originals_deleted") is not True:
            manifest_payload["last_unlink_at_utc"] = datetime.now(UTC).isoformat()
        if failed_unlinks:
            manifest_payload["failed_unlink_sample"] = failed_unlinks[:20]
        _atomic_write_json(manifest_path, manifest_payload)

        if failed_unlinks:
            raise OSError(f"Failed to unlink {len(failed_unlinks)} archived segments for {session_id}")
        if not originals_deleted:
            return ArchiveStats(
                session_id=session_id,
                status="SKIPPED",
                reason="UNLINK_COMPLETION_NOT_VERIFIED",
                archive_path=archive_path,
                manifest_path=manifest_path,
                file_count=len(expected_names),
                original_bytes=original_bytes,
                archive_bytes=archive_bytes,
                deleted_source_files=deleted_count,
            )

    return ArchiveStats(
        session_id=session_id,
        status="VERIFIED_EXISTING" if existing_ok else "ARCHIVED",
        reason="VERIFIED_AND_DELETED" if delete_originals else "VERIFIED_KEPT_ORIGINALS",
        archive_path=archive_path,
        manifest_path=manifest_path,
        file_count=len(expected_names),
        original_bytes=original_bytes,
        archive_bytes=archive_bytes,
        deleted_source_files=deleted_count,
    )

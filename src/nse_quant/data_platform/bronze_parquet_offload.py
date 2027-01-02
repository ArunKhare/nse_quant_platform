from __future__ import annotations

import errno
import os
import re
import shutil
import tarfile
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Iterator

import orjson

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


def _has_symlink_component(path: Path) -> bool:
    current = path.expanduser().absolute()
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


@contextmanager
def medallion_store_owner_lock(db_path: Path) -> Iterator[None]:
    """Hold the same advisory lock used by MedallionCaptureConsumer."""
    if _has_symlink_component(db_path):
        raise RuntimeError("MEDALLION_DATABASE_PATH_CONTAINS_SYMLINK")
    lock_path = db_path.expanduser().absolute().parent / ".locks" / "medallion-store-owner.lock"
    if _has_symlink_component(lock_path):
        raise RuntimeError("MEDALLION_OWNER_LOCK_PATH_UNSAFE")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if _has_symlink_component(lock_path):
        raise RuntimeError("MEDALLION_OWNER_LOCK_PATH_UNSAFE")
    try:
        handle = lock_path.open("a+b")
    except OSError as exc:
        raise RuntimeError(f"MEDALLION_OWNER_LOCK_UNREADABLE:{type(exc).__name__}") from exc
    acquired = False
    fcntl_module = None
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
            os.fsync(handle.fileno())
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl_module = __import__("fcntl")
                fcntl_module.flock(handle.fileno(), fcntl_module.LOCK_EX | fcntl_module.LOCK_NB)
            acquired = True
        except OSError as exc:
            if exc.errno in {
                errno.EACCES,
                errno.EAGAIN,
                errno.EDEADLK,
                getattr(errno, "EDEADLOCK", errno.EDEADLK),
            }:
                raise RuntimeError("MEDALLION_STORE_OWNER_LOCK_HELD") from exc
            raise RuntimeError(f"MEDALLION_OWNER_LOCK_ACQUIRE_FAILED:{type(exc).__name__}") from exc
        yield
    finally:
        if acquired:
            try:
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    assert fcntl_module is not None
                    fcntl_module.flock(handle.fileno(), fcntl_module.LOCK_UN)
            finally:
                handle.close()
        else:
            handle.close()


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


def _manifest_hash_valid(payload: dict[str, object]) -> bool:
    expected = payload.get("manifest_sha256")
    if not isinstance(expected, str) or len(expected) != 64:
        return False
    unsigned = dict(payload)
    unsigned.pop("manifest_sha256", None)
    actual = sha256_hex(dumps_pretty(unsigned, sort_keys=True, indent=2).encode("utf-8"))
    return actual == expected


def _build_parity_evidence(session_id: str, report: dict[str, object]) -> tuple[dict[str, object], str]:
    if report.get("session_id") != session_id:
        raise RuntimeError("Parity report session identity mismatch")
    if any(
        report.get(flag) is not True
        for flag in ("parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe")
    ):
        raise RuntimeError(f"Unsafe session parity for {session_id}")
    diff = report.get("diff")
    if (
        not isinstance(diff, dict)
        or diff.get("missing_in_silver_distinct_events") != 0
        or diff.get("extra_in_silver_distinct_events") != 0
    ):
        raise RuntimeError(f"Non-zero Silver parity event diff for {session_id}")
    envelope: dict[str, object] = {
        "session_id": session_id,
        "verified_at_utc": datetime.now(UTC).isoformat(),
        "report": report,
    }
    digest = sha256_hex(dumps_pretty(envelope, sort_keys=True, indent=2).encode("utf-8"))
    return envelope, digest


def is_session_sealed(session_dir: Path, *, active_session_id: str | None = None) -> tuple[bool, str]:
    session_id = session_dir.name
    if session_dir.is_symlink() or not session_dir.is_dir():
        return False, "INVALID_SESSION_DIRECTORY"
    if active_session_id and session_id == active_session_id:
        return False, "ACTIVE_OWNER_SESSION"
    final_path = session_dir / "session_final.json"
    if final_path.is_symlink() or not final_path.is_file():
        return False, "MISSING_SESSION_FINAL"
    try:
        final = loads(final_path.read_bytes())
    except (OSError, ValueError):
        return False, "INVALID_SESSION_FINAL"
    if (
        not isinstance(final, dict)
        or final.get("capture_session_id") != session_id
        or final.get("status") != "CLOSED"
        or type(final.get("journal_version")) is not int
        or final.get("journal_version") != 1
    ):
        return False, "SESSION_NOT_CLOSED_OR_IDENTITY_INVALID"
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
    if delete_from_duckdb:
        raise RuntimeError(
            "Direct DuckDB deletion is disabled; use the verified offload prune workflow"
        )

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

        return OffloadResult(
            session_id=session_id,
            status="VERIFIED_STAGED",
            reason="PARQUET_VERIFIED_NO_DELETE",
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
    if not _manifest_hash_valid(payload):
        return False, "OFFLOAD_MANIFEST_HASH_MISMATCH"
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
    """Record full-prune status and a read-back-verifiable Silver parity attestation."""
    manifest_paths = sorted((parquet_root / "event_variants").rglob("_offload_manifest.json"))
    matches: list[tuple[Path, dict[str, object]]] = []
    for path in manifest_paths:
        if path.is_symlink():
            continue
        try:
            payload = loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if isinstance(payload, dict) and payload.get("session_id") == session_id:
            matches.append((path, payload))
    if len(matches) != 1:
        return False

    manifest_path, payload = matches[0]
    if not _manifest_hash_valid(payload):
        return False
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
    payload.pop("parity_evidence", None)
    payload.pop("parity_evidence_sha256", None)

    if fully_pruned:
        from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view
        from nse_quant.data_platform.bronze_parity import check_session_parity

        try:
            ensure_event_variants_union_view(conn, parquet_root=parquet_root, cutover_session=session_id)
            parity_report = check_session_parity(conn, session_id, parquet_root)
            evidence, evidence_sha256 = _build_parity_evidence(session_id, parity_report)
        except (duckdb.Error, OSError, RuntimeError, ValueError):
            # Physical pruning is recorded truthfully, but archive/consumer
            # authorization remains blocked until parity can be proved.
            evidence = None
            evidence_sha256 = None
        if evidence is not None and evidence_sha256 is not None:
            payload["parity_evidence"] = evidence
            payload["parity_evidence_sha256"] = evidence_sha256

    _set_manifest_sha256(payload)
    _atomic_write_json(manifest_path, payload)
    return fully_pruned


def _verify_journal_archive_source(
    session_dir: Path,
    archive_path: Path,
    expected_names: set[str],
    manifest_payload: dict[str, object],
    acknowledgement_manifest_root: Path,
) -> tuple[bool, str, dict[str, object]]:
    """Round-trip the cold archive with preserved controls and re-run capture health."""
    required_controls = {"session_start.json", "session_final.json", "audit.duckdb"}
    controls = sorted(
        path
        for path in session_dir.iterdir()
        if path.name in required_controls
        or path.name == "instrument_manifest.json"
        or path.name.startswith("ack-")
    )
    found = {path.name for path in controls}
    if not required_controls.issubset(found):
        return False, "SESSION_CONTROL_OR_AUDIT_FILES_MISSING", {}
    if any(path.is_symlink() or not path.is_file() for path in controls):
        return False, "SESSION_CONTROL_OR_AUDIT_FILE_UNSAFE", {}

    existing_journal_files = {
        path.name
        for path in session_dir.iterdir()
        if path.is_file() and _SEGMENT_ARCHIVE_RE.fullmatch(path.name)
    }
    if not existing_journal_files.issubset(expected_names):
        return False, "SESSION_FILES_NOT_COVERED_BY_ARCHIVE", {}

    try:
        with tempfile.TemporaryDirectory(prefix=f"journal-archive-verify-{session_dir.name}-") as temporary:
            scratch = Path(temporary) / session_dir.name
            scratch.mkdir()
            for control in controls:
                shutil.copyfile(control, scratch / control.name)

            with tarfile.open(archive_path, mode="r:gz") as archive:
                members = archive.getmembers()
                if len(members) != len(expected_names) or len(members) > 8192:
                    return False, "ARCHIVE_MEMBER_COUNT_INVALID", {}
                names: set[str] = set()
                total_bytes = 0
                for member in members:
                    name = member.name
                    limit = 1_048_576 if name.endswith(".seal.json") else 8_388_608
                    if (
                        not member.isfile()
                        or Path(name).name != name
                        or _SEGMENT_ARCHIVE_RE.fullmatch(name) is None
                        or name in names
                        or type(member.size) is not int
                        or member.size < 0
                        or member.size > limit
                    ):
                        return False, "ARCHIVE_MEMBER_UNSAFE_OR_OVERSIZE", {}
                    total_bytes += member.size
                    if total_bytes > 1_073_741_824:
                        return False, "ARCHIVE_UNCOMPRESSED_SIZE_LIMIT", {}
                    names.add(name)
                    source = archive.extractfile(member)
                    if source is None:
                        return False, f"ARCHIVE_MEMBER_UNREADABLE:{name}", {}
                    with source, (scratch / name).open("xb") as output:
                        shutil.copyfileobj(source, output, length=1024 * 1024)
                if names != expected_names:
                    return False, "ARCHIVE_MEMBER_SET_MISMATCH", {}

            # If an original segment/seal is still present, it must match the
            # immutable archive bytes. Missing originals are allowed only
            # because the complete verified archive is the restoration source.
            for name in existing_journal_files:
                current = session_dir / name
                archived = scratch / name
                if _sha256_file(current) != _sha256_file(archived):
                    return False, f"ORIGINAL_ARCHIVE_CONFLICT:{name}", {}

            from nse_quant.data_platform.capture_health import inspect_capture
            from nse_quant.data_platform.native_kite_capture import verify_sealed_session

            health = inspect_capture(scratch)
            if not health.automatic_ingestion_allowed:
                return False, "ARCHIVED_CAPTURE_NOT_CLEAN:" + ",".join(health.issues), {}
            verified_segments = verify_sealed_session(
                scratch,
                acknowledgement_manifest_root=acknowledgement_manifest_root,
            )
            acknowledgements = {
                path.name: _sha256_file(path)
                for path in sorted(scratch.glob("ack-*.json"))
            }
            pins: dict[str, object] = {
                "capture_source_fingerprint": health.source_fingerprint,
                "capture_audit_job_id": health.audit_job_id,
                "capture_audit_sha256": _sha256_file(scratch / "audit.duckdb"),
                "session_start_sha256": _sha256_file(scratch / "session_start.json"),
                "session_final_sha256": _sha256_file(scratch / "session_final.json"),
                "acknowledgement_sha256s": acknowledgements,
                "verified_segments": [
                    {"file": item.path.name, "sha256": item.sha256, "records": item.records}
                    for item in verified_segments
                ],
                "verified_segment_count": len(verified_segments),
                "verified_record_count": sum(item.records for item in verified_segments),
            }
            for key, value in pins.items():
                previous = manifest_payload.get(key)
                if previous is not None and previous != value:
                    return False, f"ARCHIVE_CONTROL_IDENTITY_MISMATCH:{key}", {}
            return True, "ARCHIVED_CAPTURE_VERIFIED", pins
    except (OSError, ValueError, tarfile.TarError, EOFError) as exc:
        return False, f"ARCHIVED_CAPTURE_VERIFICATION_ERROR:{type(exc).__name__}", {}


def _sha256_file(path: Path) -> str:
    return sha256_file(path)


def _verify_durable_session_receipt(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    manifest_root: Path,
    journal_pins: dict[str, object],
) -> tuple[bool, str, dict[str, object]]:
    if manifest_root.is_symlink() or not manifest_root.is_dir():
        return False, "CAPTURE_MANIFEST_ROOT_MISSING_OR_UNSAFE", {}
    tables = {
        (str(row[0]), str(row[1]))
        for row in conn.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema IN ('medallion_audit', 'bronze')
            """
        ).fetchall()
    }
    required = {
        ("medallion_audit", "capture_session_receipts"),
        ("medallion_audit", "jobs"),
        ("medallion_audit", "job_events"),
        ("bronze", "ingest_batches"),
        ("bronze", "input_artifacts"),
        ("bronze", "event_variants_unified"),
    }
    if not required.issubset(tables):
        return False, "MEDALLION_SESSION_OR_SEGMENT_RECEIPT_SCHEMA_MISSING", {}
    receipts = conn.execute(
        """
        SELECT ingestion_job_id, manifest_sha256, segment_count, record_count
        FROM medallion_audit.capture_session_receipts
        WHERE capture_session_id=?
        """,
        [session_id],
    ).fetchall()
    if len(receipts) != 1:
        return False, "DURABLE_SESSION_RECEIPT_MISSING_OR_DUPLICATE", {}
    ingestion_job_id, manifest_sha256, segment_count, record_count = receipts[0]
    if (
        not isinstance(ingestion_job_id, str)
        or not ingestion_job_id
        or not isinstance(manifest_sha256, str)
        or len(manifest_sha256) != 64
        or type(segment_count) is not int
        or type(record_count) is not int
    ):
        return False, "DURABLE_SESSION_RECEIPT_INVALID", {}
    manifest_path = manifest_root / f"{manifest_sha256}.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return False, "SESSION_PLAN_MANIFEST_MISSING_OR_UNSAFE", {}
    manifest_bytes = manifest_path.read_bytes()
    if sha256_hex(manifest_bytes) != manifest_sha256:
        return False, "SESSION_PLAN_MANIFEST_HASH_MISMATCH", {}
    try:
        session_manifest = loads(manifest_bytes)
    except ValueError:
        return False, "SESSION_PLAN_MANIFEST_INVALID", {}
    expected_segments = journal_pins.get("verified_segments")
    if (
        not isinstance(session_manifest, dict)
        or session_manifest.get("command") != "medallion.ingest_kite_session@1"
        or session_manifest.get("session_id") != session_id
        or session_manifest.get("segments") != expected_segments
        or segment_count != journal_pins.get("verified_segment_count")
        or record_count != journal_pins.get("verified_record_count")
    ):
        return False, "SESSION_PLAN_MANIFEST_JOURNAL_IDENTITY_MISMATCH", {}

    expected_acknowledgements = session_manifest.get("acknowledgements")
    observed_acknowledgements = journal_pins.get("acknowledgement_sha256s")
    if not isinstance(expected_acknowledgements, list) or not isinstance(observed_acknowledgements, dict):
        return False, "SESSION_PLAN_ACKNOWLEDGEMENTS_INVALID", {}
    expected_ack_hashes = {
        str(item.get("file")): item.get("manifest_sha256")
        for item in expected_acknowledgements
        if isinstance(item, dict)
    }
    if expected_ack_hashes != observed_acknowledgements:
        return False, "SESSION_PLAN_ACKNOWLEDGEMENT_IDENTITY_MISMATCH", {}

    parent_audit = conn.execute(
        """
        SELECT j.command_name, j.parent_job_id, j.scope_ref,
               (SELECT e.state FROM medallion_audit.job_events AS e
                WHERE e.job_id=j.job_id
                ORDER BY e.event_index DESC LIMIT 1)
        FROM medallion_audit.jobs AS j
        WHERE j.job_id=?
        """,
        [ingestion_job_id],
    ).fetchone()
    if parent_audit != (
        "medallion.ingest_kite_session@1",
        None,
        "sha256:" + manifest_sha256,
        "SUCCEEDED",
    ):
        return False, "SESSION_INGESTION_AUDIT_NOT_SUCCEEDED_OR_SCOPE_MISMATCH", {}

    if not isinstance(expected_segments, list) or len(expected_segments) != segment_count:
        return False, "SESSION_PLAN_SEGMENT_INVENTORY_INVALID", {}
    expected_batch_keys: set[str] = set()
    for segment in expected_segments:
        if (
            not isinstance(segment, dict)
            or not isinstance(segment.get("file"), str)
            or not isinstance(segment.get("sha256"), str)
            or len(segment["sha256"]) != 64
            or type(segment.get("records")) is not int
            or segment["records"] <= 0
        ):
            return False, "SESSION_PLAN_SEGMENT_IDENTITY_INVALID", {}
        segment_name = segment["file"]
        segment_sha = segment["sha256"]
        segment_records = segment["records"]
        batch_key = f"kite:{session_id}:{segment_name}:{segment_sha}"
        expected_batch_keys.add(batch_key)
        batch_rows = conn.execute(
            """
            SELECT batch_fingerprint, input_file_hash, input_events, inserted_variants,
                   exact_retries, conflict_variants, job_id
            FROM bronze.ingest_batches
            WHERE batch_key=?
            """,
            [batch_key],
        ).fetchall()
        if len(batch_rows) != 1:
            return False, f"SEGMENT_BATCH_RECEIPT_MISSING_OR_DUPLICATE:{segment_name}", {}
        fingerprint, input_hash, input_events, inserted, retries, conflicts, child_job_id = batch_rows[0]
        if (
            not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or input_hash != segment_sha
            or input_events != segment_records
            or type(inserted) is not int
            or type(retries) is not int
            or type(conflicts) is not int
            or inserted < 0
            or retries < 0
            or conflicts != 0
            or inserted + retries + conflicts != segment_records
            or not isinstance(child_job_id, str)
            or not child_job_id
        ):
            return False, f"SEGMENT_BATCH_RECEIPT_INVALID:{segment_name}", {}
        artifact = conn.execute(
            """
            SELECT sha256(artifact_bytes)
            FROM bronze.input_artifacts
            WHERE artifact_hash=?
            """,
            [segment_sha],
        ).fetchone()
        if artifact is None or artifact[0] != segment_sha:
            return False, f"SEGMENT_INPUT_ARTIFACT_MISSING_OR_MISMATCHED:{segment_name}", {}
        segment_plan = {
            "session_id": session_id,
            "segment": segment_name,
            "sha256": segment_sha,
        }
        expected_scope = "sha256:" + sha256_hex(orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS))
        child_audit = conn.execute(
            """
            SELECT j.command_name, j.parent_job_id, j.scope_ref,
                   (SELECT e.state FROM medallion_audit.job_events AS e
                    WHERE e.job_id=j.job_id
                    ORDER BY e.event_index DESC LIMIT 1)
            FROM medallion_audit.jobs AS j
            WHERE j.job_id=?
            """,
            [child_job_id],
        ).fetchone()
        if child_audit != (
            "medallion.ingest_kite_segment@1",
            ingestion_job_id,
            expected_scope,
            "SUCCEEDED",
        ):
            return False, f"SEGMENT_INGESTION_AUDIT_INVALID:{segment_name}", {}
        first_write_count = conn.execute(
            """
            SELECT count(*)
            FROM bronze.event_variants_unified
            WHERE capture_session_id=? AND first_batch_key=?
            """,
            [session_id, batch_key],
        ).fetchone()
        if first_write_count is None or first_write_count[0] != inserted:
            return False, f"SEGMENT_FIRST_WRITE_COUNT_MISMATCH:{segment_name}", {}

    session_batch_rows = conn.execute(
        """
        SELECT batch_key
        FROM bronze.ingest_batches
        WHERE starts_with(batch_key, ?)
        """,
        [f"kite:{session_id}:"],
    ).fetchall()
    if {str(row[0]) for row in session_batch_rows} != expected_batch_keys:
        return False, "SESSION_SEGMENT_BATCH_SET_MISMATCH", {}

    native_option_chain_rows = int(
        conn.execute(
            """
            SELECT count(*)
            FROM bronze.event_variants_unified
            WHERE capture_session_id=?
              AND payload_format='native-option-chain-snapshot@1'
            """,
            [session_id],
        ).fetchone()[0]
    )
    native_silver_receipt = False
    if native_option_chain_rows:
        if ("silver", "native_option_chain_session_receipts") not in {
            (str(row[0]), str(row[1]))
            for row in conn.execute(
                "SELECT table_schema, table_name FROM information_schema.tables"
            ).fetchall()
        }:
            return False, "NATIVE_OPTION_SILVER_RECEIPT_TABLE_MISSING", {}
        receipt = conn.execute(
            """
            SELECT parent_job_id, publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_chain_session_receipts
            WHERE capture_session_id=?
            """,
            [session_id],
        ).fetchone()
        if receipt != (ingestion_job_id, False, False):
            return False, "NATIVE_OPTION_SILVER_RECEIPT_MISSING_OR_CONFLICT", {}
        native_silver_receipt = True

    return True, "INGESTION_RECEIPT_VERIFIED", {
        "ingestion_job_id": ingestion_job_id,
        "session_manifest_sha256": manifest_sha256,
        "ingestion_receipt_segment_count": segment_count,
        "ingestion_receipt_record_count": record_count,
        "native_option_chain_session_receipt": native_silver_receipt,
    }


def verify_session_for_offload_prune(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    session_dir: Path,
    parquet_root: Path,
    manifest_root: Path,
) -> dict[str, object]:
    """Prove clean capture, preserved ACKs, durable ingestion and Silver parity before Bronze prune."""
    if session_dir.is_symlink() or not session_dir.is_dir() or session_dir.name != session_id:
        return {"status": "BLOCKED", "reason": "SESSION_DIRECTORY_IDENTITY_OR_PATH_INVALID"}
    if manifest_root.is_symlink() or not manifest_root.is_dir():
        return {"status": "BLOCKED", "reason": "CAPTURE_MANIFEST_ROOT_MISSING_OR_UNSAFE"}
    offload_ok, offload_reason = verify_offload_manifest(
        parquet_root,
        session_id,
        require_pruned=False,
    )
    if not offload_ok:
        return {"status": "BLOCKED", "reason": f"OFFLOAD_PARQUET_NOT_VERIFIED:{offload_reason}"}
    sealed, reason = is_session_sealed(session_dir)
    if not sealed:
        return {"status": "BLOCKED", "reason": reason}

    from nse_quant.data_platform.capture_health import inspect_capture
    from nse_quant.data_platform.native_kite_capture import verify_sealed_session

    health = inspect_capture(session_dir)
    if not health.automatic_ingestion_allowed:
        return {
            "status": "BLOCKED",
            "reason": "CAPTURE_HEALTH_NOT_CLEAN",
            "capture_health_status": health.status,
            "capture_audit_state": health.audit_state,
            "capture_issues": list(health.issues),
        }
    try:
        segments = verify_sealed_session(
            session_dir,
            acknowledgement_manifest_root=manifest_root,
        )
    except Exception as exc:
        return {
            "status": "BLOCKED",
            "reason": f"SEALED_JOURNAL_VERIFICATION_FAILED:{type(exc).__name__}",
            "detail": str(exc)[:512],
        }
    if not segments:
        return {"status": "BLOCKED", "reason": "EMPTY_SESSION_CANNOT_BE_PRUNED"}

    ack_hashes = {
        path.name: sha256_file(path)
        for path in sorted(session_dir.glob("ack-*.json"))
        if not path.is_symlink() and path.is_file()
    }
    journal_pins: dict[str, object] = {
        "verified_segments": [
            {"file": item.path.name, "sha256": item.sha256, "records": item.records}
            for item in segments
        ],
        "verified_segment_count": len(segments),
        "verified_record_count": sum(item.records for item in segments),
        "acknowledgement_sha256s": ack_hashes,
    }
    try:
        from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view
        from nse_quant.data_platform.bronze_parity import check_session_parity

        routed = ensure_event_variants_union_view(conn, parquet_root=parquet_root, cutover_session=session_id)
        parity_report = check_session_parity(conn, session_id, parquet_root)
    except (duckdb.Error, OSError, RuntimeError, ValueError) as exc:
        return {
            "status": "BLOCKED",
            "reason": f"BRONZE_SILVER_PARITY_CHECK_FAILED:{type(exc).__name__}",
            "detail": str(exc)[:512],
        }
    if parity_report.get("compaction_safe") is not True:
        return {
            "status": "BLOCKED",
            "reason": "BRONZE_SILVER_PARITY_NOT_COMPACTION_SAFE",
            "parity_report": parity_report,
        }

    receipt_ok, receipt_reason, receipt_pins = _verify_durable_session_receipt(
        conn,
        session_id=session_id,
        manifest_root=manifest_root,
        journal_pins=journal_pins,
    )
    if not receipt_ok:
        return {
            "status": "BLOCKED",
            "reason": receipt_reason,
            "parity_report": parity_report,
        }
    return {
        "status": "PASS",
        "session_id": session_id,
        "capture_health_status": health.status,
        "capture_audit_state": health.audit_state,
        "capture_source_fingerprint": health.source_fingerprint,
        "verified_segment_count": len(segments),
        "verified_record_count": sum(item.records for item in segments),
        "acknowledgement_count": len(ack_hashes),
        "ingestion_receipt": receipt_pins,
        "parity_report": parity_report,
        "union_view_routed_sessions": routed,
        "decision_eligibility_asserted": False,
        "live_trading_authority": False,
    }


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
    if session_dir.is_symlink() or not session_dir.is_dir():
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="INVALID_SESSION_DIR")
    if session_dir.name != session_id:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="SESSION_ID_MISMATCH")

    dst_dir = (archive_root / session_id).resolve()
    if dst_dir == src_resolved or src_resolved.is_relative_to(dst_dir) or dst_dir.is_relative_to(src_resolved):
        raise ValueError(f"Refusing overlapping archive_root {archive_root} and session_dir {session_dir}")

    final_path = session_dir / "session_final.json"
    if final_path.is_symlink() or not final_path.is_file():
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="MISSING_SESSION_FINAL")
    try:
        final_payload = loads(final_path.read_bytes())
    except (OSError, ValueError):
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="INVALID_SESSION_FINAL")
    if (
        not isinstance(final_payload, dict)
        or final_payload.get("capture_session_id") != session_id
        or final_payload.get("status") != "CLOSED"
        or final_payload.get("journal_version") != 1
    ):
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="SESSION_NOT_CLOSED_OR_IDENTITY_INVALID")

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
        if candidate.is_symlink():
            continue
        try:
            candidate_payload = loads(candidate.read_bytes())
        except (OSError, ValueError):
            continue
        if isinstance(candidate_payload, dict) and candidate_payload.get("session_id") == session_id:
            offload_matches.append((candidate, candidate_payload))
    if len(offload_matches) != 1:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="OFFLOAD_MANIFEST_MISSING_OR_AMBIGUOUS")
    offload_manifest_path, offload_payload = offload_matches[0]
    if not _manifest_hash_valid(offload_payload):
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="OFFLOAD_MANIFEST_HASH_MISMATCH")

    # Re-check the complete unified Bronze/Parquet event set against Silver
    # after DuckDB pruning and before any source journal unlink.
    from nse_quant.data_platform.bronze_parity import check_session_parity

    try:
        from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view

        ensure_event_variants_union_view(conn, parquet_root=parquet_root, cutover_session=session_id)
        parity_report = check_session_parity(conn, session_id, parquet_root)
        parity_evidence, parity_evidence_sha256 = _build_parity_evidence(session_id, parity_report)
    except (duckdb.Error, OSError, RuntimeError, ValueError) as exc:
        return ArchiveStats(
            session_id=session_id,
            status="SKIPPED",
            reason=f"UNSAFE_COMPACTION:{type(exc).__name__}",
        )

    pruned_at_utc = offload_payload.get("pruned_at_utc")
    if offload_payload.get("duckdb_pruned") is not True or not isinstance(pruned_at_utc, str):
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="OFFLOAD_PRUNE_RECEIPT_MISSING")
    try:
        pruned_at = datetime.fromisoformat(pruned_at_utc.replace("Z", "+00:00"))
        parity_at = datetime.fromisoformat(str(parity_evidence["verified_at_utc"]).replace("Z", "+00:00"))
    except ValueError:
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="OFFLOAD_PRUNE_CLOCK_INVALID")
    if (
        pruned_at.tzinfo is None
        or parity_at.tzinfo is None
        or parity_at < pruned_at
    ):
        return ArchiveStats(session_id=session_id, status="SKIPPED", reason="OFFLOAD_PRUNE_CLOCK_ORDER_INVALID")

    offload_payload["parity_evidence"] = parity_evidence
    offload_payload["parity_evidence_sha256"] = parity_evidence_sha256
    _set_manifest_sha256(offload_payload)
    _atomic_write_json(offload_manifest_path, offload_payload)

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
            "file_count": len(expected_names),
            "members": sorted(expected_names),
            "segment_count": segment_count,
            "seal_count": seal_count,
            "original_bytes": original_bytes,
            "compression_ratio": round(original_bytes / archive_bytes, 2) if archive_bytes else None,
            "originals_deleted": False,
            "deleted_file_count": 0,
            "bronze_pruned_at_utc": pruned_at_utc,
            "parity_evidence": parity_evidence,
            "parity_evidence_sha256": parity_evidence_sha256,
        }
        _set_manifest_sha256(manifest_payload)
        _atomic_write_json(manifest_path, manifest_payload)

        built_ok, built_reason = _verify_archive_against_manifest(archive_path, manifest_path, expected_names)
        if not built_ok:
            raise RuntimeError(f"Post-build archive verification failed for {session_id}: {built_reason}")
    else:
        existing_manifest = loads(manifest_path.read_bytes())
        if not isinstance(existing_manifest, dict):
            raise RuntimeError(f"Archive manifest changed during verification for {session_id}")
        manifest_payload = existing_manifest
        manifest_payload["bronze_pruned_at_utc"] = pruned_at_utc
        manifest_payload["parity_evidence"] = parity_evidence
        manifest_payload["parity_evidence_sha256"] = parity_evidence_sha256
        archive_bytes = archive_path.stat().st_size
        manifest_original_bytes = manifest_payload.get("original_bytes")
        if type(manifest_original_bytes) is not int or manifest_original_bytes < 0:
            raise RuntimeError(f"Archive manifest has invalid original_bytes for {session_id}")
        original_bytes = manifest_original_bytes

    manifest_root = parquet_root.parent / "manifests" / "capture_ingestion"
    journal_ok, journal_reason, journal_pins = _verify_journal_archive_source(
        session_dir,
        archive_path,
        expected_names,
        manifest_payload,
        manifest_root,
    )
    if not journal_ok:
        return ArchiveStats(
            session_id=session_id,
            status="SKIPPED",
            reason=journal_reason,
            archive_path=archive_path,
            manifest_path=manifest_path,
        )
    manifest_payload.update(journal_pins)
    if delete_originals:
        receipt_ok, receipt_reason, receipt_pins = _verify_durable_session_receipt(
            conn,
            session_id=session_id,
            manifest_root=manifest_root,
            journal_pins=journal_pins,
        )
        if not receipt_ok:
            return ArchiveStats(
                session_id=session_id,
                status="SKIPPED",
                reason=receipt_reason,
                archive_path=archive_path,
                manifest_path=manifest_path,
            )
        manifest_payload.update(receipt_pins)
    _set_manifest_sha256(manifest_payload)
    _atomic_write_json(manifest_path, manifest_payload)

    deleted_count = 0
    failed_unlinks: list[str] = []
    if delete_originals:
        for p in files:
            try:
                p.unlink()
                deleted_count += 1
            except OSError:
                failed_unlinks.append(p.name)

        remaining_members = [
            name
            for name in expected_names
            if (session_dir / name).exists()
        ]
        manifest_payload["originals_deleted"] = not failed_unlinks and not remaining_members
        manifest_payload["deleted_file_count"] = len(expected_names) - len(remaining_members)
        manifest_payload["last_unlink_at_utc"] = datetime.now(UTC).isoformat()
        if failed_unlinks:
            manifest_payload["failed_unlink_sample"] = failed_unlinks[:20]
        else:
            manifest_payload.pop("failed_unlink_sample", None)
        _set_manifest_sha256(manifest_payload)
        _atomic_write_json(manifest_path, manifest_payload)

        if failed_unlinks:
            raise OSError(f"Failed to unlink {len(failed_unlinks)} archived segments for {session_id}")

    if not delete_originals:
        _set_manifest_sha256(manifest_payload)
        _atomic_write_json(manifest_path, manifest_payload)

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

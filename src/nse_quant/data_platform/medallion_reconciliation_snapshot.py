"""Create verified, run-scoped DuckDB snapshots for offline reconciliation."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shutil
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze import BronzeEventStore

_SNAPSHOT_DIR = ".medallion-reconciliation-snapshots"
_RECONCILIATION_LOCK = "medallion-reconciliation.lock"
_OWNER_LOCK = "medallion-store-owner.lock"
_RUN_NAME = re.compile(r"\.building-([0-9a-f]{32})\Z")
_REQUIRED_TABLES = {
    ("bronze", "schema_versions"),
    ("bronze", "event_variants"),
    ("bronze", "input_artifacts"),
    ("bronze", "ingest_batches"),
    ("medallion_audit", "jobs"),
    ("medallion_audit", "job_events"),
    ("medallion_audit", "capture_session_receipts"),
    ("medallion_audit", "option_stream_bronze_migrations"),
    ("medallion_audit", "native_iv30_bronze_migrations"),
}


class ReconciliationSnapshotError(RuntimeError):
    """Raised when an immutable owner snapshot cannot be proven safe to use."""


@dataclass(frozen=True)
class VerifiedOwnerSnapshot:
    run_id: str
    path: Path
    source_identity: str
    snapshot_sha256: str
    catalog_sha256: str
    source_bytes: int
    snapshot_bytes: int
    storage_budget_bytes: int
    duckdb_version: str

    def report_fields(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "source_identity": self.source_identity,
            "snapshot_sha256": self.snapshot_sha256,
            "catalog_sha256": self.catalog_sha256,
            "source_bytes": self.source_bytes,
            "snapshot_bytes": self.snapshot_bytes,
            "storage_budget_bytes": self.storage_budget_bytes,
            "duckdb_version": self.duckdb_version,
        }


@contextmanager
def _file_lock(path: Path, *, conflict_code: str) -> Iterator[None]:
    if path.is_symlink():
        raise ReconciliationSnapshotError(f"{conflict_code}_LOCK_PATH_SYMLINK")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.parent.is_symlink():
        raise ReconciliationSnapshotError(f"{conflict_code}_LOCK_DIRECTORY_SYMLINK")
    handle = path.open("a+b")
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl_module = __import__("fcntl")

                fcntl_module.flock(
                    handle.fileno(),
                    fcntl_module.LOCK_EX | fcntl_module.LOCK_NB,
                )
        except OSError as exc:
            if exc.errno in {
                errno.EACCES,
                errno.EAGAIN,
                errno.EDEADLK,
                getattr(errno, "EDEADLOCK", errno.EDEADLK),
            }:
                raise ReconciliationSnapshotError(f"{conflict_code}_LOCK_HELD") from exc
            raise
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl_module = __import__("fcntl")

                fcntl_module.flock(handle.fileno(), fcntl_module.LOCK_UN)
    finally:
        handle.close()


def _source_identity(path: Path) -> dict[str, Any]:
    stat = path.stat()
    wal_path = path.with_suffix(path.suffix + ".wal")
    wal_stat = wal_path.stat() if wal_path.exists() else None
    return {
        "path": str(path.resolve()),
        "device": stat.st_dev,
        "inode": stat.st_ino,
        "size": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
        "wal_size": wal_stat.st_size if wal_stat is not None else 0,
        "wal_mtime_ns": wal_stat.st_mtime_ns if wal_stat is not None else None,
    }


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _tree_bytes(path: Path) -> int:
    total = 0
    for entry in path.rglob("*"):
        if entry.is_symlink():
            raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_SYMLINK_REJECTED")
        if entry.is_file():
            total += entry.stat().st_size
    return total


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _catalog_manifest(conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    tables = conn.execute(
        """SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_catalog=current_database()
          AND table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name"""
    ).fetchall()
    columns = conn.execute(
        """SELECT table_schema, table_name, ordinal_position, column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_catalog=current_database()
          AND table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name, ordinal_position"""
    ).fetchall()
    sequences = conn.execute(
        """SELECT schema_name, sequence_name, start_value, min_value, max_value,
                  increment_by, cycle, sql
        FROM duckdb_sequences()
        WHERE database_name=current_database() AND NOT temporary
        ORDER BY schema_name, sequence_name"""
    ).fetchall()
    triggers = conn.execute(
        """SELECT schema_name, trigger_name, table_name, action_timing,
                  event_manipulation, for_each, sql
        FROM duckdb_triggers()
        WHERE database_name=current_database() AND NOT temporary
        ORDER BY schema_name, trigger_name"""
    ).fetchall()
    if triggers:
        raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_UNSUPPORTED_TRIGGERS")
    table_keys = {(str(row[0]), str(row[1])) for row in tables}
    missing = sorted(_REQUIRED_TABLES - table_keys)
    if missing:
        raise ReconciliationSnapshotError(
            "MEDALLION_SNAPSHOT_REQUIRED_SCHEMA_MISSING:" + ",".join(f"{s}.{t}" for s, t in missing)
        )
    BronzeEventStore(conn).verify_target()
    row_counts: list[tuple[str, str, int]] = []
    for schema, table, table_type in tables:
        if table_type == "BASE TABLE":
            count = conn.execute(
                f"SELECT count(*) FROM {_identifier(str(schema))}.{_identifier(str(table))}"
            ).fetchone()
            if count is None or type(count[0]) is not int:
                raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_TABLE_COUNT_INVALID")
            row_counts.append((str(schema), str(table), count[0]))
    return {
        "tables": tables,
        "columns": columns,
        "row_counts": row_counts,
        "sequences": sequences,
        "triggers": triggers,
    }


def _catalog_sha256(manifest: dict[str, Any]) -> str:
    encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(encoded).hexdigest()


def _copy_database(
    source_conn: duckdb.DuckDBPyConnection,
    *,
    target_path: Path,
) -> None:
    export_dir = target_path.parent / "export"
    export_literal = str(export_dir).replace("'", "''")
    target_path_literal = str(target_path).replace("'", "''")
    source_conn.execute(f"EXPORT DATABASE '{export_literal}' (FORMAT parquet, COMPRESSION zstd)")
    with duckdb.connect(target_path_literal) as target_conn:
        target_conn.execute(f"IMPORT DATABASE '{export_literal}'")


def _clean_abandoned(root: Path) -> None:
    if root.is_symlink():
        raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_ROOT_SYMLINK")
    root.mkdir(parents=True, exist_ok=True)
    for entry in root.iterdir():
        match = _RUN_NAME.fullmatch(entry.name)
        if match is None or entry.is_symlink() or not entry.is_dir():
            raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_UNMANAGED_ENTRY")
        shutil.rmtree(entry)


@contextmanager
def verified_owner_snapshot(owner_path: Path) -> Iterator[VerifiedOwnerSnapshot]:
    """Yield a verified logical backup while coordinating with the sole owner.

    The owner lock is acquired only during snapshot creation. The independent
    reconciliation lock is held until cleanup, so no concurrent run can remove
    or replace this run's snapshot.
    """
    requested = owner_path.expanduser()
    if requested.is_symlink() or not requested.is_file():
        raise ReconciliationSnapshotError("UNIFIED_MEDALLION_DB_NOT_FOUND_OR_SYMLINK")
    source = requested.resolve(strict=True)
    lock_dir = source.parent / ".locks"
    snapshot_root = source.parent / _SNAPSHOT_DIR
    run_id = uuid.uuid4().hex
    run_dir = snapshot_root / f".building-{run_id}"
    # DuckDB sequence DDL may include the source catalog name. Preserve the
    # owner's basename so EXPORT/IMPORT reconstructs qualified sequences.
    snapshot_path = run_dir / source.name
    created = False

    with _file_lock(lock_dir / _RECONCILIATION_LOCK, conflict_code="MEDALLION_RECONCILIATION"):
        _clean_abandoned(snapshot_root)
        run_dir.mkdir()
        created = True
        try:
            # Lock order is reconciliation -> owner. It matches no owner code
            # path in reverse order, so it cannot deadlock the writer.
            with _file_lock(lock_dir / _OWNER_LOCK, conflict_code="MEDALLION_OWNER"):
                before = _source_identity(source)
                source_bytes = int(before["size"]) + int(before["wal_size"])
                storage_budget_bytes = max(1, source_bytes * 4)
                free_bytes = shutil.disk_usage(snapshot_root).free
                if free_bytes < storage_budget_bytes:
                    raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_STORAGE_BUDGET_EXCEEDED")
                source_conn = duckdb.connect(str(source), read_only=True)
                try:
                    source_catalog = _catalog_manifest(source_conn)
                    _copy_database(
                        source_conn,
                        target_path=snapshot_path,
                    )
                finally:
                    source_conn.close()
                after = _source_identity(source)
                if before != after:
                    raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_SOURCE_IDENTITY_CHANGED")
                if _tree_bytes(run_dir) > storage_budget_bytes:
                    raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_STORAGE_BUDGET_EXCEEDED")

            # Reopen through DuckDB itself, read-only, and verify catalog,
            # schema, and every base-table cardinality before exposing it.
            try:
                with duckdb.connect(str(snapshot_path), read_only=True) as snapshot_conn:
                    snapshot_catalog = _catalog_manifest(snapshot_conn)
            except Exception as exc:
                raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_INTEGRITY_CHECK_FAILED") from exc
            if source_catalog != snapshot_catalog:
                raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_CATALOG_MISMATCH")
            snapshot_digest = _sha256_file(snapshot_path)
            source_identity_bytes = json.dumps(before, sort_keys=True, separators=(",", ":")).encode()
            source_identity = hashlib.sha256(source_identity_bytes).hexdigest()
            snapshot = VerifiedOwnerSnapshot(
                run_id=run_id,
                path=snapshot_path,
                source_identity=source_identity,
                snapshot_sha256=snapshot_digest,
                catalog_sha256=_catalog_sha256(snapshot_catalog),
                source_bytes=source_bytes,
                snapshot_bytes=snapshot_path.stat().st_size,
                storage_budget_bytes=storage_budget_bytes,
                duckdb_version=duckdb.__version__,
            )
            marker = {
                "snapshot_schema": 1,
                "run_id": run_id,
                "source_identity": source_identity,
                "snapshot_sha256": snapshot.snapshot_sha256,
                "catalog_sha256": snapshot.catalog_sha256,
                "created_at": datetime.now(UTC).isoformat(),
            }
            (run_dir / "snapshot.json").write_text(
                json.dumps(marker, sort_keys=True, separators=(",", ":")) + "\n",
                encoding="utf-8",
            )
            yield snapshot
            if _sha256_file(snapshot_path) != snapshot.snapshot_sha256:
                raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_CHANGED_DURING_RECONCILIATION")
        except Exception:
            raise
        finally:
            if created:
                try:
                    shutil.rmtree(run_dir)
                except OSError as exc:
                    raise ReconciliationSnapshotError("MEDALLION_SNAPSHOT_CLEANUP_FAILED") from exc

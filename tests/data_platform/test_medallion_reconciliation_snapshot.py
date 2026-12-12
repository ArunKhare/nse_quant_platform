from __future__ import annotations

import multiprocessing
import shutil
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform import medallion_reconciliation_snapshot as snapshots
from nse_quant.data_platform.bronze import BronzeEventStore


def _make_owner_database(path: Path) -> None:
    with duckdb.connect(str(path)) as conn:
        BronzeEventStore(conn).initialize()
        conn.execute("CREATE SCHEMA medallion_audit")
        for table in (
            "jobs",
            "job_events",
            "capture_session_receipts",
            "option_stream_bronze_migrations",
            "native_iv30_bronze_migrations",
        ):
            conn.execute(f'CREATE TABLE medallion_audit."{table}" (id INTEGER)')
        conn.execute("CREATE TABLE medallion_audit.owner_write_probe (id INTEGER)")


def _write_and_hold_owner_lock(
    owner_path: str,
    lock_path: str,
    ready: multiprocessing.synchronize.Event,
    release: multiprocessing.synchronize.Event,
) -> None:
    with snapshots._file_lock(Path(lock_path), conflict_code="TEST_OWNER"):
        with duckdb.connect(owner_path) as conn:
            conn.execute("INSERT INTO medallion_audit.owner_write_probe VALUES (1)")
        ready.set()
        if not release.wait(timeout=15):
            raise TimeoutError("test did not release simulated owner")


def _hold_reconciliation_lock(
    lock_path: str,
    ready: multiprocessing.synchronize.Event,
    release: multiprocessing.synchronize.Event,
) -> None:
    with snapshots._file_lock(Path(lock_path), conflict_code="TEST_RECONCILIATION"):
        ready.set()
        if not release.wait(timeout=15):
            raise TimeoutError("test did not release simulated reconciliation")


def _snapshot_dirs(owner_path: Path) -> list[Path]:
    root = owner_path.parent / snapshots._SNAPSHOT_DIR
    return list(root.iterdir()) if root.exists() else []


def test_snapshot_is_verified_read_only_and_cleaned_after_use(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)

    with snapshots.verified_owner_snapshot(owner_path) as snapshot:
        assert snapshot.path.is_file()
        assert snapshot.snapshot_bytes > 0
        assert len(snapshot.snapshot_sha256) == 64
        assert len(snapshot.catalog_sha256) == 64
        assert snapshot.run_id in snapshot.path.parent.name
        with duckdb.connect(str(snapshot.path), read_only=True) as conn:
            assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (0,)
            readonly = conn.execute(
                "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
            ).fetchone()
            assert readonly == (True,)

    assert _snapshot_dirs(owner_path) == []
    with duckdb.connect(str(owner_path), read_only=True) as conn:
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (0,)


def test_owner_write_lock_blocks_snapshot_then_snapshot_includes_committed_write(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    lock_path = owner_path.parent / ".locks" / snapshots._OWNER_LOCK
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    release = context.Event()
    process = context.Process(
        target=_write_and_hold_owner_lock,
        args=(str(owner_path), str(lock_path), ready, release),
    )
    process.start()
    try:
        assert ready.wait(timeout=15)
        with (
            pytest.raises(snapshots.ReconciliationSnapshotError, match="MEDALLION_OWNER_LOCK_HELD"),
            snapshots.verified_owner_snapshot(owner_path),
        ):
            raise AssertionError("snapshot must not start while the owner writes")
    finally:
        release.set()
        process.join(timeout=15)
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
    assert process.exitcode == 0

    with (
        snapshots.verified_owner_snapshot(owner_path) as snapshot,
        duckdb.connect(str(snapshot.path), read_only=True) as conn,
    ):
        assert conn.execute("SELECT count(*) FROM medallion_audit.owner_write_probe").fetchone() == (1,)


def test_interrupted_copy_is_cleaned_and_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)

    def interrupt(_conn: duckdb.DuckDBPyConnection, *, target_path: Path, **_kwargs: object) -> None:
        target_path.write_bytes(b"partial snapshot")
        raise OSError("simulated interruption")

    monkeypatch.setattr(snapshots, "_copy_database", interrupt)
    with pytest.raises(OSError, match="simulated interruption"), snapshots.verified_owner_snapshot(owner_path):
        pass
    assert _snapshot_dirs(owner_path) == []


def test_corrupted_snapshot_fails_integrity_check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    copy = snapshots._copy_database

    def corrupt(conn: duckdb.DuckDBPyConnection, *, target_path: Path, **kwargs: object) -> None:
        copy(conn, target_path=target_path)
        target_path.write_bytes(b"corrupted snapshot")

    monkeypatch.setattr(snapshots, "_copy_database", corrupt)
    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="INTEGRITY_CHECK_FAILED"),
        snapshots.verified_owner_snapshot(owner_path),
    ):
        pass
    assert _snapshot_dirs(owner_path) == []


def test_snapshot_rejects_missing_required_schema(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    with duckdb.connect(str(owner_path)) as conn:
        conn.execute("CREATE TABLE unrelated (id INTEGER)")

    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="REQUIRED_SCHEMA_MISSING"),
        snapshots.verified_owner_snapshot(owner_path),
    ):
        pass
    assert _snapshot_dirs(owner_path) == []


def test_source_identity_change_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    original = snapshots._source_identity
    calls = 0

    def changed(path: Path) -> dict[str, object]:
        nonlocal calls
        calls += 1
        identity = original(path)
        if calls == 2:
            identity["mtime_ns"] = int(identity["mtime_ns"]) + 1
        return identity

    monkeypatch.setattr(snapshots, "_source_identity", changed)
    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="SOURCE_IDENTITY_CHANGED"),
        snapshots.verified_owner_snapshot(owner_path),
    ):
        pass
    assert _snapshot_dirs(owner_path) == []


def test_snapshot_cleanup_failure_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)

    def fail_cleanup(_path: Path) -> None:
        raise PermissionError("simulated cleanup failure")

    monkeypatch.setattr(shutil, "rmtree", fail_cleanup)
    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="CLEANUP_FAILED"),
        snapshots.verified_owner_snapshot(owner_path),
    ):
        pass
    assert len(_snapshot_dirs(owner_path)) == 1


def test_abandoned_snapshot_is_cleaned_before_new_run(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    abandoned = owner_path.parent / snapshots._SNAPSHOT_DIR / (".building-" + "a" * 32)
    abandoned.mkdir(parents=True)
    (abandoned / "partial.parquet").write_bytes(b"abandoned")

    with snapshots.verified_owner_snapshot(owner_path):
        assert not abandoned.exists()
        assert len(_snapshot_dirs(owner_path)) == 1

    assert _snapshot_dirs(owner_path) == []


def test_active_reconciliation_snapshot_is_never_cleaned(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    active = owner_path.parent / snapshots._SNAPSHOT_DIR / (".building-" + "b" * 32)
    active.mkdir(parents=True)
    marker = active / "active.marker"
    marker.write_text("owned by another active run", encoding="utf-8")
    lock_path = owner_path.parent / ".locks" / snapshots._RECONCILIATION_LOCK
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    release = context.Event()
    process = context.Process(target=_hold_reconciliation_lock, args=(str(lock_path), ready, release))
    process.start()
    try:
        assert ready.wait(timeout=15)
        with (
            pytest.raises(snapshots.ReconciliationSnapshotError, match="RECONCILIATION_LOCK_HELD"),
            snapshots.verified_owner_snapshot(owner_path),
        ):
            raise AssertionError("a concurrent reconciliation must not start")
        assert marker.read_text(encoding="utf-8") == "owned by another active run"
    finally:
        release.set()
        process.join(timeout=15)
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)
    assert process.exitcode == 0


def test_insufficient_snapshot_storage_fails_before_copy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)
    monkeypatch.setattr(snapshots.shutil, "disk_usage", lambda _path: type("Usage", (), {"free": 0})())

    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="STORAGE_BUDGET_EXCEEDED"),
        snapshots.verified_owner_snapshot(owner_path),
    ):
        pass
    assert _snapshot_dirs(owner_path) == []


def test_snapshot_mutation_during_handoff_is_rejected(tmp_path: Path) -> None:
    owner_path = tmp_path / "medallion.duckdb"
    _make_owner_database(owner_path)

    with (
        pytest.raises(snapshots.ReconciliationSnapshotError, match="CHANGED_DURING_RECONCILIATION"),
        snapshots.verified_owner_snapshot(owner_path) as snapshot,
    ):
        snapshot.path.write_bytes(b"changed after verification")
    assert _snapshot_dirs(owner_path) == []

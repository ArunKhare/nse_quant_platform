from __future__ import annotations

import json
import tarfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.bronze_parity import check_session_parity
from nse_quant.data_platform.bronze_parquet_offload import (
    archive_session_journals,
    offload_closed_session,
    read_offload_parity_report,
    store_offload_parity_report,
    update_offload_prune_status,
)
from nse_quant.data_platform.bronze_parquet_reader import (
    ensure_event_variants_union_view,
    list_offloaded_session_ids,
)


def _make_duckdb_with_bronze(tmp_path: Path) -> duckdb.DuckDBPyConnection:
    db_path = tmp_path / "medallion.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE SCHEMA bronze")
    conn.execute(
        """
        CREATE TABLE bronze.event_variants (
            capture_session_id VARCHAR,
            event_id VARCHAR,
            ingest_sequence BIGINT,
            payload VARCHAR
        )
        """
    )
    conn.executemany(
        "INSERT INTO bronze.event_variants VALUES (?, ?, ?, ?)",
        [
            ("sess_closed", "ev_1", 1, '{"px":100}'),
            ("sess_closed", "ev_2", 2, '{"px":101}'),
            ("sess_closed", "ev_3", 3, '{"px":102}'),
            ("sess_open", "ev_4", 4, '{"px":103}'),
            ("sess_other", "ev_5", 5, '{"px":104}'),
        ],
    )
    conn.execute("""
        ALTER TABLE bronze.event_variants ADD COLUMN capture_event_id VARCHAR;
        UPDATE bronze.event_variants SET capture_event_id=event_id;
        ALTER TABLE bronze.event_variants ADD COLUMN source VARCHAR DEFAULT 'kite_websocket';
        ALTER TABLE bronze.event_variants ADD COLUMN payload_format VARCHAR DEFAULT 'kite_decoded_tick_json@1';
        CREATE SCHEMA silver;
        CREATE TABLE silver.market_observations AS
        SELECT capture_session_id, capture_event_id FROM bronze.event_variants
    """)
    return conn


def _make_session_dir(root: Path, session_id: str, *, sealed: bool) -> Path:
    session_dir = root / session_id
    session_dir.mkdir(parents=True, exist_ok=True)
    if sealed:
        (session_dir / "session_final.json").write_text('{"status":"CLOSED"}', encoding="utf-8")
    return session_dir


def test_skips_unsealed_session(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_open", sealed=False)

    result = offload_closed_session(
        conn,
        session_id="sess_open",
        session_dir=session_dir,
        parquet_root=tmp_path / "bronze_parquet",
        dry_run=False,
    )

    assert result.status == "SKIPPED"
    assert result.reason == "MISSING_SESSION_FINAL"
    assert result.manifest_path is None


def test_dry_run_does_not_write_parquet_or_manifest(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_closed", sealed=True)
    parquet_root = tmp_path / "bronze_parquet"

    result = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        dry_run=True,
    )

    assert result.status == "DRY_RUN"
    assert result.row_count == 3
    assert not parquet_root.exists()


def test_staged_offload_verifies_and_union_view_deduplicates(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_closed", sealed=True)
    parquet_root = tmp_path / "bronze_parquet"

    staged = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        source="kite",
        session_date="2026-12-30",
        expected_segments=3,
        dry_run=False,
        delete_from_duckdb=False,
    )

    assert staged.status == "VERIFIED_STAGED"
    assert staged.row_count == 3
    assert staged.manifest_path is not None and staged.manifest_path.exists()

    manifest = json.loads(staged.manifest_path.read_text(encoding="utf-8"))
    assert manifest["row_count"] == 3
    assert manifest["min_ingest_sequence"] == 1
    assert manifest["max_ingest_sequence"] == 3
    assert manifest["duckdb_pruned"] is False

    # Base table still has all 5 rows before pruning.
    base_count_row = conn.execute("SELECT COUNT(*) FROM bronze.event_variants").fetchone()
    assert base_count_row is not None
    base_count = base_count_row[0]
    assert base_count == 5

    # Fully staged sessions remain on DuckDB until explicit cutover.
    offloaded_ids = list_offloaded_session_ids(parquet_root)
    assert offloaded_ids == ["sess_closed"]

    assert ensure_event_variants_union_view(conn, parquet_root=parquet_root) == []
    rows = conn.execute("SELECT event_id FROM bronze.event_variants_unified ORDER BY ingest_sequence").fetchall()
    assert [r[0] for r in rows] == ["ev_1", "ev_2", "ev_3", "ev_4", "ev_5"]

    # Second call skips as ALREADY_OFFLOADED.
    second = offload_closed_session(
        conn,
        session_id="sess_closed",
        session_dir=session_dir,
        parquet_root=parquet_root,
        source="kite",
        session_date="2026-12-30",
        dry_run=False,
        delete_from_duckdb=False,
    )
    assert second.status == "SKIPPED"
    assert second.reason == "ALREADY_OFFLOADED"


def test_union_view_works_when_no_parquet_files_exist(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    parquet_root = tmp_path / "bronze_parquet"

    offloaded_ids = ensure_event_variants_union_view(conn, parquet_root=parquet_root)
    assert offloaded_ids == []

    count_row = conn.execute("SELECT COUNT(*) FROM bronze.event_variants_unified").fetchone()
    assert count_row is not None
    count = count_row[0]
    assert count == 5


@pytest.mark.parametrize("delete_flag", [True])
def test_offload_with_prune_checks_duckdb_delete_support(tmp_path: Path, delete_flag: bool) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    journals = tmp_path / "journals"
    session_dir = _make_session_dir(journals, "sess_other", sealed=True)
    parquet_root = tmp_path / "bronze_parquet"

    try:
        res = offload_closed_session(
            conn,
            session_id="sess_other",
            session_dir=session_dir,
            parquet_root=parquet_root,
            dry_run=False,
            delete_from_duckdb=delete_flag,
        )
    except duckdb.BinderException:
        pytest.skip("DuckDB build does not support ctid in DELETE; use ingest_sequence chunking")

    assert res.status == "OFFLOADED"
    remaining_row = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_other'"
    ).fetchone()
    assert remaining_row is not None
    remaining = remaining_row[0]
    assert remaining == 0


def _stage_pruned_session(
    conn: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    session_id: str,
) -> tuple[Path, Path]:
    session_dir = _make_session_dir(tmp_path / "journals", session_id, sealed=True)
    (session_dir / "segment-000001.jsonl").write_text('{"record":1}\n', encoding="utf-8")
    (session_dir / "segment-000001.jsonl.seal.json").write_text('{"sealed":true}\n', encoding="utf-8")
    (session_dir / ".owner_verify_pin.json").write_text("{}", encoding="utf-8")
    parquet_root = tmp_path / "bronze_parquet"
    staged = offload_closed_session(
        conn,
        session_id=session_id,
        session_dir=session_dir,
        parquet_root=parquet_root,
        dry_run=False,
    )
    assert staged.manifest_path is not None
    return session_dir, parquet_root


def test_archive_keeps_control_files_and_only_unlinks_after_verified_archive(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    parity_report = check_session_parity(conn, session_id, parquet_root)
    assert parity_report["compaction_safe"] is True
    parity_verified_at_utc = datetime.now(UTC).isoformat()
    store_offload_parity_report(
        parquet_root,
        session_id,
        parity_report,
        verified_at_utc=parity_verified_at_utc,
    )
    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    assert update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)
    archive_root = tmp_path / "archive" / "journals"

    archived = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
    )
    assert archived.status == "ARCHIVED"
    assert archived.file_count == 2
    assert archived.archive_path is not None
    assert (session_dir / "segment-000001.jsonl").exists()
    assert (session_dir / ".owner_verify_pin.json").exists()
    with tarfile.open(archived.archive_path, mode="r:gz") as archive:
        assert {member.name for member in archive.getmembers()} == {
            "segment-000001.jsonl",
            "segment-000001.jsonl.seal.json",
        }

    conn.execute(
        "INSERT INTO bronze.event_variants (capture_session_id, event_id, ingest_sequence, payload) "
        "VALUES (?, ?, ?, ?)",
        [session_id, "late-row", 10, '{"px":105}'],
    )
    blocked = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert blocked.status == "SKIPPED"
    assert blocked.reason == "DUCKDB_NOT_FULLY_PRUNED"
    assert (session_dir / "segment-000001.jsonl").exists()

    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    ensure_event_variants_union_view(conn, parquet_root=parquet_root)
    deleted = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert deleted.file_count == 2
    assert deleted.deleted_source_files == 2
    assert not (session_dir / "segment-000001.jsonl").exists()
    assert not (session_dir / "segment-000001.jsonl.seal.json").exists()
    assert (session_dir / "session_final.json").exists()
    assert (session_dir / ".owner_verify_pin.json").exists()
    archive_receipt = json.loads((archive_root / session_id / "archive_manifest.json").read_text(encoding="utf-8"))
    assert archive_receipt["originals_deleted"] is True
    assert archive_receipt["deleted_file_count"] == archive_receipt["file_count"] == 2
    assert archive_receipt["parity_evidence"]["report"]["compaction_safe"] is True
    assert len(archive_receipt["parity_evidence_sha256"]) == 64
    offload_receipt = json.loads(next(parquet_root.rglob("_offload_manifest.json")).read_text(encoding="utf-8"))
    assert offload_receipt["parity_evidence_sha256"] == archive_receipt["parity_evidence_sha256"]
    assert deleted.archive_path is not None
    with tarfile.open(deleted.archive_path, mode="r:gz") as archive:
        assert len(archive.getmembers()) == 2


def test_legacy_deleted_archive_without_pre_prune_receipt_stays_blocked(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    assert update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)
    archive_root = tmp_path / "archive" / "journals"
    first = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
    )
    assert first.status == "ARCHIVED"
    for source in session_dir.iterdir():
        if source.is_file() and source.name.startswith("segment-"):
            source.unlink()
    manifest_path = archive_root / session_id / "archive_manifest.json"
    legacy = json.loads(manifest_path.read_text(encoding="utf-8"))
    legacy["originals_deleted"] = True
    legacy["deleted_file_count"] = legacy["file_count"]
    legacy["last_unlink_at_utc"] = "2027-01-01T00:00:00+00:00"
    manifest_path.write_text(json.dumps(legacy), encoding="utf-8")
    ensure_event_variants_union_view(conn, parquet_root=parquet_root)

    verified = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=archive_root,
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )

    assert verified.status == "SKIPPED"
    assert verified.reason == "MISSING_PRE_PRUNE_PARITY_RECEIPT"
    updated = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert updated["last_unlink_at_utc"] == "2027-01-01T00:00:00+00:00"
    assert "parity_evidence" not in updated
    assert updated["originals_deleted"] is True

def test_pre_prune_parity_receipt_survives_interrupted_prune(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    parity = check_session_parity(conn, session_id, parquet_root)
    assert parity["compaction_safe"] is True
    verified_at = datetime.now(UTC).isoformat()
    store_offload_parity_report(
        parquet_root,
        session_id,
        parity,
        verified_at_utc=verified_at,
    )
    conn.execute(
        "DELETE FROM bronze.event_variants WHERE capture_session_id = ? AND ingest_sequence = 1",
        [session_id],
    )
    assert not update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)
    [offload_path] = list(parquet_root.rglob("_offload_manifest.json"))
    partial = json.loads(offload_path.read_text(encoding="utf-8"))
    assert partial["duckdb_pruned"] is False
    assert partial["parity_evidence"]["verified_at_utc"] == verified_at

    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ?", [session_id])
    assert update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)
    reused = read_offload_parity_report(parquet_root, session_id)
    assert reused is not None
    assert reused["compaction_safe"] is True
    assert read_offload_parity_report(parquet_root, session_id) == reused

def test_archive_rejects_partial_prune_and_overlapping_paths(tmp_path: Path) -> None:
    conn = _make_duckdb_with_bronze(tmp_path)
    session_id = "sess_closed"
    session_dir, parquet_root = _stage_pruned_session(conn, tmp_path, session_id)
    conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id = ? AND ingest_sequence = 1", [session_id])
    assert not update_offload_prune_status(conn, session_id=session_id, parquet_root=parquet_root)

    blocked = archive_session_journals(
        session_id=session_id,
        session_dir=session_dir,
        archive_root=tmp_path / "archive" / "journals",
        parquet_root=parquet_root,
        conn=conn,
        delete_originals=True,
    )
    assert blocked.status == "SKIPPED"
    assert blocked.reason == "OFFLOAD_NOT_MARKED_PRUNED"
    assert (session_dir / "segment-000001.jsonl").exists()

    with pytest.raises(ValueError, match="overlapping"):
        archive_session_journals(
            session_id=session_id,
            session_dir=session_dir,
            archive_root=session_dir / "archive",
            parquet_root=parquet_root,
            conn=conn,
        )

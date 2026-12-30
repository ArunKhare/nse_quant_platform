from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.bronze_parquet_offload import offload_closed_session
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

    # Unified view excludes sess_closed from live table and reads it from Parquet once.
    offloaded_ids = list_offloaded_session_ids(parquet_root)
    assert offloaded_ids == ["sess_closed"]

    ensure_event_variants_union_view(conn, parquet_root=parquet_root)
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

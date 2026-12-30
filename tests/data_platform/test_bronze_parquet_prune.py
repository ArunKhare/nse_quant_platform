from __future__ import annotations

import duckdb
import pytest

from nse_quant.data_platform.bronze_parquet_offload import (
    PruneStats,
    delete_session_rows_by_sequence_chunks,
)


def _make_bronze_conn(tmp_path: object) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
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
    rows = [("sess_target", f"ev_{i}", i, "{}") for i in range(1, 11)] + [
        ("sess_keep", "ev_keep_1", 1, "{}"),
        ("sess_keep", "ev_keep_2", 2, "{}"),
    ]
    conn.executemany("INSERT INTO bronze.event_variants VALUES (?, ?, ?, ?)", rows)
    return conn


def test_manifest_verification_gate_blocks_unverified_prune() -> None:
    conn = _make_bronze_conn(None)

    with pytest.raises(RuntimeError, match="manifest verification not confirmed"):
        delete_session_rows_by_sequence_chunks(
            conn,
            session_id="sess_target",
            chunk_rows=4,
            require_manifest_verified=True,
            manifest_verified=False,
        )

    remaining_row = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_target'"
    ).fetchone()
    assert remaining_row is not None
    remaining = remaining_row[0]
    assert remaining == 10


def test_dry_run_reports_rows_without_deleting_or_checkpointing() -> None:
    conn = _make_bronze_conn(None)

    stats: PruneStats = delete_session_rows_by_sequence_chunks(
        conn,
        session_id="sess_target",
        chunk_rows=4,
        checkpoint_every_chunks=2,
        manifest_verified=True,
        dry_run=True,
    )

    assert stats.session_id == "sess_target"
    assert stats.chunks_executed == 3  # 4 + 4 + 2
    assert stats.rows_deleted == 10
    assert stats.checkpoints_executed == 0
    assert stats.last_deleted_sequence == 10

    target_row = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_target'"
    ).fetchone()
    assert target_row is not None
    target_count = target_row[0]
    assert target_count == 10


def test_multi_chunk_delete_advances_cursor_checkpoints_and_preserves_other_sessions() -> None:
    conn = _make_bronze_conn(None)

    stats = delete_session_rows_by_sequence_chunks(
        conn,
        session_id="sess_target",
        chunk_rows=4,
        checkpoint_every_chunks=2,
        max_chunks=None,
        require_manifest_verified=True,
        manifest_verified=True,
        dry_run=False,
    )

    assert stats.chunks_executed == 3
    assert stats.rows_deleted == 10
    assert stats.checkpoints_executed == 1  # chunk 2 triggers CHECKPOINT; chunk 3 does not
    assert stats.last_deleted_sequence == 10

    remaining_target_row = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_target'"
    ).fetchone()
    remaining_keep_row = conn.execute(
        "SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id = 'sess_keep'"
    ).fetchone()
    assert remaining_target_row is not None
    assert remaining_keep_row is not None
    remaining_target = remaining_target_row[0]
    remaining_keep = remaining_keep_row[0]
    assert remaining_target == 0
    assert remaining_keep == 2


def test_max_chunks_caps_partial_prune_for_resumable_maintenance() -> None:
    conn = _make_bronze_conn(None)

    first = delete_session_rows_by_sequence_chunks(
        conn,
        session_id="sess_target",
        chunk_rows=3,
        checkpoint_every_chunks=2,
        max_chunks=2,
        manifest_verified=True,
    )
    assert first.chunks_executed == 2
    assert first.rows_deleted == 6
    assert first.last_deleted_sequence == 6

    remaining_seqs = [
        r[0]
        for r in conn.execute(
            """
            SELECT ingest_sequence
            FROM bronze.event_variants
            WHERE capture_session_id = 'sess_target'
            ORDER BY ingest_sequence
            """
        ).fetchall()
    ]
    assert remaining_seqs == [7, 8, 9, 10]


def test_invalid_chunk_or_checkpoint_args_raise_value_error() -> None:
    conn = _make_bronze_conn(None)

    with pytest.raises(ValueError, match="chunk_rows must be positive"):
        delete_session_rows_by_sequence_chunks(
            conn,
            session_id="sess_target",
            chunk_rows=0,
            manifest_verified=True,
        )

    with pytest.raises(ValueError, match="checkpoint_every_chunks must be positive"):
        delete_session_rows_by_sequence_chunks(
            conn,
            session_id="sess_target",
            checkpoint_every_chunks=0,
            manifest_verified=True,
        )

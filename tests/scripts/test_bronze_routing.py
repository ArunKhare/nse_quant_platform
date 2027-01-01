from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.bronze_parity import check_session_parity
from nse_quant.data_platform.bronze_parquet_offload import offload_closed_session
from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view
from scripts.offloads.offload_bronze_parquet import main


def _stage(conn: duckdb.DuckDBPyConnection, root: Path, sid: str) -> Path:
    journal = root / "journals" / sid
    journal.mkdir(parents=True)
    (journal / "session_final.json").write_text('{"status":"CLOSED"}')
    result = offload_closed_session(conn, session_id=sid, session_dir=journal, parquet_root=root / "pq", dry_run=False)
    assert result.manifest_path
    return result.manifest_path


@pytest.fixture
def store(tmp_path: Path) -> Path:
    with duckdb.connect(str(tmp_path / "data.db")) as conn:
        conn.execute("CREATE SCHEMA bronze; CREATE SCHEMA silver")
        conn.execute("""
            CREATE TABLE bronze.event_variants AS
            SELECT * FROM (VALUES
              ('a','1',1,'kite_websocket','kite_decoded_tick_json@1'),
              ('a','2',2,'kite_websocket','kite_decoded_tick_json@1'),
              ('a','3',3,'kite_live_option_stream','live-option-stream-snapshot@2'),
              ('b','4',4,'kite_websocket','kite_decoded_tick_json@1'),
              (NULL,'5',5,'another','other')
            ) t(capture_session_id,capture_event_id,ingest_sequence,source,payload_format);
            CREATE TABLE silver.market_observations AS
            SELECT capture_session_id,capture_event_id FROM bronze.event_variants
            WHERE payload_format='kite_decoded_tick_json@1'
        """)
        _stage(conn, tmp_path, "a")
    return tmp_path


def _db(root: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(root / "data.db"))


def _args(root: Path) -> list[str]:
    return ["--db-path", str(root / "data.db"), "--parquet-root", str(root / "pq")]


def _session(root: Path) -> list[str]:
    return [*_args(root), "--session-id", "a", "--journals-dir", str(root / "journals")]


def test_fixed_snapshot_survives_later_offload_and_restart(store: Path) -> None:
    root = store / "pq"
    with _db(store) as conn:
        ensure_event_variants_union_view(conn, parquet_root=root, cutover_session="a")
        conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id='a'")
        _stage(conn, store, "b")
        conn.execute("COPY bronze.event_variants TO ? (FORMAT PARQUET)", [str(root / "event_variants/orphan.parquet")])
    with _db(store) as conn:
        assert ensure_event_variants_union_view(conn, parquet_root=root) == ["a"]
        assert conn.execute("SELECT source FROM bronze.event_variants_unified ORDER BY ingest_sequence").fetchall() == [
            ("kite_websocket",),
            ("kite_websocket",),
            ("kite_live_option_stream",),
            ("kite_websocket",),
            ("another",),
        ]
        assert check_session_parity(conn, "a", root)["compaction_safe"]
        assert check_session_parity(conn, "b", root)["compaction_safe"]


def test_legacy_wildcard_and_hive_override(store: Path) -> None:
    root = store / "pq"
    with _db(store) as conn:
        glob = (root / "event_variants/**/*.parquet").as_posix().replace("'", "''")
        scan = f"read_parquet('{glob}', hive_partitioning=true)"
        conn.execute(f"CREATE OR REPLACE VIEW bronze.event_variants_unified AS SELECT * FROM {scan}")
        report = check_session_parity(conn, "a", root)
        assert report["parity_ok"] and report["duplicate_free"]
        assert not report["source_identity_preserved"] and not report["compaction_safe"]
        conn.execute(
            f"CREATE OR REPLACE VIEW bronze.event_variants_unified AS "
            f"SELECT * FROM bronze.event_variants UNION ALL BY NAME SELECT * FROM {scan}"
        )
        report = check_session_parity(conn, "a", root)
        assert report["parity_ok"] and not report["duplicate_free"] and not report["compaction_safe"]
    with pytest.raises(RuntimeError, match="unsafe compaction"):
        main([*_session(store), "--prune"])
    assert main([*_args(store), "--refresh-only"]) == 0
    with _db(store) as conn:
        assert check_session_parity(conn, "a", root)["compaction_safe"]
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (5,)


def test_prune_cutover_precedes_first_chunk_and_resumes(store: Path) -> None:
    assert main([*_session(store), "--prune", "--chunk-rows", "1", "--max-chunks", "1"]) == 0
    with _db(store) as conn:
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (4,)
        assert check_session_parity(conn, "a", store / "pq")["compaction_safe"]
        assert ensure_event_variants_union_view(conn, parquet_root=store / "pq") == ["a"]
    assert main([*_session(store), "--prune"]) == 0
    with _db(store) as conn:
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (2,)
        assert check_session_parity(conn, "a", store / "pq")["compaction_safe"]


@pytest.mark.parametrize("failure", ["missing", "corrupt", "duplicate", "wrong_count", "wrong_row"])
def test_reject_invalid_cutover_without_replacing_view(store: Path, failure: str) -> None:
    root = store / "pq"
    path = next(root.rglob("_offload_manifest.json"))
    file = path.with_name("part-0000.parquet")
    with _db(store) as conn:
        if failure == "missing":
            file.unlink()
        elif failure == "corrupt":
            file.write_bytes(b"x" * file.stat().st_size)
        elif failure == "duplicate":
            second = root / "event_variants/other/session_id=a/_offload_manifest.json"
            second.parent.mkdir(parents=True)
            second.write_bytes(path.read_bytes())
        elif failure == "wrong_count":
            data = json.loads(path.read_bytes())
            data["row_count"] += 1
            path.write_text(json.dumps(data))
        else:
            conn.execute("UPDATE bronze.event_variants SET source='changed' WHERE ingest_sequence=3")
        with pytest.raises(ValueError):
            ensure_event_variants_union_view(conn, parquet_root=root, cutover_session="a")
        assert conn.execute("SELECT count(*) FROM bronze.event_variants_unified").fetchone() == (5,)


def test_silver_duplicate_blocks_prune(store: Path) -> None:
    with _db(store) as conn:
        conn.execute("INSERT INTO silver.market_observations VALUES ('a','1')")
        report = check_session_parity(conn, "a", store / "pq")
        assert report["parity_ok"] and not report["compaction_safe"]
    with pytest.raises(RuntimeError, match="unsafe compaction"):
        main([*_session(store), "--prune"])


def test_pilot_519_ticks_two_snapshot_families(tmp_path: Path) -> None:
    root = tmp_path / "pq"
    with _db(tmp_path) as conn:
        conn.execute("""
            CREATE SCHEMA bronze;
            CREATE SCHEMA silver;
            CREATE TABLE bronze.event_variants AS
            SELECT 'pilot' capture_session_id, i::VARCHAR capture_event_id, i ingest_sequence,
                CASE WHEN i<533 THEN 'kite_websocket' ELSE 'kite_live_option_stream' END AS source,
                CASE WHEN i<519 THEN 'kite_decoded_tick_json@1'
                     WHEN i<533 THEN 'native-option-chain-snapshot@1'
                     ELSE 'live-option-stream-snapshot@2' END AS payload_format
            FROM range(547) t(i);
            CREATE TABLE silver.market_observations AS
            SELECT capture_session_id,capture_event_id FROM bronze.event_variants WHERE ingest_sequence<519
        """)
        _stage(conn, tmp_path, "pilot")
        glob = (root / "event_variants/**/*.parquet").as_posix().replace("'", "''")
        conn.execute(
            "CREATE OR REPLACE VIEW bronze.event_variants_unified AS SELECT * FROM bronze.event_variants "
            f"UNION ALL BY NAME SELECT * FROM read_parquet('{glob}',hive_partitioning=true)"
        )
        before = check_session_parity(conn, "pilot", root)
        ticks = before["bronze_unified"]
        assert isinstance(ticks, dict) and ticks["rows"] == 1038 and ticks["duplicate_rows"] == 519
        assert before["parity_ok"] and not before["compaction_safe"]
        for cutover in (None, "pilot"):
            ensure_event_variants_union_view(conn, parquet_root=root, cutover_session=cutover)
            assert check_session_parity(conn, "pilot", root)["compaction_safe"]
            assert conn.execute(
                "SELECT source, count(*) FROM bronze.event_variants_unified GROUP BY 1 ORDER BY 1"
            ).fetchall() == [("kite_live_option_stream", 14), ("kite_websocket", 533)]


def test_wrong_root_cannot_hide_pruned_session(store: Path) -> None:
    with _db(store) as conn:
        ensure_event_variants_union_view(conn, parquet_root=store / "pq", cutover_session="a")
        conn.execute("DELETE FROM bronze.event_variants WHERE capture_session_id='a'")
        with pytest.raises(ValueError, match="drop session"):
            ensure_event_variants_union_view(conn, parquet_root=store / "wrong")
        assert check_session_parity(conn, "a", store / "pq")["compaction_safe"]


def test_refresh_only_rejects_prune(store: Path) -> None:
    with pytest.raises(SystemExit) as error:
        main([*_args(store), "--refresh-only", "--prune"])
    assert error.value.code == 2

"""Chunked session-receipt preload keeps artifact hashing bounded and exact."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer

SESSION = "sess-a"
OTHER_SESSION = "sess-b"


@pytest.fixture
@pytest.fixture
def conn(monkeypatch: pytest.MonkeyPatch) -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect(":memory:")
    connection.execute("CREATE SCHEMA medallion_audit")
    connection.execute("CREATE TABLE medallion_audit.jobs (job_id VARCHAR, command_name VARCHAR, scope_ref VARCHAR)")
    connection.execute("CREATE TABLE medallion_audit.job_events (job_id VARCHAR, event_index BIGINT, state VARCHAR)")
    connection.execute(
        "CREATE TABLE ingest_batches (batch_key VARCHAR, batch_fingerprint VARCHAR, input_file_hash VARCHAR,"
        " input_events BIGINT, inserted_variants BIGINT, exact_retries BIGINT, conflict_variants BIGINT,"
        " last_sequence BIGINT, job_id VARCHAR, committed_at TIMESTAMP)"
    )
    connection.execute(
        "CREATE TABLE input_artifacts (artifact_hash VARCHAR, artifact_bytes BLOB, created_at TIMESTAMP,"
        " job_id VARCHAR)"
    )
    connection.execute("CREATE TABLE event_variants (first_batch_key VARCHAR)")
    monkeypatch.setattr(consumer_module, "qualified_bronze_name", lambda _conn, name: name)
    yield connection
    connection.close()


def _add_segment(
    conn: duckdb.DuckDBPyConnection,
    *,
    session: str,
    index: int,
    stored_bytes: bytes | None,
    declared_hash: str | None = None,
) -> tuple[str, str]:
    payload = f"segment-{session}-{index}".encode() * 50
    sha = declared_hash or hashlib.sha256(payload).hexdigest()
    batch_key = f"kite:{session}:segment-{index:06d}.jsonl:{sha}"
    job_id = f"job-{session}-{index}"
    conn.execute(
        "INSERT INTO ingest_batches VALUES (?, ?, ?, 1, 1, 0, 0, ?, ?, now())",
        [batch_key, "f" * 64, sha, index, job_id],
    )
    conn.execute("INSERT INTO medallion_audit.jobs VALUES (?, ?, ?)", [job_id, "cmd", "scope"])
    conn.execute("INSERT INTO medallion_audit.job_events VALUES (?, 0, 'SUCCEEDED')", [job_id])
    conn.execute("INSERT INTO event_variants VALUES (?)", [batch_key])
    if stored_bytes is not None:
        conn.execute("INSERT INTO input_artifacts VALUES (?, ?, now(), ?)", [sha, stored_bytes, job_id])
    return batch_key, sha


def _flatten(grouped: dict[str, list[tuple[Any, ...]]]) -> dict[str, tuple[Any, ...]]:
    return {rows[0][0]: rows[0] for rows in grouped.values()}


def test_digests_are_exact_across_multiple_chunks(
    conn: duckdb.DuckDBPyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(consumer_module, "_RECEIPT_ARTIFACT_HASH_CHUNK", 4)
    expected: dict[str, str] = {}
    for index in range(11):  # 3 chunks of 4, last partial
        payload = f"segment-{SESSION}-{index}".encode() * 50
        batch_key, sha = _add_segment(conn, session=SESSION, index=index, stored_bytes=payload)
        expected[batch_key] = sha

    rows = _flatten(MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id=SESSION))

    assert set(rows) == set(expected)
    assert {key: row[9] for key, row in rows.items()} == expected


def test_other_sessions_are_excluded(conn: duckdb.DuckDBPyConnection) -> None:
    _add_segment(conn, session=SESSION, index=0, stored_bytes=b"segment-sess-a-0" * 50)
    _add_segment(conn, session=OTHER_SESSION, index=0, stored_bytes=b"segment-sess-b-0" * 50)

    rows = _flatten(MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id=SESSION))

    assert all(key.startswith(f"kite:{SESSION}:") for key in rows)
    assert len(rows) == 1


def test_missing_artifact_yields_none_digest(conn: duckdb.DuckDBPyConnection) -> None:
    batch_key, _ = _add_segment(conn, session=SESSION, index=0, stored_bytes=None)

    rows = _flatten(MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id=SESSION))

    assert rows[batch_key][9] is None


def test_corrupted_artifact_digest_differs_from_declared_hash(conn: duckdb.DuckDBPyConnection) -> None:
    declared = hashlib.sha256(b"original").hexdigest()
    batch_key, sha = _add_segment(
        conn, session=SESSION, index=0, stored_bytes=b"tampered-bytes", declared_hash=declared
    )

    rows = _flatten(MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id=SESSION))

    assert rows[batch_key][9] == hashlib.sha256(b"tampered-bytes").hexdigest()
    assert rows[batch_key][9] != sha


def test_duplicate_input_hash_is_hashed_once_and_shared(conn: duckdb.DuckDBPyConnection) -> None:
    payload = b"shared" * 10
    sha = hashlib.sha256(payload).hexdigest()
    for index in range(3):
        key = f"kite:{SESSION}:segment-{index:06d}.jsonl:{sha}"
        conn.execute(
            "INSERT INTO ingest_batches VALUES (?, ?, ?, 1, 1, 0, 0, ?, ?, now())",
            [key, "f" * 64, sha, index, f"job-{index}"],
        )
    conn.execute("INSERT INTO input_artifacts VALUES (?, ?, now(), 'job-0')", [sha, payload])

    rows = _flatten(MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id=SESSION))

    assert {row[9] for row in rows.values()} == {sha}


def test_empty_session_returns_empty_dict(conn: duckdb.DuckDBPyConnection) -> None:
    assert MedallionCaptureConsumer._preload_session_segment_receipts(conn, session_id="nothing") == {}

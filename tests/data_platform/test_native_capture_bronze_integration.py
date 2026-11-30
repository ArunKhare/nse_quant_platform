"""Local integration: sealed session -> audited Bronze import -> exact replay retry."""

import hashlib
import json
from datetime import UTC, datetime

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import qualified_bronze_name
from nse_quant.data_platform.drain_capture import main
from nse_quant.data_platform.native_kite_capture import (
    RawFrameJournal,
    RawFrameJournalWorker,
    file_hash,
)


def test_audited_capture_segments_drain_without_duplicates(tmp_path):
    source = tmp_path / "session"
    journal = RawFrameJournal(source, "session-1", max_segment_records=1)
    conn = duckdb.connect(str(source / "audit.duckdb"))
    try:
        ledger = AuditLedger(conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_raw@1",
            actor_id="qa",
            scope_ref="fixture",
            code_revision="qa-commit",
            config_hash=hashlib.sha256(b"fixture").hexdigest(),
        )
        with ledger.execution(job):
            for payload in (b"first", b"second"):
                journal.append(
                    payload,
                    received_at=datetime(2026, 10, 30, tzinfo=UTC),
                    payload_format="kite_ws_binary_payload",
                )
            journal.close(clean=True, audit_job_id=job)
    finally:
        conn.close()
    before = file_hash(source / "audit.duckdb")
    target = tmp_path / "bronze.duckdb"
    arguments = [
        "--session-dir",
        str(source),
        "--bronze-db",
        str(target),
        "--manifest-root",
        str(tmp_path / "manifests"),
        "--execute",
        "--initialize",
        "--code-revision",
        "qa-commit",
    ]
    assert main(arguments) == 0
    assert main(arguments) == 0
    assert file_hash(source / "audit.duckdb") == before
    conn = duckdb.connect(str(target), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        row = conn.execute(f"SELECT count(*) FROM {variants}").fetchone()
        assert row is not None and row[0] == 2
        payloads = conn.execute(
            f"SELECT payload FROM {variants} ORDER BY ingest_sequence"
        ).fetchall()
        assert [bytes(item[0]) for item in payloads] == [b"first", b"second"]
    finally:
        conn.close()


def test_decoded_kite_intake_worker_drains_with_durable_acknowledgements(tmp_path):
    source = tmp_path / "decoded-session"
    journal = RawFrameJournal(source, "decoded-session-1")
    audit_conn = duckdb.connect(str(source / "audit.duckdb"))
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_decoded_ticks@1",
            actor_id="kite_stream",
            scope_ref="decoded-session",
            code_revision="qa-commit",
            config_hash=hashlib.sha256(b"decoded-ticks").hexdigest(),
        )
        ledger.transition(job, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=job)
        received_at = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)
        assert worker.submit_tick(
            {
                "instrument_token": 123,
                "last_price": 245.5,
                "exchange_timestamp": received_at,
            },
            received_at=received_at,
        )
        assert worker.submit_tick(
            {"instrument_token": 456, "last_price": 12.25},
            received_at=received_at,
        )
        assert worker.close(clean=True)
        ledger.transition(job, JobState.SUCCEEDED)
    finally:
        audit_conn.close()

    target = tmp_path / "medallion-bronze-fixture.duckdb"
    arguments = [
        "--session-dir",
        str(source),
        "--bronze-db",
        str(target),
        "--manifest-root",
        str(tmp_path / "decoded-manifests"),
        "--execute",
        "--initialize",
        "--code-revision",
        "qa-commit",
    ]
    assert main(arguments) == 0
    conn = duckdb.connect(str(target), read_only=True)
    try:
        variants = qualified_bronze_name(conn, "event_variants")
        rows = conn.execute(
            f"SELECT payload, payload_format, exchange_ts, envelope_json "
            f"FROM {variants} ORDER BY ingest_sequence"
        ).fetchall()
        assert len(rows) == 2
        first_payload = json.loads(bytes(rows[0][0]))
        second_payload = json.loads(bytes(rows[1][0]))
        first_envelope = json.loads(rows[0][3])
        second_envelope = json.loads(rows[1][3])
        assert first_payload["instrument_token"] == 123
        assert second_payload["instrument_token"] == 456
        assert rows[0][1] == "kite_decoded_tick_json@1"
        assert rows[0][2] == received_at
        assert first_envelope["instrument_ref"] == "123"
        assert rows[1][2] is None and second_envelope["instrument_ref"] == "456"
    finally:
        conn.close()

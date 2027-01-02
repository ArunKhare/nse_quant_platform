from __future__ import annotations

import json
import sys
import tarfile
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.json_codec import dumps_pretty, sha256_file, sha256_hex
from scripts.offloads import plan_bronze_lifecycle as planner


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("unsealed", "SKIP_OPEN_OR_UNSEALED"),
        ("missing_offload", "BLOCKED_NO_OFFLOAD_NO_BRONZE"),
        ("incomplete", "BLOCKED_INVALID_OFFLOAD"),
        ("corrupt_manifest", "BLOCKED_INVALID_OFFLOAD"),
        ("duplicate", "BLOCKED_AMBIGUOUS_OFFLOAD"),
        ("bad_parquet", "BLOCKED_INVALID_OFFLOAD"),
        ("prune", "READY_TO_PRUNE"),
        ("duplicate_ticks", "BLOCKED_VERIFY_SILVER_PARITY"),
        ("wrong_source", "BLOCKED_VERIFY_SILVER_PARITY"),
        ("unsafe_unlink", "BLOCKED_VERIFY_SILVER_PARITY"),
        ("not_pruned", "BLOCKED_PRUNE_STATUS"),
        ("missing_archive", "READY_TO_ARCHIVE"),
        ("bad_digest", "BLOCKED_INVALID_ARCHIVE"),
        ("wrong_members", "BLOCKED_INVALID_ARCHIVE"),
        ("wrong_session", "BLOCKED_INVALID_ARCHIVE"),
        ("deleted_with_files", "BLOCKED_ARCHIVE_STATE_MISMATCH"),
        ("retained", "ARCHIVED_SEGMENTS_RETAINED"),
        ("wrong_events", "BLOCKED_VERIFY_SILVER_PARITY"),
        ("no_view", "BLOCKED_VERIFY_SILVER_PARITY"),
        ("verified", "READY_TO_UNLINK_SEGMENTS"),
        ("done", "DONE"),
        ("parity_after_unlink", "BLOCKED_VERIFY_SILVER_PARITY"),
    ],
)
def test_lifecycle_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, expected: str) -> None:
    db = tmp_path / "test.duckdb"
    journal = tmp_path / "journals" / "demo"
    partition = tmp_path / "pq" / "event_variants" / "session_id=demo"
    archive = tmp_path / "archives" / "demo"
    for directory in (journal, partition, archive):
        directory.mkdir(parents=True)
    if case != "unsealed":
        (journal / "session_final.json").write_text("{}")
    segment = journal / "segment-000001.jsonl"
    segment.write_text("{}")
    parquet = partition / "part-0000.parquet"
    live = case in {"incomplete", "corrupt_manifest", "bad_parquet", "prune", "duplicate_ticks", "wrong_source"}
    with duckdb.connect(str(db)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE SCHEMA silver")
        conn.execute("CREATE TABLE bronze.event_variants (capture_session_id VARCHAR)")
        if live:
            conn.execute("INSERT INTO bronze.event_variants VALUES ('demo')")
        conn.execute("CREATE TABLE silver.market_observations (capture_session_id VARCHAR, capture_event_id VARCHAR)")
        conn.execute(
            "INSERT INTO silver.market_observations VALUES ('demo', ?)", ["other" if case == "wrong_events" else "e"]
        )
        conn.execute(
            "CREATE TABLE events AS SELECT 'demo' capture_session_id, 'e' capture_event_id, "
            "'kite_decoded_tick_json@1' payload_format, 'test' AS source"
        )
        conn.table("events").write_parquet(str(parquet))
        if case in {"duplicate_ticks", "unsafe_unlink"}:
            conn.execute(
                "CREATE VIEW bronze.event_variants_unified AS SELECT * FROM events UNION ALL SELECT * FROM events"
            )
        elif case == "wrong_source":
            conn.execute("CREATE VIEW bronze.event_variants_unified AS SELECT * REPLACE ('kite' AS source) FROM events")
        elif case != "no_view":
            conn.execute("CREATE VIEW bronze.event_variants_unified AS SELECT * FROM events")
    manifest = partition / "_offload_manifest.json"
    offload = {
        "session_id": "demo",
        "row_count": 1,
        "duckdb_pruned": not live and case != "not_pruned",
        "parquet_files": [{"name": parquet.name, "bytes": parquet.stat().st_size, "sha256": sha256_file(parquet)}],
    }
    if case == "incomplete":
        offload = {"session_id": "demo"}
    if case not in {"unsealed", "missing_offload"}:
        manifest.write_text("{" if case == "corrupt_manifest" else json.dumps(offload))
    if case == "duplicate":
        duplicate = partition.parent / "other" / partition.name
        duplicate.mkdir(parents=True)
        (duplicate / manifest.name).write_bytes(manifest.read_bytes())
    if case == "bad_parquet":
        parquet.write_bytes(b"x" * parquet.stat().st_size)
    if case != "missing_archive":
        tar_path = archive / "segments.tar.gz"
        member = "segment-000002.jsonl" if case == "wrong_members" else segment.name
        with tarfile.open(tar_path, "w:gz") as tf:
            tf.add(segment, arcname=member)
        archive_manifest = {
            "capture_session_id": "other" if case == "wrong_session" else "demo",
            "archive_sha256": "0" * 64 if case == "bad_digest" else sha256_file(tar_path),
            "archive_bytes": tar_path.stat().st_size,
            "members": [member],
            "file_count": 1,
            "segment_count": 1,
            "seal_count": 0,
            "originals_deleted": case in {"done", "deleted_with_files"},
        }
        if case in {"done", "parity_after_unlink"}:
            parity_report = {
                "session_id": "demo",
                "payload_format": "kite_decoded_tick_json@1",
                "parity_ok": True,
                "duplicate_free": True,
                "source_identity_preserved": True,
                "compaction_safe": True,
                "diff": {
                    "missing_in_silver_distinct_events": 0,
                    "extra_in_silver_distinct_events": 0,
                },
            }
            parity_evidence = {
                "session_id": "demo",
                "verified_at_utc": (
                    "2027-01-01T00:02:00+00:00"
                    if case == "parity_after_unlink"
                    else "2027-01-01T00:00:00+00:00"
                ),
                "report": parity_report,
            }
            archive_manifest.update(
                {
                    "deleted_file_count": 1,
                    "bronze_pruned_at_utc": "2027-01-01T00:00:30+00:00",
                    "last_unlink_at_utc": "2027-01-01T00:01:00+00:00",
                    "parity_evidence": parity_evidence,
                    "parity_evidence_sha256": sha256_hex(
                        dumps_pretty(parity_evidence, sort_keys=True, indent=2).encode("utf-8")
                    ),
                }
            )
        (archive / "archive_manifest.json").write_text(json.dumps(archive_manifest))
    if case in {"done", "parity_after_unlink"}:
        segment.unlink()
    argv = [
        "planner",
        "--db-path",
        str(db),
        "--journals-dir",
        str(journal.parent),
        "--parquet-root",
        str(tmp_path / "pq"),
        "--archive-root",
        str(archive.parent),
    ]
    if case not in {"bad_digest", "retained"}:
        argv.append("--allow-unlink-archived")
    monkeypatch.setattr(sys, "argv", argv)
    assert planner.main() == 0
    report = next((tmp_path / "lifecycle_plans").glob("*.json"))
    [row] = json.loads(report.read_bytes())["sessions"]
    assert row["action"] == expected, row
    assert row["reason"]
    if expected == "BLOCKED_INVALID_ARCHIVE":
        assert row["archived"] is False
    assert segment.exists() == (case not in {"done", "parity_after_unlink"})

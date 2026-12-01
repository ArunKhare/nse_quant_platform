from __future__ import annotations

from pathlib import Path

import duckdb

from scripts.migration.inventory_medallion_sources import build_inventory


def test_inventory_includes_audit_command_and_event_state_summary(tmp_path: Path) -> None:
    database = tmp_path / "audited.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute("CREATE SCHEMA medallion_audit")
        conn.execute(
            """
            CREATE TABLE medallion_audit.jobs (
                job_id VARCHAR,
                command_name VARCHAR,
                created_at TIMESTAMPTZ
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE medallion_audit.job_events (
                job_id VARCHAR,
                event_index BIGINT,
                state VARCHAR
            )
            """
        )
        conn.execute(
            "INSERT INTO medallion_audit.jobs VALUES "
            "('job-1', 'capture.kite_decoded_ticks@1', '2026-12-01T09:00:00+00:00'), "
            "('job-2', 'medallion.ingest_kite_segment@1', '2026-12-01T09:01:00+00:00')"
        )
        conn.execute(
            "INSERT INTO medallion_audit.job_events VALUES "
            "('job-1', 1, 'SUCCEEDED'), ('job-2', 1, 'RUNNING'), ('job-2', 2, 'SUCCEEDED')"
        )

    report = build_inventory(
        [
            (
                "audited_source",
                database,
                {
                    "owner": "capture_owner",
                    "writer": "capture_owner",
                    "readers": ["medallion_owner"],
                    "writer_lock_status": "NOT_HELD",
                },
            )
        ],
        [],
        ("audited_source",),
    )
    summary = report["databases_and_roots"][0]["audit_summary"]
    assert report["source_scope_complete"] is True
    assert summary["status"] == "INSPECTED"
    assert summary["job_count"] == 2
    assert summary["commands"] == [
        {
            "command": "capture.kite_decoded_ticks@1",
            "job_count": 1,
            "first_created_at": "2026-12-01 09:00:00+00:00",
            "last_created_at": "2026-12-01 09:00:00+00:00",
        },
        {
            "command": "medallion.ingest_kite_segment@1",
            "job_count": 1,
            "first_created_at": "2026-12-01 09:01:00+00:00",
            "last_created_at": "2026-12-01 09:01:00+00:00",
        },
    ]
    assert summary["event_states"] == [
        {"state": "RUNNING", "event_count": 1},
        {"state": "SUCCEEDED", "event_count": 2},
    ]

def test_default_inventory_scope_includes_all_retained_and_operational_source_families() -> None:
    from scripts.migration.inventory_medallion_sources import DEFAULT_REQUIRED

    assert {
        "kite_capture_journal",
        "immutable_market_state_snapshots",
        "captured_rv",
        "legacy_daily_rv_bronze",
        "legacy_daily_rv_observations_bronze",
        "legacy_underlying_iv_observations_bronze",
        "option_stream_historical_bronze",
        "native_iv30_bronze",
        "native_iv30_silver",
    }.issubset(set(DEFAULT_REQUIRED))

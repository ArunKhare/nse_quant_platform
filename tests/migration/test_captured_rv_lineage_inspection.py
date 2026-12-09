from __future__ import annotations

import json

import duckdb

from scripts.migration.inspect_captured_rv_lineage import inspect_captured_rv_lineage


def test_inspector_reports_captured_rv_job_and_field_shapes_without_import(tmp_path) -> None:
    owner = tmp_path / "medallion.duckdb"
    snapshots = tmp_path / "market_state"
    snapshots.mkdir()
    with duckdb.connect(str(owner)) as conn:
        conn.execute("CREATE SCHEMA medallion_audit")
        conn.execute(
            "CREATE TABLE medallion_audit.jobs ("
            "job_id VARCHAR,parent_job_id VARCHAR,command_name VARCHAR,actor_id VARCHAR,"
            "scope_ref VARCHAR,code_revision VARCHAR,config_hash VARCHAR,created_at TIMESTAMP)"
        )
        conn.execute(
            "CREATE TABLE medallion_audit.job_events ("
            "job_id VARCHAR,event_index INTEGER,state VARCHAR,recorded_at TIMESTAMP,"
            "reason_code VARCHAR)"
        )
        conn.execute(
            "INSERT INTO medallion_audit.jobs VALUES "
            "('job-1',NULL,'ingest.captured_rv_market_state_snapshot@1','owner',"
            "'snapshot-1','0123456789abcdef0123456789abcdef01234567','hash-1',CURRENT_TIMESTAMP)"
        )
        conn.execute(
            "INSERT INTO medallion_audit.job_events VALUES "
            "('job-1',0,'PLANNED',CURRENT_TIMESTAMP,NULL),"
            "('job-1',1,'SUCCEEDED',CURRENT_TIMESTAMP,NULL)"
        )
    (snapshots / "snapshot-1.json").write_text(
        json.dumps({
            "snapshot_id": "snapshot-1",
            "run_id": "run-1",
            "source_ts": "2026-12-08T10:00:00+05:30",
            "published_at": "2026-12-08T10:00:01+05:30",
            "complete": True,
            "decision_eligibility_asserted": False,
            "metrics": {"realized_volatility_30d": 0.18},
        }),
        encoding="utf-8",
    )

    report = inspect_captured_rv_lineage(owner, snapshots)

    assert report["audit_job_count"] == 1
    assert report["snapshot_file_count"] == 1
    assert report["rv_field_shapes"] == [
        {"path": "$.metrics.realized_volatility_30d", "value_type": "float", "snapshot_count": 1}
    ]
    assert report["import_authorized"] is False

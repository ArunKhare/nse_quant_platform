from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from nse_quant.data_platform.medallion_owner_run_report import (
    build_run_summary,
    write_run_summary,
)


def _summary(outcomes: list[dict[str, object]]) -> dict[str, object]:
    started = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    return build_run_summary(
        run_id="20261210T100000000000Z-ab12cd34",
        code_revision="revision",
        actor="test-owner",
        mode="once",
        started_at=started,
        finished_at=started + timedelta(seconds=12.3456),
        outcomes=outcomes,
    )


def test_run_summary_aggregates_nested_receipts_and_classifies_partial() -> None:
    summary = _summary(
        [
            {
                "status": "INGESTED",
                "session_id": "session-1",
                "record_count": 250,
                "receipts": [
                    {
                        "status": "PASS",
                        "receipt": {
                            "inserted_variants": 240,
                            "exact_retries": 0,
                            "conflict_variants": 0,
                        },
                    },
                    {
                        "receipt": {
                            "inserted_variants": 0,
                            "exact_retries": 10,
                            "conflict_variants": 0,
                        },
                    },
                ],
            },
            {
                "status": "BLOCKED",
                "family": "analytics_warmup",
                "reason": "governed calendar unavailable",
            },
        ]
    )

    assert summary["status"] == "PARTIAL"
    assert summary["duration_seconds"] == 12.346
    assert summary["outcome_count"] == 2
    assert summary["status_counts"] == {"BLOCKED": 1, "INGESTED": 1, "PASS": 1}
    assert summary["totals"] == {
        "inserted_variants": 240,
        "exact_retries": 10,
        "conflict_variants": 0,
        "records": 250,
        "sessions": 1,
        "segments": 2,
    }
    warnings = summary["warnings"]
    assert isinstance(warnings, list)
    assert warnings and isinstance(warnings[0], dict)
    assert warnings[0]["status"] == "BLOCKED"


def test_run_summary_marks_process_failure_and_interruption() -> None:
    started = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    failed = build_run_summary(
        run_id="failed-run",
        code_revision="revision",
        actor="owner",
        mode="once",
        started_at=started,
        finished_at=started + timedelta(seconds=1),
        terminal_status="FAILED",
        error_type="RuntimeError",
        error="database unavailable",
    )
    interrupted = build_run_summary(
        run_id="interrupted-run",
        code_revision="revision",
        actor="owner",
        mode="once",
        started_at=started,
        finished_at=started + timedelta(seconds=1),
        terminal_status="INTERRUPTED",
        error_type="KeyboardInterrupt",
        error="stopped",
    )

    assert failed["status"] == "FAILED"
    assert interrupted["status"] == "INTERRUPTED"


def test_run_summary_is_written_as_json_and_markdown_atomically(tmp_path: Path) -> None:
    summary = _summary([{"status": "NOOP"}])

    json_path, markdown_path = write_run_summary(tmp_path, summary)

    assert json_path.is_file()
    assert markdown_path.is_file()
    saved = json.loads(json_path.read_text(encoding="utf-8"))
    assert saved["run_id"] == summary["run_id"]
    assert saved["status"] == "SUCCESS"
    markdown = markdown_path.read_text(encoding="utf-8")
    assert "## Ingestion totals" in markdown
    assert "## Failures" in markdown
    assert "- None" in markdown
    assert not list(json_path.parent.glob("*.tmp"))

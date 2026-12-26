"""Durable, machine-readable summaries for Medallion owner invocations."""

from __future__ import annotations

import os
import tempfile
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from nse_quant.data_platform.json_codec import dumps_str

_FAILURE_STATUSES = {
    "FAILED",
    "INGESTION_FAILED",
    "REJECTED",
    "CAPTURE_INGESTION_FAILED",
    "INSTRUMENT_REGISTRY_FAILED",
    "SPOT_FEATURES_GOLD_FAILED",
    "MULTI_TIMEFRAME_GOLD_FAILED",
    "HAR_RV_GOLD_FAILED",
    "OPTION_STREAM_FAILED",
    "VRP_GOLD_FAILED",
    "DECISION_CONTEXT_FAILED",
    "GOLD_COVERAGE_FAILED",
    "DECISION_CONTEXT_OUTBOX_FAILED",
}
_WARNING_STATUSES = {
    "BLOCKED",
    "NOT_INGESTED",
    "EMPTY_SESSION",
    "COMMITTED_WITH_CONFLICTS",
    "SILVER_RETRY_PENDING",
    "CAPTURE_AUDIT_NOT_SUCCEEDED",
}


def _walk_status_records(value: Any):
    if isinstance(value, dict):
        if isinstance(value.get("status"), str):
            yield value
        for child in value.values():
            yield from _walk_status_records(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_status_records(child)


def _atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def build_run_summary(
    *,
    run_id: str,
    code_revision: str,
    actor: str,
    mode: str,
    started_at: datetime,
    finished_at: datetime,
    outcomes: list[dict[str, object]] | None = None,
    terminal_status: str | None = None,
    error_type: str | None = None,
    error: str | None = None,
) -> dict[str, object]:
    """Build a deterministic summary from the outcome records returned by the owner."""
    if started_at.tzinfo is None or finished_at.tzinfo is None:
        raise ValueError("Owner run timestamps must be timezone-aware")
    if finished_at < started_at:
        raise ValueError("Owner run finish timestamp precedes its start timestamp")

    records = outcomes or []
    status_counts: Counter[str] = Counter()
    failures: list[dict[str, str]] = []
    warnings: list[dict[str, str]] = []
    for record in _walk_status_records(records):
        status = str(record["status"]).upper()
        status_counts[status] += 1
        if status in _FAILURE_STATUSES or status.endswith("_FAILED"):
            failures.append(
                {
                    "status": status,
                    "family": str(record.get("family", "")),
                    "session_id": str(record.get("session_id", record.get("session", ""))),
                    "reason": str(record.get("reason", record.get("error", "")))[:1024],
                }
            )
        elif status in _WARNING_STATUSES or status.startswith("BLOCKED"):
            warnings.append(
                {
                    "status": status,
                    "family": str(record.get("family", "")),
                    "session_id": str(record.get("session_id", record.get("session", ""))),
                    "reason": str(record.get("reason", ""))[:1024],
                }
            )

    if terminal_status in {"INTERRUPTED", "FAILED"}:
        final_status = terminal_status
    elif failures:
        final_status = "FAILED" if not warnings and len(failures) == 1 and error_type else "PARTIAL"
    elif warnings:
        final_status = "PARTIAL"
    else:
        final_status = "SUCCESS"

    def sum_numeric(key: str) -> int:
        total = 0
        for record in _walk_dicts(records):
            value = record.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                total += value
        return total

    duration = (finished_at - started_at).total_seconds()
    session_count = sum(
        1
        for record in records
        if isinstance(record.get("session_id", record.get("session")), str)
    )
    segment_count = sum_numeric("segment_count")
    if segment_count == 0:
        segment_count = sum(
            len(receipts)
            for record in _walk_dicts(records)
            if isinstance(receipts := record.get("receipts"), list)
        )
    return {
        "schema_version": 1,
        "run_id": run_id,
        "status": final_status,
        "mode": mode,
        "actor": actor,
        "code_revision": code_revision,
        "started_at": started_at.astimezone(UTC).isoformat(),
        "finished_at": finished_at.astimezone(UTC).isoformat(),
        "duration_seconds": round(duration, 3),
        "outcome_count": len(records),
        "status_counts": dict(sorted(status_counts.items())),
        "totals": {
            "inserted_variants": sum_numeric("inserted_variants"),
            "exact_retries": sum_numeric("exact_retries"),
            "conflict_variants": sum_numeric("conflict_variants"),
            "records": sum_numeric("record_count"),
            "sessions": session_count,
            "segments": segment_count,
        },
        "failures": failures,
        "warnings": warnings,
        "error": (
            {"type": error_type, "message": error[:2048] if error else ""}
            if error_type or error
            else None
        ),
        "outcomes": records,
    }


def _walk_dicts(value: Any):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_dicts(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_dicts(child)


def render_run_summary_markdown(summary: dict[str, object]) -> str:
    """Render a compact operator-facing report from the canonical JSON summary."""
    totals = summary["totals"]
    assert isinstance(totals, dict)
    statuses = summary["status_counts"]
    assert isinstance(statuses, dict)
    lines = [
        "# Medallion owner run",
        "",
        f"- **Status:** {summary['status']}",
        f"- **Run ID:** `{summary['run_id']}`",
        f"- **Mode:** {summary['mode']}",
        f"- **Revision:** `{summary['code_revision']}`",
        f"- **Actor:** {summary['actor']}",
        f"- **Started:** {summary['started_at']}",
        f"- **Finished:** {summary['finished_at']}",
        f"- **Duration:** {summary['duration_seconds']} seconds",
        f"- **Top-level outcomes:** {summary['outcome_count']}",
        "",
        "## Ingestion totals",
        "",
        "| Metric | Count |",
        "|---|---:|",
        f"| Records | {totals['records']} |",
        f"| Sessions | {totals['sessions']} |",
        f"| Segments | {totals['segments']} |",
        f"| Inserted variants | {totals['inserted_variants']} |",
        f"| Exact retries | {totals['exact_retries']} |",
        f"| Conflicting variants | {totals['conflict_variants']} |",
        "",
        "## Outcome statuses",
        "",
    ]
    if statuses:
        lines.extend(f"- {status}: {count}" for status, count in sorted(statuses.items()))
    else:
        lines.append("- No outcome records")
    lines.extend(["", "## Failures", ""])
    failures = summary["failures"]
    assert isinstance(failures, list)
    if failures:
        lines.extend(
            f"- **{item['status']}** {item['family']} {item['session_id']}: {item['reason']}"
            for item in failures
        )
    else:
        lines.append("- None")
    lines.extend(["", "## Warnings", ""])
    warnings = summary["warnings"]
    assert isinstance(warnings, list)
    if warnings:
        lines.extend(
            f"- **{item['status']}** {item['family']} {item['session_id']}: {item['reason']}"
            for item in warnings
        )
    else:
        lines.append("- None")
    error = summary["error"]
    if isinstance(error, dict):
        lines.extend(["", "## Process error", "", f"- {error['type']}: {error['message']}"])
    lines.append("")
    return "\n".join(lines)


def write_run_summary(report_root: Path, summary: dict[str, object]) -> tuple[Path, Path]:
    """Atomically persist JSON and Markdown artifacts for one owner invocation."""
    run_id = str(summary["run_id"])
    if not run_id or Path(run_id).name != run_id or run_id in {".", ".."}:
        raise ValueError("Invalid owner run identifier")
    run_dir = report_root / run_id
    json_path = run_dir / "summary.json"
    markdown_path = run_dir / "summary.md"
    json_content = dumps_str(summary, sort_keys=True, indent_2=True, default=str) + "\n"
    markdown_content = render_run_summary_markdown(summary)
    _atomic_write(json_path, json_content)
    _atomic_write(markdown_path, markdown_content)
    return json_path, markdown_path


def new_run_id() -> str:
    """Return a sortable UTC timestamp plus a collision-resistant suffix."""
    return f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}-{uuid4().hex[:8]}"

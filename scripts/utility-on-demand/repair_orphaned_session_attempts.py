"""Safe, dry-run-by-default repair for orphaned RUNNING session attempt jobs.

Closes 2-event orphaned `medallion.ingest_kite_session@1` jobs (PLANNED -> RUNNING)
by appending event 3 as `(CANCELLED, 'INTERRUPTED')` with a monotonic `recorded_at`
timestamp, matching `AuditLedger._NEXT` and `AuditLedger.execution` contracts.

Does NOT modify `medallion.duckdb` unless `--apply` is explicitly supplied.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

COMMAND_NAME = "medallion.ingest_kite_session@1"
ALLOWED_EVENT_3 = ("CANCELLED", "INTERRUPTED")


@dataclass(frozen=True)
class OrphanCandidate:
    job_id: str
    parent_job_id: str | None
    created_at: datetime
    scope_ref: str
    event_count: int
    last_state: str | None
    last_reason_code: str | None
    last_recorded_at: datetime | None
    batch_count: int
    max_committed_at: datetime | None
    eligible: bool
    reason: str


def _aware(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return None


def find_candidates(conn: duckdb.DuckDBPyConnection) -> list[OrphanCandidate]:
    rows = conn.execute(
        """
        WITH job_stats AS (
            SELECT
                j.job_id,
                j.parent_job_id,
                j.created_at,
                j.scope_ref,
                count(e.event_index) AS evt_cnt,
                max(e.event_index) AS max_idx,
                arg_max(e.state, e.event_index) AS last_state,
                arg_max(e.reason_code, e.event_index) AS last_reason_code,
                max(e.recorded_at) AS last_recorded_at
            FROM medallion_audit.jobs AS j
            LEFT JOIN medallion_audit.job_events AS e
                ON e.job_id = j.job_id
            WHERE j.command_name = ?
            GROUP BY 1, 2, 3, 4
        ),
        batch_stats AS (
            SELECT
                b.job_id,
                count(*) AS batch_cnt,
                max(b.committed_at) AS max_committed_at
            FROM bronze.ingest_batches AS b
            GROUP BY 1
        )
        SELECT
            s.job_id,
            s.parent_job_id,
            s.created_at,
            s.scope_ref,
            s.evt_cnt,
            s.max_idx,
            s.last_state,
            s.last_reason_code,
            s.last_recorded_at,
            coalesce(bs.batch_cnt, 0) AS batch_cnt,
            bs.max_committed_at
        FROM job_stats AS s
        LEFT JOIN batch_stats AS bs
            ON bs.job_id = s.job_id
        WHERE s.evt_cnt != 3
           OR s.last_state != 'SUCCEEDED'
           OR s.last_reason_code IS NOT NULL
        ORDER BY s.created_at, s.job_id
        """,
        [COMMAND_NAME],
    ).fetchall()

    candidates: list[OrphanCandidate] = []
    for (
        job_id,
        parent_job_id,
        created_at,
        scope_ref,
        evt_cnt,
        max_idx,
        last_state,
        last_reason_code,
        last_recorded_at,
        batch_cnt,
        max_committed_at,
    ) in rows:
        evts = conn.execute(
            """
            SELECT event_index, state, recorded_at, reason_code
            FROM medallion_audit.job_events
            WHERE job_id = ?
            ORDER BY event_index
            """,
            [job_id],
        ).fetchall()

        history_ok = (
            evt_cnt == 2
            and max_idx == 2
            and len(evts) == 2
            and (evts[0][0], evts[0][1], evts[0][3]) == (1, "PLANNED", None)
            and (evts[1][0], evts[1][1], evts[1][3]) == (2, "RUNNING", None)
        )
        if not history_ok:
            reason = f"UNEXPECTED_HISTORY(evt_cnt={evt_cnt},last={last_state}/{last_reason_code})"
            eligible = False
        elif parent_job_id is not None:
            reason = "NON_NULL_PARENT_JOB_ID"
            eligible = False
        else:
            reason = "ELIGIBLE_2_EVENT_ORPHAN"
            eligible = True

        candidates.append(
            OrphanCandidate(
                job_id=str(job_id),
                parent_job_id=str(parent_job_id) if parent_job_id is not None else None,
                created_at=_aware(created_at) or datetime.now(UTC),
                scope_ref=str(scope_ref),
                event_count=int(evt_cnt),
                last_state=str(last_state) if last_state is not None else None,
                last_reason_code=str(last_reason_code) if last_reason_code is not None else None,
                last_recorded_at=_aware(last_recorded_at),
                batch_count=int(batch_cnt),
                max_committed_at=_aware(max_committed_at),
                eligible=eligible,
                reason=reason,
            )
        )
    return candidates


def _terminal_timestamp(cand: OrphanCandidate) -> datetime:
    now = datetime.now(UTC)
    floor = cand.last_recorded_at or cand.created_at
    if cand.max_committed_at is not None and cand.max_committed_at > floor:
        floor = cand.max_committed_at
    return max(now, floor + timedelta(milliseconds=1))


def main() -> int:
    parser = argparse.ArgumentParser(description="Dry-run or audited repair for orphaned RUNNING session attempt jobs.")
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/medallion/medallion.duckdb"),
    )
    parser.add_argument(
        "--report-file",
        type=Path,
        default=Path("reports/medallion/repair-orphaned-attempts.json"),
    )
    parser.add_argument(
        "--job-id",
        action="append",
        default=[],
        help="Restrict repair to specific job_id(s) (repeatable).",
    )
    parser.add_argument(
        "--allow-all-orphans",
        action="store_true",
        help="Required with --apply when no --job-id filter is given.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write `(3, 'CANCELLED', ..., 'INTERRUPTED')` rows to DuckDB.",
    )
    args = parser.parse_args()

    if args.apply and not args.job_id and not args.allow_all_orphans:
        print(
            "Refusing --apply without --job-id or --allow-all-orphans.",
            file=sys.stderr,
        )
        return 2

    read_conn = duckdb.connect(str(args.db_path), read_only=True)
    try:
        candidates = find_candidates(read_conn)
    finally:
        read_conn.close()

    selected_filter = set(args.job_id)
    targets = [c for c in candidates if c.eligible and (not selected_filter or c.job_id in selected_filter)]

    print(f"Found {len(candidates)} non-ideal {COMMAND_NAME} jobs; {len(targets)} eligible targets.")
    for c in candidates:
        marker = "TARGET" if c in targets else "SKIP  "
        print(
            f"  [{marker}] {c.job_id}  evts={c.event_count}  last={c.last_state}/{c.last_reason_code}  "
            f"batches={c.batch_count}  reason={c.reason}"
        )

    report: dict[str, Any] = {
        "db_path": str(args.db_path),
        "applied": bool(args.apply),
        "candidates": [
            {
                "job_id": c.job_id,
                "parent_job_id": c.parent_job_id,
                "event_count": c.event_count,
                "last_state": c.last_state,
                "last_reason_code": c.last_reason_code,
                "last_recorded_at": c.last_recorded_at.isoformat() if c.last_recorded_at else None,
                "batch_count": c.batch_count,
                "max_committed_at": c.max_committed_at.isoformat() if c.max_committed_at else None,
                "eligible": c.eligible,
                "reason": c.reason,
            }
            for c in candidates
        ],
        "repaired": [],
    }

    if args.apply and targets:
        write_conn = duckdb.connect(str(args.db_path), read_only=False)
        try:
            write_conn.execute("BEGIN TRANSACTION")
            try:
                for c in targets:
                    existing = write_conn.execute(
                        """
                        SELECT event_index, state, reason_code
                        FROM medallion_audit.job_events
                        WHERE job_id = ?
                        ORDER BY event_index
                        """,
                        [c.job_id],
                    ).fetchall()
                    if not (
                        len(existing) == 2
                        and (existing[0][0], existing[0][1], existing[0][2]) == (1, "PLANNED", None)
                        and (existing[1][0], existing[1][1], existing[1][2]) == (2, "RUNNING", None)
                    ):
                        raise RuntimeError(f"Concurrent or unexpected state for {c.job_id}: {existing}")

                    ts = _terminal_timestamp(c)
                    write_conn.execute(
                        "INSERT INTO medallion_audit.job_events VALUES (?, ?, ?, ?, ?)",
                        [c.job_id, 3, ALLOWED_EVENT_3[0], ts, ALLOWED_EVENT_3[1]],
                    )
                    report["repaired"].append(
                        {
                            "job_id": c.job_id,
                            "event_index": 3,
                            "state": ALLOWED_EVENT_3[0],
                            "reason_code": ALLOWED_EVENT_3[1],
                            "recorded_at": ts.isoformat(),
                        }
                    )
                write_conn.execute("COMMIT")
            except BaseException:
                write_conn.execute("ROLLBACK")
                raise
        finally:
            write_conn.close()

    args.report_file.parent.mkdir(parents=True, exist_ok=True)
    args.report_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Report written to {args.report_file} (repaired={len(report['repaired'])}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

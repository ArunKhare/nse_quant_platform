"""Read-only inventory of capture-journal, audit, Bronze, and native Silver states.

This tool does not mutate session journals or DuckDB databases. It is intended
for reconciliation planning before any operator-approved recovery action.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import duckdb


def _table_exists(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=? AND table_name=?",
            [schema, table],
        ).fetchone()
        is not None
    )


def _latest_job_state(conn: duckdb.DuckDBPyConnection, job_id: str | None) -> str:
    if not job_id or not _table_exists(conn, "medallion_audit", "job_events"):
        return "MISSING"
    row = conn.execute(
        """
        SELECT state FROM medallion_audit.job_events
        WHERE job_id=? ORDER BY event_index DESC LIMIT 1
        """,
        [job_id],
    ).fetchone()
    return str(row[0]) if row else "MISSING"


def _capture_audit_state(session_dir: Path, audit_job_id: str | None) -> str:
    path = session_dir / "audit.duckdb"
    if path.is_symlink() or not path.is_file():
        return "AUDIT_STORE_MISSING"
    if not audit_job_id:
        return "AUDIT_JOB_ID_MISSING"
    conn: duckdb.DuckDBPyConnection | None = None
    try:
        conn = duckdb.connect(str(path), read_only=True)
        row = conn.execute(
            """
            SELECT j.command_name, e.state
            FROM medallion_audit.jobs AS j
            JOIN medallion_audit.job_events AS e ON e.job_id=j.job_id
            WHERE j.job_id=?
            ORDER BY e.event_index DESC LIMIT 1
            """,
            [audit_job_id],
        ).fetchone()
        if row is None:
            return "AUDIT_JOB_MISSING"
        if row[0] not in {
            "capture.kite_raw@1",
            "capture.kite_decoded_ticks@1",
            "capture.kite_source_observations@1",
        }:
            return "AUDIT_COMMAND_INVALID"
        return str(row[1])
    except duckdb.Error:
        return "AUDIT_READ_FAILED"
    finally:
        if conn is not None:
            conn.close()


def _medallion_state(conn: duckdb.DuckDBPyConnection | None, session_id: str) -> dict[str, Any]:
    if conn is None:
        return {"ingestion_receipt": False, "ingestion_parent_state": "MEDALLION_DB_MISSING"}
    receipt = None
    if _table_exists(conn, "medallion_audit", "capture_session_receipts"):
        receipt = conn.execute(
            """
            SELECT ingestion_job_id FROM medallion_audit.capture_session_receipts
            WHERE capture_session_id=?
            """,
            [session_id],
        ).fetchone()
    parent_id = str(receipt[0]) if receipt else None
    silver_receipt = False
    if _table_exists(conn, "silver", "native_option_chain_session_receipts"):
        silver_receipt = conn.execute(
            """
            SELECT 1 FROM silver.native_option_chain_session_receipts
            WHERE capture_session_id=?
            """,
            [session_id],
        ).fetchone() is not None

    segment_attempt_states: dict[str, int] = {}
    if _table_exists(conn, "bronze", "ingest_batches") and _table_exists(conn, "medallion_audit", "jobs"):
        rows = conn.execute(
            """
            SELECT COALESCE(parent_events.state, 'MISSING') AS parent_state, count(*)
            FROM bronze.ingest_batches AS b
            JOIN medallion_audit.jobs AS child ON child.job_id=b.job_id
            LEFT JOIN LATERAL (
                SELECT e.state
                FROM medallion_audit.job_events AS e
                WHERE e.job_id=child.parent_job_id
                ORDER BY e.event_index DESC LIMIT 1
            ) AS parent_events ON TRUE
            WHERE starts_with(b.batch_key, ?)
            GROUP BY 1
            """,
            [f"kite:{session_id}:"],
        ).fetchall()
        segment_attempt_states = {str(state): int(count) for state, count in rows}

    return {
        "ingestion_receipt": receipt is not None,
        "ingestion_job_id": parent_id,
        "ingestion_parent_state": _latest_job_state(conn, parent_id),
        "native_silver_receipt": silver_receipt,
        "segment_parent_attempt_states": segment_attempt_states,
    }


def inspect(journal_root: Path, medallion_db: Path) -> dict[str, Any]:
    if journal_root.is_symlink():
        raise ValueError("Capture journal root must not be a symlink")
    if not journal_root.is_dir():
        raise ValueError(f"Capture journal root does not exist: {journal_root}")
    if medallion_db.is_symlink():
        raise ValueError("Medallion database must not be a symlink")

    medallion: duckdb.DuckDBPyConnection | None = None
    if medallion_db.is_file():
        medallion = duckdb.connect(str(medallion_db), read_only=True)
    try:
        sessions: list[dict[str, Any]] = []
        for session_dir in sorted(journal_root.iterdir()):
            if session_dir.is_symlink() or not session_dir.is_dir():
                continue
            final_path = session_dir / "session_final.json"
            segments = [
                p for p in session_dir.iterdir()
                if p.is_file() and not p.is_symlink() and p.name.startswith("segment-") and p.suffix == ".jsonl"
            ]
            sealed_count = sum((session_dir / f"{p.name}.seal.json").is_file() for p in segments)
            acknowledgements = [
                p for p in session_dir.iterdir()
                if p.is_file() and not p.is_symlink() and p.name.startswith("ack-") and p.suffix == ".json"
            ]
            item: dict[str, Any] = {
                "session_directory": session_dir.name,
                "segment_files": len(segments),
                "sealed_segments": sealed_count,
                "acknowledgements": len(acknowledgements),
                "segment_bytes": sum(p.stat().st_size for p in segments),
            }
            if not final_path.is_file() or final_path.is_symlink():
                item["journal_state"] = "OPEN_NO_SESSION_FINAL"
                item["capture_audit_state"] = "NOT_CHECKED"
                item["medallion"] = _medallion_state(medallion, session_dir.name)
                sessions.append(item)
                continue
            try:
                final = json.loads(final_path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                item["journal_state"] = "SESSION_FINAL_INVALID"
                item["final_error"] = type(exc).__name__
                sessions.append(item)
                continue
            session_id = final.get("capture_session_id")
            item["capture_session_id"] = session_id
            item["final_status"] = final.get("status")
            item["journal_state"] = (
                "CLOSED" if final.get("status") == "CLOSED" else "FINAL_NOT_CLOSED"
            )
            item["capture_audit_job_id"] = final.get("audit_job_id")
            item["capture_audit_state"] = _capture_audit_state(
                session_dir,
                final.get("audit_job_id") if isinstance(final.get("audit_job_id"), str) else None,
            )
            if isinstance(session_id, str) and session_id == session_dir.name:
                item["medallion"] = _medallion_state(medallion, session_id)
            else:
                item["medallion"] = {"state": "SESSION_ID_DIRECTORY_MISMATCH"}
            sessions.append(item)
        counts: dict[str, int] = {}
        for item in sessions:
            key = f"{item.get('journal_state')}|{item.get('capture_audit_state')}"
            counts[key] = counts.get(key, 0) + 1
        return {
            "report_version": "capture-session-state-inventory@1",
            "read_only": True,
            "journal_root": str(journal_root.resolve()),
            "medallion_db": str(medallion_db.resolve()),
            "session_count": len(sessions),
            "state_counts": counts,
            "sessions": sessions,
        }
    finally:
        if medallion is not None:
            medallion.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal-root", type=Path, required=True)
    parser.add_argument("--medallion-db", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = inspect(args.journal_root, args.medallion_db)
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

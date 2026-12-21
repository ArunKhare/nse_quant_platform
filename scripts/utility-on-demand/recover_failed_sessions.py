from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

_RECORD_ID_RE = re.compile(r"^(.*?)(\d+)$")


def _parse_record_num(record_id: str) -> tuple[str, int, int]:
    m = _RECORD_ID_RE.match(record_id)
    if not m:
        raise ValueError(f"Unrecognized record_id format: {record_id}")
    return m.group(1), int(m.group(2)), len(m.group(2))


def reconcile_acknowledgements(
    session_dir: Path,
    verified_seg_names: set[str],
    total_records: int,
    *,
    apply: bool,
) -> tuple[int, int, int]:
    """Return (kept_acks, quarantined_acks, trimmed_acks)."""
    ack_files = sorted(session_dir.glob("ack-*.json"))
    kept = 0
    quarantined = 0
    trimmed = 0
    q_dir = session_dir / "quarantine"

    for ack_path in ack_files:
        ack = json.loads(ack_path.read_bytes())
        first_id = str(ack["first_record_id"])
        last_id = str(ack["last_record_id"])
        prefix, first_num, width = _parse_record_num(first_id)
        _, last_num, _ = _parse_record_num(last_id)

        if first_num > total_records:
            quarantined += 1
            if apply:
                q_dir.mkdir(exist_ok=True)
                shutil.move(str(ack_path), str(q_dir / ack_path.name))
            continue

        if last_num > total_records:
            trimmed += 1
            kept += 1
            if apply:
                q_dir.mkdir(exist_ok=True)
                bak = q_dir / f"{ack_path.name}.orig"
                if not bak.exists():
                    shutil.copy2(ack_path, bak)

                keep_count = total_records - first_num + 1
                ack["record_count"] = keep_count
                ack["last_record_id"] = f"{prefix}{total_records:0{width}d}"

                for k, v in list(ack.items()):
                    if isinstance(v, list) and v and all(isinstance(x, str) and len(x) == 64 for x in v):
                        ack[k] = v[:keep_count]
                    elif isinstance(v, list) and v and all(isinstance(x, str) and x.endswith(".jsonl") for x in v):
                        ack[k] = [s for s in v if s in verified_seg_names]

                ack_path.write_text(json.dumps(ack, indent=2), encoding="utf-8")
            continue

        kept += 1

    return kept, quarantined, trimmed


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


def extract_seal_expectations(seal_data: dict[str, Any]) -> tuple[str | None, int | None, int | None]:
    expected_sha = next(
        (
            str(seal_data[k]).lower()
            for k in ("sha256", "segment_sha256", "file_sha256", "content_sha256", "payload_sha256", "digest")
            if seal_data.get(k)
        ),
        None,
    )
    expected_bytes = next(
        (
            int(seal_data[k])
            for k in ("bytes", "byte_size", "size_bytes", "file_size", "segment_bytes")
            if seal_data.get(k) is not None
        ),
        None,
    )
    expected_records = next(
        (
            int(seal_data[k])
            for k in ("records", "record_count", "line_count", "event_count")
            if seal_data.get(k) is not None
        ),
        None,
    )
    return expected_sha, expected_bytes, expected_records


def update_session_audit_db(session_dir: Path, audit_job_id: str, closed_at_iso: str | None) -> str:
    """Update audit_job_id in <session_dir>/audit.duckdb to end in SUCCEEDED."""
    audit_db = session_dir / "audit.duckdb"
    if not audit_db.is_file():
        return "MISSING_AUDIT_DB"

    backup_db = session_dir / "audit.failed.bak.duckdb"
    if not backup_db.exists():
        shutil.copy2(audit_db, backup_db)

    conn = duckdb.connect(str(audit_db))
    try:
        rows = conn.execute(
            """
            SELECT event_index, state, recorded_at, reason_code
            FROM medallion_audit.job_events
            WHERE job_id = ?
            ORDER BY event_index
            """,
            [audit_job_id],
        ).fetchall()

        if not rows:
            return "JOB_NOT_FOUND_IN_AUDIT_DB"

        states = [r[1] for r in rows]
        if states == ["PLANNED", "RUNNING", "SUCCEEDED"]:
            return "ALREADY_SUCCEEDED"

        if len(rows) == 3 and states[:2] == ["PLANNED", "RUNNING"]:
            conn.execute(
                """
                UPDATE medallion_audit.job_events
                SET state = 'SUCCEEDED', reason_code = NULL
                WHERE job_id = ? AND event_index = 3
                """,
                [audit_job_id],
            )
            conn.execute("CHECKPOINT")
            return f"UPDATED_3RD_EVENT:{states[2]}->SUCCEEDED"

        if len(rows) == 2 and states == ["PLANNED", "RUNNING"]:
            t_end = datetime.fromisoformat(closed_at_iso.replace("Z", "+00:00")) if closed_at_iso else datetime.now(UTC)
            if t_end.tzinfo is None:
                t_end = t_end.replace(tzinfo=UTC)
            conn.execute(
                """
                INSERT INTO medallion_audit.job_events (job_id, event_index, state, recorded_at, reason_code)
                VALUES (?, 3, 'SUCCEEDED', ?, NULL)
                """,
                [audit_job_id, t_end],
            )
            conn.execute("CHECKPOINT")
            return "APPENDED_SUCCEEDED"

        return f"UNEXPECTED_STATES:{states}"
    finally:
        conn.close()


def verify_and_recover(
    journals_dir: Path,
    report_dir: Path,
    *,
    apply: bool = False,
    register_audit: bool = False,
    target_sessions: set[str] | None = None,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    results: list[dict[str, Any]] = []
    totals = {
        "sessions_scanned": 0,
        "sessions_verified": 0,
        "sessions_recovered": 0,
        "sessions_rejected": 0,
        "sealed_segments_verified": 0,
        "tail_segments_quarantined": 0,
        "records_verified": 0,
        "bytes_verified": 0,
    }

    for session_dir in sorted(p for p in journals_dir.iterdir() if p.is_dir()):
        if target_sessions and session_dir.name not in target_sessions:
            continue
        final_path = session_dir / "session_final.json"
        if not final_path.is_file():
            continue

        final_data = json.loads(final_path.read_bytes())
        is_prev_recovered = (session_dir / "session_final.failed.bak.json").is_file()
        if final_data.get("status") != "FAILED" and not (target_sessions and is_prev_recovered):
            continue

        all_segments = sorted(session_dir.glob("segment-*.jsonl"))
        non_empty_segments = [s for s in all_segments if s.stat().st_size > 0]
        if not non_empty_segments:
            continue

        totals["sessions_scanned"] += 1
        disk_seals = {p.name for p in session_dir.glob("segment-*.jsonl.seal.json")}
        listed_seals = list(final_data.get("seals") or [])
        candidate_seals = sorted(set(listed_seals) | disk_seals)

        verified_seals: list[str] = []
        corrupt_errors: list[str] = []
        session_bytes = 0
        session_records = 0
        has_seal_record_counts = True

        for seal_name in candidate_seals:
            seal_path = session_dir / seal_name
            seg_name = seal_name.removesuffix(".seal.json")
            seg_path = session_dir / seg_name

            if not seal_path.is_file() or not seg_path.is_file():
                corrupt_errors.append(f"Missing pair for {seal_name}")
                continue

            seg_size = seg_path.stat().st_size
            if seg_size == 0:
                corrupt_errors.append(f"Empty sealed segment {seg_name}")
                continue

            try:
                seal_data = json.loads(seal_path.read_bytes())
            except Exception as exc:
                corrupt_errors.append(f"Unreadable seal {seal_name}: {exc}")
                continue

            exp_sha, exp_bytes, exp_recs = extract_seal_expectations(seal_data)
            if exp_bytes is not None and seg_size != exp_bytes:
                corrupt_errors.append(f"{seg_name}: size {seg_size} != expected {exp_bytes}")
                continue
            if exp_sha is not None:
                actual_sha = sha256_file(seg_path)
                if actual_sha != exp_sha:
                    corrupt_errors.append(f"{seg_name}: sha256 mismatch")
                    continue

            verified_seals.append(seal_name)
            session_bytes += seg_size
            if exp_recs is not None:
                session_records += exp_recs
            else:
                has_seal_record_counts = False

        verified_seg_names = {s.removesuffix(".seal.json") for s in verified_seals}
        unsealed_tails = [s for s in all_segments if s.name not in verified_seg_names]

        if corrupt_errors or not verified_seals:
            totals["sessions_rejected"] += 1
            results.append(
                {
                    "session_id": session_dir.name,
                    "status": "REJECTED",
                    "errors": corrupt_errors or ["No verified sealed segments"],
                }
            )
            continue

        totals["sessions_verified"] += 1
        totals["sealed_segments_verified"] += len(verified_seals)
        totals["tail_segments_quarantined"] += len(unsealed_tails)
        final_records = session_records if has_seal_record_counts else int(final_data.get("records") or 0)
        totals["records_verified"] += final_records
        totals["bytes_verified"] += session_bytes

        audit_status = "SKIPPED"
        if apply:
            if unsealed_tails:
                q_dir = session_dir / "quarantine"
                q_dir.mkdir(exist_ok=True)
                for tail in unsealed_tails:
                    shutil.move(str(tail), str(q_dir / tail.name))

            backup_path = session_dir / "session_final.failed.bak.json"
            if not backup_path.exists():
                shutil.copy2(final_path, backup_path)

            kept_acks, quarantined_acks, trimmed_acks = reconcile_acknowledgements(
                session_dir, verified_seg_names, final_records, apply=True
            )

            updated_final = dict(final_data)
            updated_final["status"] = "CLOSED"
            updated_final["seals"] = verified_seals
            updated_final["records"] = final_records
            updated_final["acknowledgement_count"] = kept_acks
            final_path.write_text(json.dumps(updated_final, indent=2), encoding="utf-8")

            if register_audit and final_data.get("audit_job_id"):
                audit_status = update_session_audit_db(
                    session_dir,
                    str(final_data["audit_job_id"]),
                    final_data.get("closed_at"),
                )

            totals["sessions_recovered"] += 1

        results.append(
            {
                "session_id": session_dir.name,
                "closed_at": final_data.get("closed_at"),
                "audit_job_id": final_data.get("audit_job_id"),
                "status": "RECOVERED" if apply else "VERIFIED_READY",
                "verified_seals": len(verified_seals),
                "quarantined_tails": [t.name for t in unsealed_tails],
                "records": final_records,
                "size_mb": round(session_bytes / (1024 * 1024), 2),
                "audit_status": audit_status,
            }
        )

    report = {
        "timestamp": now.isoformat(),
        "mode": "APPLY" if apply else "DRY_RUN",
        "register_audit": register_audit,
        "totals": {
            **totals,
            "gb_verified": round(totals["bytes_verified"] / (1024**3), 2),
        },
        "sessions": results,
    }

    report_dir.mkdir(parents=True, exist_ok=True)
    report_path = report_dir / f"failed-session-recovery-{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    report["report_path"] = str(report_path)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify and recover sealed segments from FAILED capture sessions.")
    parser.add_argument("--journals-dir", type=Path, default=Path("data/medallion/bronze/journals"))
    parser.add_argument("--report-dir", type=Path, default=Path("reports/medallion/recovery"))
    parser.add_argument("--session", action="append", help="Specific session_id to process (repeatable).")
    parser.add_argument("--apply", action="store_true", help="Mutate session_final.json and quarantine tails.")
    parser.add_argument(
        "--register-audit",
        action="store_true",
        help="Also update audit_job_id to SUCCEEDED in <session_dir>/audit.duckdb.",
    )
    args = parser.parse_args()

    report = verify_and_recover(
        args.journals_dir,
        args.report_dir,
        apply=args.apply,
        register_audit=args.register_audit,
        target_sessions=set(args.session) if args.session else None,
    )
    t = report["totals"]
    print(f"=== Failed Session Recovery ({report['mode']}) ===")
    print(
        f"Scanned / Verified / Rejected : {t['sessions_scanned']} / {t['sessions_verified']} / {t['sessions_rejected']}"
    )
    print(
        f"Sealed segments verified      \
            : {t['sealed_segments_verified']} ({t['records_verified']:,} records, {t['gb_verified']} GB)"
    )
    print(f"Unsealed tails quarantined    : {t['tail_segments_quarantined']}")
    for s in report["sessions"]:
        print(
            f"  {s['session_id']:48s}  {s['status']:14s}  "
            f"seals={s.get('verified_seals', 0):4d}  tails={len(s.get('quarantined_tails', []))}  "
            f"audit={s.get('audit_status', '-')}"
        )
    print(f"Report written to             : {report['report_path']}")


if __name__ == "__main__":
    main()

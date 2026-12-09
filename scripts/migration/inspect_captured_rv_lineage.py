"""Read-only lineage inspection for captured-RV market-state snapshot jobs."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

import duckdb

COMMAND = "ingest.captured_rv_market_state_snapshot@1"
MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024
_RV_KEY = re.compile(r"(?:^|_)(?:rv|realized_vol|realized_volatility)(?:_|$)", re.IGNORECASE)


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _rv_fields(value: Any, prefix: str = "$") -> list[dict[str, str]]:
    found: list[dict[str, str]] = []
    if isinstance(value, dict):
        for key, child in value.items():
            path = f"{prefix}.{key}"
            if _RV_KEY.search(str(key)):
                found.append({"path": path, "value_type": type(child).__name__})
            found.extend(_rv_fields(child, path))
    elif isinstance(value, list):
        for index, child in enumerate(value[:100]):
            found.extend(_rv_fields(child, f"{prefix}[{index}]"))
    return found


def inspect_captured_rv_lineage(owner_db: Path, snapshot_root: Path) -> dict[str, Any]:
    """Inspect audit jobs and snapshot field shapes without mutating either source."""
    if owner_db.is_symlink() or not owner_db.is_file():
        raise ValueError("CAPTURED_RV_OWNER_DATABASE_MISSING_OR_UNSAFE")
    if snapshot_root.is_symlink() or not snapshot_root.is_dir():
        raise ValueError("CAPTURED_RV_SNAPSHOT_ROOT_MISSING_OR_UNSAFE")

    with duckdb.connect(str(owner_db.resolve()), read_only=True) as conn:
        tables = {
            (str(row[0]), str(row[1]))
            for row in conn.execute(
                "SELECT table_schema,table_name FROM information_schema.tables "
                "WHERE table_catalog=current_database()"
            ).fetchall()
        }
        if not {("medallion_audit", "jobs"), ("medallion_audit", "job_events")}.issubset(tables):
            raise ValueError("CAPTURED_RV_AUDIT_SCHEMA_MISSING")
        jobs = conn.execute(
            """SELECT job_id,parent_job_id,actor_id,scope_ref,code_revision,
                      config_hash,created_at
               FROM medallion_audit.jobs
               WHERE command_name=? ORDER BY created_at,job_id""",
            [COMMAND],
        ).fetchall()
        job_ids = [str(row[0]) for row in jobs]
        states: dict[str, list[dict[str, str]]] = {job_id: [] for job_id in job_ids}
        if job_ids:
            events = conn.execute(
                """SELECT job_id,state,recorded_at,reason_code
                   FROM medallion_audit.job_events
                   WHERE job_id IN (SELECT unnest(?))
                   ORDER BY job_id,event_index""",
                [job_ids],
            ).fetchall()
            for job_id, state, recorded_at, reason_code in events:
                states[str(job_id)].append(
                    {
                        "state": str(state),
                        "recorded_at": str(recorded_at),
                        "reason_code": str(reason_code) if reason_code is not None else "",
                    }
                )

    snapshots: list[dict[str, Any]] = []
    field_counts: Counter[tuple[str, str]] = Counter()
    unstable: list[str] = []
    malformed: list[str] = []
    for path in sorted(snapshot_root.rglob("*.json")):
        if path.is_symlink():
            raise ValueError(f"CAPTURED_RV_SNAPSHOT_SYMLINK:{path}")
        stat_before = path.stat()
        if stat_before.st_size > MAX_SNAPSHOT_BYTES:
            snapshots.append(
                {"relative_path": path.relative_to(snapshot_root).as_posix(), "status": "OVERSIZED"}
            )
            continue
        source_sha = _sha_file(path)
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            malformed.append(path.relative_to(snapshot_root).as_posix())
            continue
        stat_after = path.stat()
        source_sha_after = _sha_file(path)
        if (
            (stat_before.st_size, stat_before.st_mtime_ns)
            != (stat_after.st_size, stat_after.st_mtime_ns)
            or source_sha != source_sha_after
        ):
            unstable.append(path.relative_to(snapshot_root).as_posix())
        fields = _rv_fields(document)
        for item in fields:
            field_counts[(item["path"], item["value_type"])] += 1
        snapshots.append(
            {
                "relative_path": path.relative_to(snapshot_root).as_posix(),
                "size_bytes": stat_before.st_size,
                "sha256": source_sha,
                "snapshot_id": document.get("snapshot_id") if isinstance(document, dict) else None,
                "run_id": document.get("run_id") if isinstance(document, dict) else None,
                "source_ts": document.get("source_ts") if isinstance(document, dict) else None,
                "published_at": (
                    document.get("published_at") if isinstance(document, dict) else None
                ),
                "complete": document.get("complete") if isinstance(document, dict) else None,
                "decision_eligibility_asserted": (
                    document.get("decision_eligibility_asserted")
                    if isinstance(document, dict)
                    else None
                ),
                "rv_fields": fields,
                "status": "INSPECTED",
            }
        )

    job_documents = [
        {
            "job_id": str(row[0]),
            "parent_job_id": str(row[1]) if row[1] is not None else None,
            "actor_id": str(row[2]),
            "scope_ref": str(row[3]),
            "code_revision": str(row[4]),
            "config_hash": str(row[5]),
            "created_at": str(row[6]),
            "events": states[str(row[0])],
        }
        for row in jobs
    ]
    report: dict[str, Any] = {
        "schema_version": "captured-rv-lineage-inspection@1",
        "command": COMMAND,
        "owner_database": str(owner_db.resolve()),
        "snapshot_root": str(snapshot_root.resolve()),
        "audit_job_count": len(job_documents),
        "jobs": job_documents,
        "snapshot_file_count": len(snapshots) + len(malformed),
        "snapshots": snapshots,
        "rv_field_shapes": [
            {"path": path, "value_type": value_type, "snapshot_count": count}
            for (path, value_type), count in sorted(field_counts.items())
        ],
        "malformed_snapshots": malformed,
        "unstable_snapshots": unstable,
        "status": "INSPECTED" if not malformed and not unstable else "INCOMPLETE",
        "import_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--snapshot-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    output = args.output.expanduser()
    if output.is_symlink() or output.resolve() in {args.owner_db.expanduser().resolve()}:
        parser.error("Output must be a separate non-symlink file")
    report = inspect_captured_rv_lineage(
        args.owner_db.expanduser(), args.snapshot_root.expanduser()
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output)
    summary_keys = (
        "status",
        "audit_job_count",
        "snapshot_file_count",
        "rv_field_shapes",
        "malformed_snapshots",
        "unstable_snapshots",
        "import_authorized",
    )
    print(json.dumps({key: report[key] for key in summary_keys}, sort_keys=True))
    return 0 if report["status"] == "INSPECTED" else 2


if __name__ == "__main__":
    raise SystemExit(main())

import sys
from pathlib import Path

import duckdb

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data\medallion\bronze\journals")
print("session_id\tjob_id\tlatest_state")
orphans = 0
for d in sorted(p for p in root.iterdir() if p.is_dir() and not p.is_symlink()):
    audit = d / "audit.duckdb"
    if not audit.is_file():
        orphans += 1
        print(f"{d.name}\t-\tNO_AUDIT_DB")
        continue
    try:
        conn = duckdb.connect(str(audit), read_only=True)
        rows = conn.execute("""
            SELECT j.job_id, e.state FROM medallion_audit.jobs j
            JOIN medallion_audit.job_events e ON e.job_id = j.job_id
            QUALIFY row_number() OVER (PARTITION BY j.job_id ORDER BY e.event_index DESC) = 1
        """).fetchall()
        conn.close()
    except Exception as exc:
        orphans += 1
        print(f"{d.name}\t-\tUNREADABLE:{type(exc).__name__}")
        continue
    if not rows:
        orphans += 1
        print(f"{d.name}\t-\tNO_JOBS")
        continue
    for job_id, state in rows:
        if state != "SUCCEEDED":
            orphans += 1
            print(f"{d.name}\t{job_id}\t{state}")
print(f"orphan rows: {orphans}")

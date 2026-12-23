import inspect

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState

conn = duckdb.connect("data/medallion/medallion.duckdb")
ledger = AuditLedger(conn)
params = inspect.signature(ledger.transition).parameters
print("transition signature:", inspect.signature(ledger.transition))


def close_transition(job_id, state, note):
    for key in ("reason", "message", "error", "notes", "details"):
        if key in params:
            return ledger.transition(job_id, state, **{key: note})
    return ledger.transition(job_id, state)


orphans = conn.execute("""
    WITH latest AS (
        SELECT job_id, state,
               row_number() OVER (PARTITION BY job_id ORDER BY event_index DESC) AS rn
        FROM medallion_audit.job_events
    )
    SELECT j.job_id, j.command_name, l.state
    FROM medallion_audit.jobs AS j
    JOIN latest AS l ON l.job_id = j.job_id AND l.rn = 1
    WHERE l.state NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
    ORDER BY j.command_name, j.job_id
""").fetchall()

print(f"Found {len(orphans)} non-terminal jobs")
for job_id, command_name, state in orphans:
    if state == "PLANNED":
        close_transition(job_id, JobState.RUNNING, "orphan_recovery")
    close_transition(job_id, JobState.FAILED, "INTERRUPTED")
    print(f"Closed {command_name} {job_id} ({state} -> FAILED)")

conn.execute("CHECKPOINT")
conn.close()

# Medallion capture audit recovery and diagnostics

## Safety boundary

The capture journal and the unified Medallion database remain separate stores with separate ownership. The inventory below opens both databases read-only and does not alter journals, Bronze rows, audit events, or Silver receipts. Do not repair session files or edit audit rows manually.

## Owner recovery behavior

After acquiring the exclusive Medallion writer lock, the owner reconciles abandoned medallion.ingest_kite_session@1 jobs. A session attempt left at RUNNING after the prior owner exited is appended as CANCELLED with reason INTERRUPTED. Earlier audit events and committed segment receipts remain intact. The native Bronze verifier accepts a terminal cancelled recovery attempt and can verify its committed segment lineage during replay.

The capture-side audit is independent. session_final.json may become visible just before the capture audit's terminal event. PLANNED and RUNNING are reported as CAPTURE_AUDIT_PENDING and checked again on a later owner scan. A terminal FAILED or CANCELLED capture audit is not automatically rewritten.

## Read-only session inventory

From the repository root in PowerShell:

    uv run python scripts/inspect_medallion_capture_sessions.py --journal-root data\medallion\bronze\journals --medallion-db data\medallion\medallion.duckdb --output reports\capture-session-state-inventory.json

The report groups each journal directory with:
- whether session_final.json exists and its final status;
- sealed segment and acknowledgement counts for sessions still open;
- capture-side audit job state;
- unified Medallion ingestion receipt and parent audit state;
- native option-chain Silver receipt presence;
- state distribution of the session-attempt parents referenced by Bronze segment jobs.

Interpretation:
- OPEN_NO_SESSION_FINAL: capture did not write a final close record; do not seal or close it by hand.
- FINAL_NOT_CLOSED: final record exists but is not CLOSED; preserve it for capture-owner reconciliation.
- CLOSED|RUNNING or CLOSED|PLANNED: capture audit has not reached a terminal state; the consumer should retry.
- CLOSED|FAILED or CLOSED|CANCELLED: terminal capture audit failure; preserve the journal and inspect its audit job history.
- Medallion parent RUNNING: after a new process has acquired the exclusive owner lock, the owner recovery path should append CANCELLED/INTERRUPTED.
- Silver receipt absent with successful ingestion receipt: native Silver replay remains pending; verify segment-attempt parent states before treating it as a data-integrity failure.

## Receipt-preload timing

The owner emits CAPTURE_SESSION_RECEIPT_PRELOAD_DETAIL with timings for:
- the batch/job/audit lookup;
- SHA-256 verification of stored input artifacts, including total bytes hashed;
- per-batch first-write variant counts;
- in-memory grouping.

This distinguishes expensive artifact hashing from broad Bronze variant scans and audit lookups. Do not remove SHA-256 verification or trust stored hashes without evidence from these measurements.

## Redis compatibility check (separate from Medallion)

The repository lock currently resolves redis-py 8.1.0; the optional Redis extra permits redis>=5.0.0. Confirm the running environment and server independently:

    uv run python -c "import redis; print('redis-py', redis.__version__)"
    redis-cli INFO server
    redis-cli CLIENT HELP

If the Redis endpoint is remote, use the same host/port/TLS context as the owner, but do not print or share passwords, tokens, or connection URLs. The DEBUG message for unknown CLIENT MAINT_NOTIFICATIONS means the client attempted an optional maintenance-notification capability that the server does not expose. In redis-py's automatic mode this is logged and ignored; it is not by itself evidence that ordinary Redis commands failed. Confirm normal connectivity and the exact server version before changing protocol or client configuration.

Redis-py maintenance notifications require RESP3 and server-side support. They are mainly relevant to Redis Smart Client Handoffs; a conventional OSS Redis endpoint may not implement the command. See the redis-py compatibility notes at https://github.com/redis/redis-py and Redis Smart Client Handoffs documentation at https://redis.io/docs/latest/develop/clients/sch/.

## Acceptance criteria

Do not close this investigation until:
1. the capture-audit pending-state test proves a later successful audit is ingested;
2. abandoned Medallion session attempts become terminal only after the exclusive owner lock is acquired;
3. preload timings identify the dominant phase for the slow 55-row session;
4. the read-only inventory classifies failed and unclosed sessions without changing their source artifacts;
5. Redis server version, redis-py version, and CLIENT HELP support are recorded separately.

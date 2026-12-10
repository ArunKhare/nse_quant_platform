# MD-01 — capture handoff operational acceptance

**Scope:** the bounded `kite_stream` capture handoff, acknowledged journal, and
single-writer `MedallionCaptureConsumer` intake path.

**Safety boundary:** this plan does not authorize live order execution, a second
capture owner, a second Medallion writer, automatic repair of interrupted
journals, or database/sidecar cutover.

## 1. Implemented baseline

- `kite_stream` remains the sole live market-data capture owner.
- The bounded `RawFrameJournalWorker` keeps serialization and disk I/O off the
  callback thread. Queue saturation and persistence failures fail the session
  closed; observations are not silently acknowledged.
- A record is counted durable only after its journal append, fsync and
  acknowledgement checkpoint complete.
- The owner consumer verifies closed session seals, acknowledgements and the
  matching successful capture audit job before ingestion.
- Segment-level deterministic batch identities permit safe retry after a
  partial Medallion commit.
- An interrupted session is not resumed in place or marked clean. Its evidence
  remains available for read-only inspection. A restarted capture uses a new
  session identity.

## 2. Added operational regression coverage

`tests/data_platform/test_md01_operational_recovery.py` exercises two failure
boundaries using isolated temporary directories and databases:

1. **Abrupt process termination:** a spawned capture process waits until one
   observation is fsynced and acknowledged, then exits via `os._exit` without
   closing the journal or finalizing its audit job. The test verifies that the
   durable prefix remains inspectable, the session is classified incomplete,
   and the owner does not ingest it. A fresh session is then captured and
   ingested; the crashed session is not rewritten or reused.
2. **Filesystem backup/restore:** a closed, audited capture directory is copied
   to a separate restore location and its file hashes are compared. The
   restored session is consumed by the owner. After the owner stops, the
   Medallion DuckDB file and ingestion manifest root are copied and restored
   to isolated paths; hashes are compared and the restored owner is replayed to
   verify that committed Bronze batches are not duplicated.

These are deterministic regression tests, not proof of Windows power-loss
behavior, storage-device durability, long-duration provider stability or
production backup policy.

## 3. Local Windows validation

Run from the repository root on the supported Windows environment:

```powershell
uv run pytest tests/data_platform/test_md01_operational_recovery.py -q
uv run pytest tests/data_platform/test_native_kite_capture.py tests/data_platform/test_capture_health.py tests/data_platform/test_capture_health_integration.py tests/data_platform/test_medallion_capture_consumer.py -q
uv run ruff check src/nse_quant/data_platform/native_kite_capture.py src/nse_quant/data_platform/capture_health.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_md01_operational_recovery.py
uv run mypy
uv run pytest -q
git diff --check
```

Record the exact commit SHA, Python/DuckDB versions, Windows version, test
output and any platform-specific failures. Do not infer local QA from a
successful GitHub commit.

## 4. Operational crash/restart exercise

Perform only in a dedicated non-production capture root with no competing
capture or Medallion owner:

1. Start one `kite_stream` capture and one Medallion owner.
2. Confirm session ID, capture audit job, segment sequence and acknowledgement
   sequence are progressing. Record submitted, durable, pending and rejected
   counts where exposed by the runtime.
3. Terminate the capture process abruptly during active capture. Do not edit,
   truncate, reseal or delete its journal.
4. Run the read-only capture health inspector against that session. Preserve
   its report and source fingerprint. The session must remain incomplete and
   ineligible for normal drain.
5. Restart capture as a new process with a new session ID. Verify capture and
   owner ingestion continue without changing the old session.
6. Repeat around segment rotation and during graceful shutdown. A failed
   shutdown must never be represented as a clean close.
7. Verify owner restart does not duplicate already committed segment batches
   and that no second owner can acquire the same Medallion writer lock.

A clean process restart does not prove no market events were missed while the
provider was disconnected. Reconcile provider/session gaps separately; the
journal only proves the locally acknowledged prefix.

## 5. Multi-day soak

Run for at least three consecutive full NSE trading sessions, or a longer
period explicitly approved by the operator. Use reviewed instrument
subscriptions and a dedicated data root. Do not run a second collector.

Capture per-session:
- start/end timestamps, session UUID and audit job identity;
- provider connect/disconnect and subscription outcomes;
- received/submitted/durable/rejected counts and queue high-water mark;
- acknowledgement and segment sequence continuity;
- callback latency, fsync latency, disk usage and any capacity warnings;
- owner poll/ingest lag, committed segment receipts and restart count;
- health-inspector result for every closed or interrupted session.

Acceptance requires no silent queue overflow, no unexplained acknowledged
record loss, no invalid clean session, deterministic retry after owner restart,
and explicit accounting for provider disconnect gaps. An empty session is not
evidence of market-data availability.

## 6. Backup and restore exercise

1. Stop capture and the Medallion owner cleanly. Confirm no process has an open
   writer connection to the files being copied.
2. Back up the complete capture-session directories, the quiescent
   `medallion.duckdb` file and the associated ingestion manifest root. Preserve
   relative paths, metadata and hashes.
3. Restore to a separate isolated data root; never overwrite the active root
   during the test.
4. Compare file hashes, inspect restored capture sessions read-only, and open
   the restored DuckDB read-only to verify expected schemas and receipts.
5. Start exactly one owner against the restored copy in the isolated root.
   Verify idempotent ingestion and that committed batches are not duplicated.
6. Record restore duration, missing files, hash mismatches and the exact
   recovery point. Keep the original backup immutable.

A file copy taken while DuckDB is active is not an accepted backup. Use the
platform's approved quiescent backup/snapshot procedure.

## 7. Acceptance record and closure

MD-01 can close only when all of the following evidence is reviewed:

| Gate | Required evidence | Current state |
|---|---|---|
| Capture and owner implementation | Existing focused Windows QA and repository gates | User-confirmed passed 2026-11-30 |
| Abrupt process recovery regression | New isolated process-kill and fresh-session test | Added; local Windows execution pending |
| Filesystem backup/restore regression | New isolated journal and quiescent DuckDB restore test | Added; local Windows execution pending |
| Operational crash/restart | Operator reports and health fingerprints from real process restarts | Pending |
| Multi-day soak | Complete per-session telemetry and reconciliation for the approved period | Pending |
| Real filesystem/backup restore | Isolated restore report, hashes, owner replay and recovery-point record | Pending |

No sidecar retirement, writer cutover, decision-eligibility change or live
trading authorization follows from MD-01 closure. Any such change requires its
own approved migration and safety gates.

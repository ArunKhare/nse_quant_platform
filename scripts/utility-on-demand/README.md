# Utility on demand — journal recovery and ingestion reconciliation

The scripts in this directory are compatibility entry points to one shared implementation in
src/nse_quant/data_platform/journal_recovery.py. Run the canonical command below for new
operational work. The compatibility scripts do not contain separate repair logic.

## Safety model

The package distinguishes four different states that older scripts conflated:

1. **Journal integrity** — are all immutable segments, seals, envelopes and acknowledgement files valid and complete?
2. **Capture audit** — did the capture owner job terminate consistently?
3. **Medallion ingestion** — do durable session and segment receipts, artifact hashes, Bronze rows and audit lineage agree?
4. **Silver reconciliation** — does the normalized Silver projection reconcile to the exact journal/Bronze source identity?

A session is not considered ingested merely because it has a final JSON file, a successful-looking audit row, or a count of manifest files equal to segment files. The package reports each layer separately and does not assert trading eligibility or live trading authority.

### Mutations deliberately removed

The old tools could mark failed capture jobs successful, rewrite a failed session as cleanly CLOSED, truncate JSONL tails, edit acknowledgement JSON, delete failed session directories, and mark broad collections of audit jobs failed. Those operations are not safe repair semantics and are no longer available through these entry points.

The replacement never modifies segment payloads, seal files or acknowledgement files. A fully sealed and acknowledged FAILED or CLOSED session can be promoted to INTERRUPTED only after complete verification. It remains INTERRUPTED; its capture audit job remains in its original terminal state, or is explicitly terminalized as CANCELLED when a stale non-terminal audit attempt is proven and the capture owner is stopped. A recovery receipt preserves the original session_final.json bytes and records the exact verified segment identities.

A FAILED session with an unsealed tail, missing/invalid acknowledgement, checksum mismatch, sequence gap, source identity mismatch or unsupported payload is blocked. It is not repaired by deleting or trimming its evidence.

## Canonical paths

Defaults are relative to the repository root:

| Resource | Default path |
|---|---|
| Capture journals | data/medallion/bronze/journals |
| Unified Medallion DB | data/medallion/medallion.duckdb |
| Content-addressed capture manifests / preserved ACKs | data/medallion/manifests/capture_ingestion |
| Reports | reports/medallion/journal-recovery |
| Global Medallion owner lock | data/medallion/.locks/medallion-store-owner.lock |

Pass --journals-dir, --medallion-db and --manifest-root explicitly for a detached or alternate store. Do not point recovery at a legacy database. The inspection requires the governed tables:
medallion_audit.capture_session_receipts, medallion_audit.jobs, medallion_audit.job_events,
bronze.ingest_batches, bronze.input_artifacts and bronze.event_variants.

## Canonical runbook

Run from the repository root.

### 1. Inventory all journal sessions (read-only)

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py inspect
~~~

This checks the journal metadata, per-session audit history, sealed segment integrity, acknowledgement coverage, and the existence/shape of central Medallion receipts and batches. It writes a detailed report and summary by action.

For a focused list of sessions that are not ready for ingestion:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py failed
~~~

Include sessions that passed capture validation but still lack Bronze/Silver reconciliation:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py failed --deep
~~~

For a full read-only journal → Bronze → Silver reconciliation:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py inspect --deep
~~~

Deep reconciliation is intentionally more expensive. It uses the existing strict reconcile_capture_session path, including the session plan manifest, per-segment receipt and artifact checks, Bronze row/source/duplicate checks, and the configured Silver projection checks.

### 2. Restore missing journal segments from a verified cold archive

The normal Medallion consumer skips a session when it determines that the session
is already pruned and archived. If the journal segment/seal files have been
removed but ingestion is incomplete, first reconstruct the missing source files
from the existing journal archive. This operation does not rewrite
session_final.json, ACKs, capture audit history, or any existing source file.

Dry-run one session:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py rehydrate --session <SESSION_ID>
~~~

Review the verified TAR digest, archive manifest digest, member inventory and
missing files. Then stop the relevant owners and apply:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py rehydrate --session <SESSION_ID> --apply --owner-stopped
~~~

After restoration, use the ordinary recovery and owner ingestion path. A FAILED
session may still need promotion to INTERRUPTED; an INTERRUPTED/CLOSED session
can be replayed directly by the Medallion owner. Restoration alone is not an
ingestion receipt or Silver parity result.

The operation requires a valid per-session archive_manifest.json, a verified
segments.tar.gz, matching member inventory, intact session_start/session_final
metadata, original ACK files and their content-addressed manifest copies. If an
older consumer rejection memo exists, the rehydrated source-file fingerprint
invalidates that memo so the normal owner can retry. A conflicting existing
segment or seal blocks the complete restore; it is never overwritten.

### 3. Recover a failed but fully sealed session (dry-run first)

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py recover --session <SESSION_ID>
~~~

Only sessions reported as RECOVERABLE_TO_INTERRUPTED or RECOVERABLE_WITH_STALE_AUDIT_TERMINALIZATION can proceed.

Before applying, stop the capture owner for that session and ensure no other process is writing its journal or per-session audit database. Then run:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py recover --session <SESSION_ID> --apply --owner-stopped
~~~

If the per-session capture audit is still PLANNED or RUNNING, it must also be older than --stale-after-minutes (default 30) and the explicit --terminalize-stale-audit flag is required:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py recover --session <SESSION_ID> --apply --owner-stopped --terminalize-stale-audit --stale-after-minutes 30
~~~

The only audit transition performed by that path is PLANNED/RUNNING → CANCELLED (INTERRUPTED). The capture audit is never rewritten to SUCCEEDED. The journal final status becomes INTERRUPTED, not CLOSED. The normal Medallion owner can then discover and ingest the interrupted session using its existing interrupted-session contract.

### 4. Reconcile after ingestion

For one session:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py reconcile --session <SESSION_ID>
~~~

For a recovered INTERRUPTED session, explicitly acknowledge that status:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py reconcile --session <SESSION_ID> --allow-interrupted-recovery
~~~

To reconcile every session:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py reconcile --all
~~~

The result is read-only. A missing central session receipt or partially committed segment set is not repaired by inventing a receipt. When the original session parent is still resumable and the journal source is present, the normal MedallionCaptureConsumer can replay deterministic segment batch identities and complete the session receipt.

A special case is a cold-archived session whose session receipt has subsequently disappeared. The archive is pinned to the original parent job and child segment receipts. The consumer now reports ARCHIVED_SESSION_RECEIPT_MISSING and refuses to create a new parent over those child jobs. Rehydrating the journal restores the source files, but does not repair this lost parent/session receipt. That case requires controlled reconstruction of the original receipt from the pinned archive, plan, parent audit, segment receipts and post-prune Silver parity; do not rerun ingestion under a new parent or manually insert a receipt without verifying all of those invariants.

For an existing receipt whose Silver projection is incomplete, the owner validates the original parent audit and replays core tick/candle Silver from the unified Bronze/Parquet view when source counts show a gap. A replay conflict or unexplained excess in Silver remains blocked. Run reconciliation again after the owner reports completion.

### 5. Inspect orphaned Medallion parent attempts

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py audit
~~~

The package only marks an attempt eligible when its event history is exactly PLANNED → RUNNING, its scope is a SHA-256 session-plan reference, it is stale, has no parent, has no session receipt, has no other same-scope parent attempt and has no non-terminal child jobs. Batch counts are reported because a parent attempt may have committed some segment batches before it stopped.

Apply to one explicitly selected job only after the owner is stopped:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py repair-audit --job-id <JOB_ID> --apply --owner-stopped --stale-after-minutes 30
~~~

The command resolves and hashes the content-addressed session-plan manifest before marking a candidate eligible. It probes and holds the canonical Medallion owner advisory lock across the write transaction, then rechecks parent identity, exact PLANNED → RUNNING history, stale timestamp, receipt absence, duplicate-scope absence and child-job states before appending CANCELLED (INTERRUPTED). It does not update Bronze rows, segment receipts or session receipts. Cancelling an orphan audit parent does not by itself repair its ingestion lineage.

### 6. Clean only empty, unreferenced session directories

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py cleanup
~~~

Only truly empty directories can be candidates. Any file—including audit.duckdb, session_final.json, ACKs, seals, verification pins, recovery receipts, or quarantine artifacts—means KEEP. The package also requires the Medallion receipt/batch tables and a readable content-addressed manifest root; an unavailable reference source blocks cleanup.

After reviewing the candidate list, explicitly select each directory:

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py cleanup --session <EMPTY_SESSION_ID> --apply --owner-stopped
~~~

No file is ever deleted by this cleanup operation.

### Bronze Parquet prune is a separate acceptance gate

Do not use a direct database-delete shortcut. The supported command is the
repository offload utility with --prune:

~~~powershell
uv run python scripts/offloads/offload_bronze_parquet.py --db-path data/medallion/medallion.duckdb --journals-dir data/medallion/bronze/journals --parquet-root data/medallion/bronze_parquet --session-id <SESSION_ID> --prune
~~~

Before deleting Bronze rows, it checks the full CLOSED capture journal, the
per-session capture audit, sealed segment hashes, the complete ACK sequence and
content-addressed ACK copies, the content-addressed Medallion session plan,
exactly one durable capture_session_receipts row, a successful parent ingest
audit, native option-chain Silver receipt when native snapshots exist, verified
Parquet files, and Bronze/Parquet-to-Silver parity. A missing or conflicting
piece blocks pruning. The older Python API shortcut
offload_closed_session(delete_from_duckdb=True) is disabled; it cannot bypass
the verified command.

The separate Bronze journal-archive command has an additional destructive gate:
--delete-archived-segments is allowed only after the archive has been round-trip
verified against the preserved session start/final metadata, per-session audit
database, complete ACK chain and sealed segment identities; the exact
content-addressed session ingestion plan and durable capture_session_receipts
row must match; the parent Medallion ingestion job must be SUCCEEDED; and the
post-prune unified Bronze/Parquet-to-Silver parity attestation must be hash-pinned
in both offload and archive manifests. Native option-chain sessions also require
their Silver session receipt. A valid TAR and zero remaining DuckDB rows alone
are not enough.

### 7. Progress summary

~~~powershell
uv run python scripts/utility-on-demand/journal-recovery.py progress
~~~

## Failure categories and what the package does

| Observed condition | Action |
|---|---|
| No session_final.json, active session or unstable source observation | WAIT / BLOCK; do not repair an active capture |
| FAILED final, all segments sealed, valid ACK chain and valid capture audit history | RECOVERABLE_TO_INTERRUPTED |
| Stale capture audit still PLANNED/RUNNING, with valid sealed source | Wait by default; optional explicit terminalization to CANCELLED after owner stop |
| Truncated JSONL tail, unsealed segment, missing seal, wrong order, size/hash/record mismatch | BLOCK source integrity; preserve bytes for forensic analysis |
| Missing/reordered/corrupt ACK, ACK gap/overlap, wrong payload hashes or segment coverage | BLOCK acknowledgement integrity; do not edit ACK files |
| Invalid source/origin, instrument manifest hash/token mismatch or payload contract failure | BLOCK source identity |
| Missing/corrupt/ambiguous capture audit or invalid transition history | BLOCK capture audit |
| Existing segment batch with mismatched artifact hash, input count, conflicting variants or unsuccessful child audit | Normal owner replay/reconciliation must investigate; do not synthesize receipt |
| Session receipt missing while some batches exist and journal source is present | PARTIAL_INGESTION; normal owner reuses only verifiable committed segment receipts and reports any parent/child lineage conflict |
| Session receipt missing after cold archive pruning | ARCHIVED_SESSION_RECEIPT_MISSING; do not create a new parent or fabricate a receipt |
| Existing session receipt with missing core Silver observations/candles | Owner replays supported core Silver from unified Bronze/Parquet if exact source counts show a gap; conflicts/excess rows remain blocked |
| Bronze rows exist but Silver is missing/mismatched | NOT_RECONCILED; repair through the governed Silver normalization owner, then reconcile again |
| Duplicate same-scope parent jobs, active child jobs, or active Medallion owner lock | BLOCK orphan repair |
| Non-empty or referenced journal directory | KEEP |

## Compatibility wrappers

The legacy filenames remain for existing operational references, but each now delegates to the canonical engine:

| Existing script | Canonical operation |
|---|---|
| audit-job.py | inspect |
| find_failed.py | failed |
| cleanup_empty_journals.py | cleanup |
| reconcile_capture_bronze.py | reconcile |
| rehydrate_archived_segments.py | rehydrate |
| recover_failed_sessions.py | recover |
| repair_orphaned_session_attempts.py | repair-audit |
| session_progress.py | progress |
| verify_journal_bronze_parity.py | reconcile --all by default |

For new procedures, call journal-recovery.py directly so the command and report schema remain explicit.

## QA

Run the focused recovery tests and static checks from the repository root:

~~~powershell
uv run pytest -q tests/data_platform/test_journal_recovery.py tests/data_platform/test_capture_bronze_reconciliation.py tests/data_platform/test_bronze_parquet_offload.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_medallion_market_silver.py
uv run ruff check src/nse_quant/data_platform/journal_recovery.py src/nse_quant/data_platform/bronze_parquet_offload.py src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/data_platform/medallion_market_candles.py src/nse_quant/data_platform/medallion_market_daily_candles.py src/nse_quant/data_platform/capture_bronze_reconciliation.py scripts/utility-on-demand scripts/offloads/offload_bronze_parquet.py tests/data_platform/test_journal_recovery.py tests/data_platform/test_bronze_parquet_offload.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_capture_bronze_reconciliation.py tests/data_platform/test_medallion_market_silver.py
uv run mypy src/nse_quant/data_platform/journal_recovery.py src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/data_platform/medallion_market_candles.py src/nse_quant/data_platform/medallion_market_daily_candles.py src/nse_quant/data_platform/capture_bronze_reconciliation.py
~~~

A dry-run report is not a repair. A repaired capture session is not an ingested session. A successful Bronze receipt is not Silver parity. Keep those acceptance gates separate.

# Bronze lifecycle: offline operator runbook

Use `scripts/offloads/run_bronze_lifecycle.py` from the repository root. The default is inventory only. A maintenance run may remove verified physical Bronze rows from DuckDB, but always retains the original journals. Only a separate, explicitly approved `cleanup` invocation can unlink segment and seal files.

## Before any store access

1. Finish or stop the old Tier A jobs. If Batch 3 was interrupted or its `PASS.json` is absent, inspect the old receipts and recovery copies first. Do not start another writer to see what happens.
2. Stop the Medallion store owner, Kite capture, paper loop, other DuckDB users and every maintenance or replay job. This includes `plan` and `verify`. Do not start any of them mid-run. A read-only connection is not permission to open the live owner's file.
3. Use a dedicated maintenance window. For isolated acceptance use a coherent copy with its corresponding manifests, journals, archives and Parquet. The persisted view and archive paths may contain absolute paths: a copied DuckDB alone is not a detached store.
4. Check the correct root, free space and recovery policy. No script here backs up, compacts, swaps or reconstructs the entire database. No automatic rollback, job scheduling, Silver replay, repair of interrupted captures or Gold/trading writes.

The runner acquires the owner's OS lock at `.locks/medallion-store-owner.lock`, probes the standard Kite, paper and reconciliation locks, and on Windows also checks for known standalone jobs. Failure or uncertain ownership blocks it. This is not a detector for every arbitrary application that may open DuckDB. A persistent lock file alone is not an active owner. Never delete a lock file to make a run proceed.

## Start safely in Windows PowerShell

```powershell
Set-Location C:\Projects\nse_quant_platform
$ErrorActionPreference = 'Stop'
$life = 'scripts\offloads\run_bronze_lifecycle.py'
uv run python $life --help
if ($LASTEXITCODE -ne 0) { throw 'CLI import failed' }

# Offline only from here on:
uv run python $life --mode plan
if ($LASTEXITCODE -ne 0) { throw 'Inventory failed' }
```

Every invocation prints its evidence path and run ID. Review `plan.json` and `summary.csv` in that specific directory. `plan` returning 0 means the inventory completed, not that all rows are eligible. Inventory may contain `BLOCKED` rows and skip unsealed or open sessions. Use exact IDs to narrow an expensive inspection:

```powershell
$sid = Read-Host 'One exact closed capture session ID from the inventory'
if ([string]::IsNullOrWhiteSpace($sid)) { throw 'No session selected' }
uv run python $life --mode plan --session-id $sid
if ($LASTEXITCODE -ne 0) { throw 'Scoped plan failed' }
```

Read-only modes do not change store contents. They create run evidence and use coordination files; DuckDB may use temporary spill space. The default database is `data\medallion\medallion.duckdb`. For a custom store pass `--db-path` on every invocation. Its parent determines `bronze\journals`, `manifests\capture_ingestion`, `bronze_parquet`, `archive\journals` and `lifecycle_runs`. Do not mix roots.

## Handoff from previous Tier A work

### Interrupted before any prune

Use the new release, not the earlier single-process batch runner. Stop the old job and confirm its processes have exited. Keep the entire old run directory intact. A completed copy has a matching original manifest, Parquet part and `backup.json`. A copied part alone is not a successful recovery check.

To test the slow session after applying this version, with all other jobs stopped:

```powershell
$previous = 'backups\tierA_batch3_20270102T025743938689Z'
$id = '0645994d30624260822ada15043e4073'
uv run python -u $life --mode verify --session-id $id --recovery-from $previous --compare-workers 2 --hash-workers 4
if ($LASTEXITCODE -ne 0) { throw 'Verification blocked. Do not start a prune.' }
```

Alternatively, before applying the patch, use the read-only launcher in the release ZIP. Its `pilot` option targets the thirteenth Batch 3 session (8,488,910 expected Bronze rows). Its `blocked` option rechecks only the 12 IDs from the reviewed failed cohort. Do not repeat the pilot or restart the old runner to resolve an unsupported mix.

### Investigate a failed verification

Inspect the affected rows and their reasons in the failed run's `plan.json` or `summary.json`. The final `INCOMPLETE_VERIFICATION` is a stop signal, not the per-session diagnosis. Preserve the entire run. In the release package, use `check_batch3.py blocked` as documented in its README to select the reviewed failures automatically.

After applying the patch, an operator can also check specific IDs against the **original reference cohort**, not against the failed plan. Pass `--mode verify --cohort-plan <reference>` with one `--session-id` per reviewed ID. Out-of-cohort or duplicate IDs fail. For an interrupted pre-prune batch, include the same `--recovery-from` folder. The runner checks the stopped batch's complete scope but only imports recovery copies for selected IDs.

In `summary.json`, `cohort_size` records the original number of IDs and `cohort_subset` identifies a narrowed selection. A passing subset is a diagnostic, not a fresh cohort result. Do not add old and new PASS counts to authorize a write. A fresh, unsliced check of a staged cohort omits `--require-pruned`; final acceptance after pruning requires it.

`--recovery-from` accepts a stopped Tier A batch's evidence folder, not a run ID or a list of mutation targets. It is restricted to `verify` or explicit-ID `prune` and rejects any prior prune/reopen receipts, an after directory, or a completed batch. Revalidate every saved hash, the selected primary files, current parity, and complete physical rows. An invalid completed receipt blocks execution. Without a receipt, verify against the current primary; a later approved prune must create a new local recovery copy first.

Successfully reused files stay in their original folder and are referenced by `prior_recovery.json`; do not rename or delete that folder. Each verified window is progress, not a cached permission to delete rows. An interrupted comparison restarts that check. New-run partial prunes still require a matching `resume` with the original cutover evidence. Never restart an old prune that may already have written data using the pre-prune importer.

### Acceptance after all physical pruning

The release includes `reference\tier-a-cohort.json` outside the checkout. It is a compact list of expected IDs and counts, cross-checked against the prior plan and the pilot report. It is not a current status or a deletion plan. After the old job is stopped and its completion receipt has been inspected, run the following with `$pkg` set to the extracted package root:

```powershell
$cohort = Join-Path $pkg 'reference\tier-a-cohort.json'
uv run python $life --mode verify --cohort-plan $cohort --require-pruned
if ($LASTEXITCODE -ne 0) { throw 'Do not archive Tier A: inspect the blocked verification' }
```

Expected final cutover for those 42 IDs only: 71,066,691 unified Bronze rows, 71,015,488 Silver ticks and zero physical Bronze rows. Compare `summary.json` → `inventory`, including `verified_sessions`. These totals are historical expectations, not a report on the current database. Omit `--require-pruned` only for a deliberate read-only check of a mixed staged/pruned cohort. Partial prunes, stale markers and unverified targets still fail `verify`.

The legacy `bronze_lifecycle_plan_20270101T203144Z.json` can also supply the IDs. `--cohort-plan` reads only `READY_TO_PRUNE` rows; it cannot select mutation targets. A historical cohort, `PASS.json` from another runner or a previous deletion approval is never accepted as a cleanup plan. A previous one-off job has no new-run resume record. Keep its recovery directories.

## Routine operation

Choose one path, not every example in sequence. Check the native process exit code after each command. Start with one reviewed ID. The flags in the following section are operational authorizations when you run them.

```powershell
# One controlled cycle for a selected session: stage if needed, prune, reopen,
# verify, and archive. Original JSONL and seal files remain on disk.
uv run python $life --mode maintain --session-id $sid --max-sessions 1 --confirm-prune --keep-originals
if ($LASTEXITCODE -ne 0) { throw 'Maintenance incomplete. Inspect this run before continuing.' }
uv run python $life --mode verify --session-id $sid --require-pruned
if ($LASTEXITCODE -ne 0) { throw 'Post-maintenance verification failed' }
```

For a bounded, automatically selected batch after reviewing the scope:

```powershell
uv run python $life --mode maintain --session-type live --max-sessions 10 --confirm-prune --keep-originals
if ($LASTEXITCODE -ne 0) { throw 'Stop here and inspect the run' }
```

Automatic selection is **fresh**, not pinned to a previous plan. The smallest current physical row counts come first, with session ID as the tie-breaker. Already pruned sessions awaiting archive therefore come first. To control exactly which sessions may change, repeat `--session-id` for every reviewed ID and set `--max-sessions` high enough. If any explicit target is ineligible the selection is rejected before it starts. Unscoped execution skips ineligible candidates, logs blocked rows, and defers remaining candidates once the cap is filled. `SKIP_NOT_TARGETED` and `DEFERRED_LIMIT` do not certify an archive. Full `plan` and targeted `verify` inspect actual evidence.

| Mode | Eligible state or purpose | Effect |
|---|---|---|
| `plan` | Default inventory | Classify and report. No database or journal mutation. |
| `verify` | Staged, pruned, retained, or fully archived | Check parity and current evidence. Includes a full-row comparison for fully staged sessions. Use `--require-pruned` for a zero-physical-row gate. |
| `refresh` | Offline routing repair, global only | Rebuild the persisted explicit-file union view, not the data. Refuses missing partitions or a refresh that would drop a session. Re-plan after refresh. |
| `offload` | `READY_TO_OFFLOAD` | Export and verify Parquet, refresh routing and compare every physical row. Keep DuckDB rows and originals. |
| `prune` | `READY_TO_PRUNE` | Requires `--confirm-prune`. Verify local recovery, cut over, delete bounded DuckDB chunks, reopen and recheck. No archival or unlink. |
| `archive` | `READY_TO_ARCHIVE` | Verify and create the archive, then compare its bytes with the originals. Retention is unconditional in this mode. |
| `maintain` | Any of the previous three ready states | Requires `--confirm-prune`. Stop at verified archival. `--keep-originals` documents the invariant, it is not needed to enable it. |
| `reconcile` | `RECONCILE_PRUNE_METADATA` or `UPGRADE_ARCHIVE_METADATA` | Requires exact IDs and `--confirm-reconcile`. Back up and correct only the proven manifest. No archive rebuild, prune or deletion. |
| `backup` | Verified archive | Requires exact IDs and `--backup-root`. Copy the Parquet files, archive and versioned metadata, then verify their hashes. |
| `resume` | A specific unfinished run by this runner | Reassess the old selection only. Repeat the original authorization, policy and backup destination as applicable. |
| `cleanup` | Explicit, fresh, entirely `UNLINK_ELIGIBLE` plan | Separate journal removal operation. Never invoked by the other modes. |

For the already-pruned Tier A cohort, **use `archive`, not `maintain`**, if all you intend to do is archive journals. Limit it to exact IDs. `--session-type live` alone is not a Tier A filter.

```powershell
uv run python $life --mode archive --session-id $sid --keep-originals
if ($LASTEXITCODE -ne 0) { throw 'Archive did not pass' }
```

## What must be true

- **Capture:** the ID, source and origin agree; the final is `CLOSED`. Check the capture audit, ingestion job and content-addressed ingestion manifest, segment batch receipts, seal order, counts and segment digests. Interrupted, failed, unsupported and incomplete captures are not healed. Control files, acknowledgements, owner pins and audit databases stay in place.
- **Routing:** unique manifest, typed metadata, manifest digest, safe names, exact partition files, sizes and SHA-256. The reader disables Hive inference. Complete staged sessions stay on DuckDB until cutover. A partial or complete prune is Parquet-authoritative. Stale routing requires an explicit offline review and, where appropriate, `--mode refresh`.
- **Live data:** compare distinct tick IDs in both directions with zero duplicates and the session-scoped Silver count. Preserve the complete event/format/source multiset. Check stored snapshot and envelope digests. Native snapshots need Silver payload and event lineage, their parent receipt and linked quote counts. The legacy option-stream projection is Bronze-only. Snapshot-only captures without ticks and unknown mixtures are deliberately excluded here.
- **Imported market state:** only `market_state_snapshot / market-state-snapshot@1 / legacy_snapshot` is recognized alongside live ticks. Bind the exact payload, envelope, event, session, snapshot and batch identities to the original `bronze.input_artifacts` source manifest, ingest receipt and successful migration job. Validate the recorded byte count, digest, timestamps and observation-only status. Both values of the boolean `complete` are valid observations; neither overrides the closed-journal requirement. Missing or inconsistent proof blocks the session. No legacy migration is run.
- **Counting:** only WebSocket ticks and native option-chain snapshots count as live journal records. Imported market states and derived option-stream snapshots remain in unified Bronze but are neither journal frames nor Silver ticks. Neither source is a decision signal.
- **Candles:** classify by the actual historical payload and interval, not the ID suffix. Compare 1m to `silver.market_candles_1m` and day to `silver.market_candles_1d`. Check duplicates, lineage, source bytes, clocks, symbol, instrument, OHLC, volume and OI. Never infer candle acceptance from tick rows.
- **Pruning:** retain a verified local copy of every target part and the original manifest. Verify both schemas, session identity, non-null unique integer sequences and window counts. Join by sequence and compare every remaining column with `IS DISTINCT FROM`, including BLOBs and NULLs. Matching cardinalities and a one-to-one match prove equality without a global wide-row sort. A partial prune permits only extra verified Parquet rows. Recheck cutover, prune in transactions, checkpoint, reopen read-only, verify zero physical rows and compare unified data with the saved copy. Recheck selected parity, global physical and unified counts, and non-target manifest digests.
- **Archives:** validate file identity, bytes, SHA-256, exact regular-file membership, unique names, gzip integrity and uncompressed contents without extracting. Verify the archived segment/seal pairs against ingestion receipts even after cleanup. Partial originals, partial archive metadata, changed files and untrusted paths block that session.
- **Boundaries:** a successful plan is not a guarantee that a later write will succeed. Fresh checks run at the destructive boundaries. A failure stops further writes in that run; previous committed chunks and completed sessions are not rolled back.

## Reconciliation and resume

For stale unpruned metadata, zero physical rows alone is insufficient. The runner requires matching unified and verified Parquet rows, parity, and recovery evidence. For a complete legacy archive missing the three modern membership/deletion fields, the original inventory and archived contents must match. Run only after reviewing the classification:

```powershell
uv run python $life --mode reconcile --session-id $sid --confirm-reconcile
if ($LASTEXITCODE -ne 0) { throw 'Metadata reconciliation blocked' }
uv run python $life --mode plan --session-id $sid
```

For interrupted `maintain` or `prune`, use the original run ID that owns the recovery copies. Reuse the same policy and backup destination, adjusting a deliberate chunk cap if needed. Resume with `--confirm-reconcile` for a reconciliation, or without destructive flags for offload, archive and backup.

```powershell
$runId = Read-Host 'Interrupted lifecycle run ID'
uv run python $life --mode resume --run-id $runId --confirm-prune --keep-originals
if ($LASTEXITCODE -ne 0) { throw 'Resume failed. Retain all evidence.' }
```

An untracked partial prune cannot be continued by an ordinary new prune. If pruning finished before the marker was written, inspect and reconcile metadata first. Do not improvise manifest edits. Failed archive creation that left a temporary file, malformed metadata or partial removal requires manual investigation. Cleanup cannot be resumed. Do not rerun deletion from a stale plan.

## Optional independent copy and separate cleanup

An independent copy is optional, not an integrity bypass. The local recovery copy is mandatory for pruning. Authoritative Parquet, same-disk archives and local recovery folders cannot protect against loss of that disk. A backup destination must already exist, be outside the store and on a distinct filesystem volume. Confirm it is physically independent yourself. The volume check alone cannot establish that. Existing conflicting copies are never overwritten. Manifest names include their SHA-256 to preserve revisions. This is not a full disaster-recovery backup.

The normal retention period is seven days from the verified archive timestamp. To prepare a deletion review **after** retention, select only the intended IDs and generate a new plan:

```powershell
uv run python $life --mode plan --session-id $sid
if ($LASTEXITCODE -ne 0) { throw 'No approval candidate' }
$review = Read-Host 'Full path to the plan.json just generated'
$p = Get-Content -LiteralPath $review -Raw | ConvertFrom-Json
$p.sessions | Format-Table session_id,action,segment_files,segment_bytes,eligible_at -AutoSize
(Get-FileHash -LiteralPath $review -Algorithm SHA256).Hash
```

Inspect the entire set, digests, counts and timestamps. All rows must be `UNLINK_ELIGIBLE`. Record the reviewed SHA-256 separately. Do not dynamically substitute the hash of an unreviewed file. The plan must be an explicit-session `plan.json` in this store's run directory, match the current retention policy, and still be within its lifetime (at most 24 hours). A general inventory or historical plan is not valid.

For the independent-copy path, prepare the backup first, reusing the exact selection:

```powershell
$backup = Read-Host 'Existing verified backup directory on an independent volume'
uv run python $life --mode backup --session-id $sid --backup-root $backup
if ($LASTEXITCODE -ne 0) { throw 'Backup verification failed' }
```

Only after a **new, separate approval** for all files in that reviewed plan can the operator invoke the following. This is not part of initial QA or routine maintenance:

```powershell
$pin = Read-Host 'SHA-256 recorded at approval'
uv run python $life --mode cleanup --approved-plan $review --plan-sha256 $pin --backup-root $backup --confirm-unlink
if ($LASTEXITCODE -ne 0) { throw 'Cleanup incomplete. Do not retry blindly.' }
```

If the operator explicitly accepts single-volume risk instead, replace `--backup-root $backup` on that command with `--accept-no-independent-backup`. Exactly one is required. No flag bypasses the evidence, age or scope checks. No cleanup command accepts an extra target ID or `--keep-originals`. Cleanup deletes only the approved `segment-NNNNNN.jsonl` and paired `.seal.json` files. Multi-file unlink is not an atomic transaction.

## Policy, reports and capacity

Pass `--policy scripts/offloads/lifecycle.example.toml` or a reviewed copy. This standalone integer-only policy does not alter runtime settings or enable maintenance on startup. CLI overrides use hyphens instead of underscores. Unknown keys and nonpositive bounds are rejected except that zero days explicitly disables the retention delay and zero chunks means no per-session chunk cap.

| Default | Meaning |
|---|---|
| 10 sessions, 180 minutes | Sequential mutation cap and cooperative runtime ceiling. A running SQL query, hash, archive or single approved unlink set is not forcibly interrupted. Read-only inventory is not limited to 10 IDs. |
| 250,000 rows, checkpoint every 4 chunks | Sequence-based deletes with a closing checkpoint. A positive `--max-chunks` can deliberately stop for evidence-based resume. |
| 4 threads, 8 GiB | DuckDB thread and buffer manager settings, not an OS process cap. |
| 2 comparison workers, 100,000 sequence values per window | Separate SELECT cursors share the DuckDB thread and memory ceilings. At most 4 workers and 500,000 concurrent sequence slots. The single writer waits for all checks to finish. |
| 4 hash workers | Independent journal and seal file checks using `json_codec`, at most 8 workers. The main thread combines results in seal order. No parallel unlink, archive publication or database mutation. |
| 40 GiB free reserve | Additional headroom beyond estimated copies. Spill allowance uses free space above the reserve when opening a connection. Leave more room for large sorts, WAL and other processes. |
| 7 days, 24 hours | Minimum archive age and maximum approval lifetime, respectively. |

`lifecycle_runs\<run_id>` contains run metadata, preflight, plan and scope where applicable, `events.jsonl`, latest `progress.json`, summaries, checksums and session receipts. `ROW_CHECK` reports phase, checked rows, total, elapsed seconds and rows/second; the progress file can be read without opening DuckDB. If memory pressure persists, lower `--compare-workers` to 1 and `--window-rows` to 50000. This does not disable verification. The final `SHA256SUMS` is published only after hashing finishes. Hashes detect changes, not malicious replacement of the entire directory. Keep the evidence and recovery parts. The script never auto-purges them.

### Windows progress updates

The runner appends and syncs each event to `events.jsonl` once before refreshing the replaceable `progress.json` snapshot. Only the atomic rename of that snapshot retries Windows errors 5, 32 or 33, with waits of 25, 50, 100, 200, 400 and 800 ms. The same closed, synced temporary file is reused. No event, SQL statement, prune chunk, manifest, receipt or archive operation is retried. The previous snapshot is never deleted to get around a lock.

An exhausted retry during active work stops the run before the next operation. If the final PASS or BLOCKED snapshot alone remains locked, the runner warns and records `progress_stale` and `progress_winerror` in the summary. Check `progress_replace_retries` for the total number of waits. The durable log, run summary, matching evidence checksums and successful exit are required for acceptance. A progress snapshot alone never proves success. Other I/O errors still fail.

To monitor without pinning the snapshot, read `Get-Content -LiteralPath "$run\events.jsonl" -Tail 5` with `$run` set to the printed evidence directory. Avoid editors and long-lived open handles on `progress.json`. On failure, inspect the complete event history, not just the last console line. A verified stop at `PLANNED` with no `BEGIN`, no session receipts and unchanged inputs may use a fresh explicitly scoped invocation after review. If execution began, inspect the actual state and receipts first. Never infer a safe retry from a zero counter after an interrupted write.

`summary.json` reports verified Parquet rows, physical rows pruned, original bytes archived, compressed archive bytes, actual unlinked file counts and bytes, and observed free-space and database-file deltas. DuckDB free blocks are reusable space, not filesystem space returned. Metrics are not proof of disk recovery following an interrupted run. `inventory` is the planning snapshot, not the final state; verify again after execution. A failed or interrupted run without final checksums is not a success receipt. No automatic database compaction.

For an explicit verification, `inventory.physical_rows` and `unified_rows` include observed counts even for blocked sessions. Compare `verified_physical_rows` and `verified_unified_rows` with `blocked_physical_rows` and `blocked_unified_rows`. Only sessions with accepted parity contribute to `verified_sessions`, `silver_ticks`, `silver_candles` and `verified_snapshot_rows` (by format). A session awaiting metadata repair, partially pruned or skipped is not verified. Never infer missing market data from a partial verification total alone.

## Resource map

- `bronze_lifecycle.py` orchestrates scope, rechecks, controlled cutover, reconciliation, recovery and final checks. `bronze_lifecycle_evidence.py` owns the strict evidence contract. `bronze_lifecycle_runs.py` handles policy, limits and receipts.
- `bronze_parquet_offload.py` retains the existing exporter, chunked deletion, manifest/file verifiers, metadata rewrite and archive writer. The runner uses the exact-manifest verifier after building a unique index. The existing planner and archive paths retain their canonical session lookups.
- `bronze_parquet_reader.py` provides explicit routing. Only unchanged non-target files can reuse an in-run routing verification. The cutover target and destructive gates are always rechecked.
- `bronze_parity.py` contains tick, snapshot and candle checks. `medallion_capture_consumer.py` recognizes a verified historical-only archive without requiring the tick table. `json_codec.py` supplies serialization and compatible hashes.
- `plan_bronze_lifecycle.py`, `verify_silver_parity.py`, `inspect_job_receipts.py`, `offload_bronze_parquet.py` and `replay_pruned_silver_session.py` remain diagnostic or recovery tools. The old direct CLI is not the lifecycle approval interface. Do not chain its deletion flags or the old one-off runners into this workflow.
- `tests/scripts/test_run_bronze_lifecycle.py` exercises isolated real captures, ingestion, DuckDB, Parquet and TARs. No live session or production store is needed.

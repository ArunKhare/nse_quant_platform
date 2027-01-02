# Manifest lifecycle planning

## Scope and safety

This workflow is separate from Bronze Parquet offload and journal-segment archival.
It inventories JSON manifests beneath data/medallion/manifests and writes a
point-in-time plan. It never moves, rewrites, archives or deletes a source manifest.

The default policy is preservation. A manifest is a candidate only when it has an
explicit disposable marker (disposable, temporary, superseded, duplicate, or
ephemeral) or a manifest_type/kind that explicitly denotes temporary, ephemeral,
duplicate, superseded or transient data.

Canonical acknowledgement/checkpoint, source, lineage, audit, session, receipt,
replay, pin, publication and revision manifests remain in place. Active, failed,
unrecognized or non-terminal statuses remain in place. Manifests referenced by
another manifest remain in place. Invalid JSON is quarantined in the plan; it is
not moved or repaired. Duplicate manifest IDs are blocked as ambiguous.

## Receipt and parity evidence contract

Do not infer parity from row counts or reuse the tick-only verifier for another
payload family. Supply an evidence index generated from the authoritative Silver
receipt and the parity verifier appropriate to that payload family.

Example manifest-evidence-index.json:

~~~json
{
  "schema_version": 1,
  "receipts": [
    {
      "manifest_id": "temporary-build-123",
      "silver_receipt_id": "silver-receipt-456",
      "receipt_status": "DURABLE",
      "session_status": "CLOSED",
      "parity": {
        "status": "PASS",
        "payload_family": "kite-candle-1m@1",
        "source_identity_preserved": true,
        "duplicate_free": true,
        "missing_events": 0,
        "extra_events": 0
      }
    }
  ]
}
~~~

The planner requires a durable Silver receipt, a terminal/closed session, a PASS
parity result scoped to a named payload family, preserved source identity, no
duplicates, and zero missing/extra events. Missing or incomplete evidence blocks
archival eligibility. This JSON is an evidence hand-off contract, not a replacement
for the receipt store or verifier; its producer must retain the source report IDs
and provenance used to construct it. Duplicate receipt records are rejected.

## Run

From the repository root, first run an inventory without evidence:

~~~powershell
uv run python scripts/offloads/plan_manifest_lifecycle.py --manifests-dir data/medallion/manifests
~~~

Then provide a reviewed evidence index:

~~~powershell
uv run python scripts/offloads/plan_manifest_lifecycle.py --manifests-dir data/medallion/manifests --evidence-index reports/manifest-evidence-index.json --archive-root data/medallion/archive/manifests
~~~

The report is written beneath data/medallion/lifecycle_plans by default.
Review each row and reason. A successful command means only that a report was
written; it does not authorize a file operation.

## Actions

- KEEP_ACTIVE: status is active, failed, unrecognized or non-terminal.
- KEEP_CANONICAL: canonical lineage/recovery record, referenced by another
  manifest, no explicit disposable marker, or conservative default.
- BLOCKED: explicitly disposable but receipt/parity evidence is absent or fails,
  IDs are ambiguous, or the archive index is invalid.
- READY_TO_ARCHIVE: explicit disposable candidate with complete evidence and
  no inbound reference found within this manifest tree.
- ARCHIVED_VERIFIED: a byte-for-byte archive copy is listed in the archive
  index and its byte count and SHA-256 match on this run.
- QUARANTINE: unreadable or invalid JSON; retain for investigation.

The planner does not issue READY_TO_PRUNE_LOCAL. A local copy must not be
deleted merely because a Silver receipt and parity report exist. External code,
DuckDB tables, replay bundles, scheduler state and audit stores may also reference
the manifest. A separate dependency audit and a tested retrieval path are required
before a distinct pruning implementation is considered.

## Archive index contract

The planner verifies byte-for-byte archive copies using
manifest_archive_index.json beneath the archive root. Archive mode creates this index
and preserves existing entries; plan-only mode can verify an index created by a prior run:

~~~json
{
  "schema_version": 1,
  "entries": [
    {
      "manifest_id": "temporary-build-123",
      "source_sha256": "SHA256_OF_ORIGINAL_BYTES",
      "archive_path": "sha256/ab/<sha256>.json",
      "archive_bytes": 1234
    }
  ]
}
~~~

The archive path must remain beneath the archive root. A mismatched digest, size,
missing target, ambiguous index entry or invalid path does not count as verified.
A malformed index blocks archival candidates. Archive mode creates copies and updates
the index, but it does not remove local copies. `local_pruning_authorized` remains
false for every report.

## Tests

~~~powershell
uv run python -m pytest -q tests/scripts/test_plan_manifest_lifecycle.py
uv run ruff check scripts/offloads/plan_manifest_lifecycle.py tests/scripts/test_plan_manifest_lifecycle.py
~~~

Treat every report as point-in-time. Rerun after any receipt, manifest, reference
or archive-index change. Keep the authoritative source reports and evidence index
under the repository's normal audit/backup policy.


## Capture-ingestion lifecycle using the existing Bronze/journal receipts

For the canonical capture-ingestion store, use
`scripts/offloads/plan_capture_manifest_lifecycle.py`. It consumes the
versioned Bronze lifecycle plan and the per-session journal archive manifests
already produced by the Bronze offload workflow. It does not generate a second
Bronze/Silver parity scan and does not re-open the large journal TAR files.

The default paths are the repository's actual Medallion paths:

- Medallion database: `data/medallion/medallion.duckdb`
- Bronze lifecycle plans: `data/medallion/lifecycle_plans/bronze_lifecycle_plan_*.json`
- Journal archives and receipts: `data/medallion/archive/journals/<session_id>/`
- Canonical capture-ingestion manifests:
  `data/medallion/manifests/capture_ingestion/`
- Compressed manifest archive:
  `data/medallion/archive/manifests/capture_ingestion/`

Run the final Bronze lifecycle planner after pruning and journal offload have
finished. The final plan must be schema `bronze-lifecycle-plan@2` with evidence
contract `bronze-prune-parity-archive@1`. A session is accepted only when its
row is `DONE`, sealed, has zero Bronze rows, has a durable prune marker, has
zero remaining segment files, and has a verified journal archive receipt with
the full original deletion count and parity receipt.

~~~powershell
uv run python scripts/offloads/plan_bronze_lifecycle.py --db-path data/medallion/medallion.duckdb --journals-dir data/medallion/bronze/journals --parquet-root data/medallion/bronze_parquet --archive-root data/medallion/archive/journals
~~~

Create a read-only capture manifest plan using the newest versioned Bronze
plan in `data/medallion/lifecycle_plans`:

~~~powershell
uv run python scripts/offloads/plan_capture_manifest_lifecycle.py
~~~

Only after reviewing the plan, copy ready capture manifests to gzip cold
storage and verify each compressed object's decompressed bytes against the
canonical SHA-256 identity:

~~~powershell
uv run python scripts/offloads/plan_capture_manifest_lifecycle.py --archive-eligible
~~~

An exact plan can be selected with `--bronze-plan`; paths can be overridden
with `--manifest-root`, `--journal-archive-root`, `--archive-root`,
`--db-path`, and `--bronze-plan-dir`.

### Evidence reuse and scan reduction

The hand-off is built from these existing source contracts:

1. `plan_bronze_lifecycle.py` performs the full live/offload/archive assessment
   once and emits the final versioned session status.
2. The prune operation performs the current strict parity check and stores its
   content-hashed receipt in the Parquet `_offload_manifest.json` **before the
   first destructive delete chunk**. The completed prune time is recorded
   separately; the receipt clock must be no later than prune completion. An
   interrupted prune retains that receipt, so a retry can reuse it without
   recalculating parity.
3. `archive_session_journals` reuses that receipt when unlinking journal
   segments, then copies the parity receipt and digest into
   `archive_manifest.json`.
4. The final Bronze plan verifies the archive hash, byte size, TAR member
   inventory and completion state before marking the session `DONE`. It also
   pins the exact `archive_manifest.json` SHA-256 and the TAR SHA-256 in the
   plan row, so capture-manifest lifecycle can detect receipt changes without
   rehashing the multi-gigabyte TAR.
5. Capture manifest lifecycle validates the plan, archive receipt path/hash,
   archive TAR digest pin and the parity → prune → unlink clock order, then
   checks the canonical capture manifest SHA-256 identities, session receipt,
   job audit graph, acknowledgement references and manifest-to-manifest
   dependencies. It skips `bronze.ingest_batches`,
   `bronze.input_artifacts` and `bronze.event_variants` scans, and does not
   re-run per-session Silver parity or rehash the journal TAR.

The parity ZIP `parity_20270102_005800` is a legacy report shape: it does not
carry the current `duplicate_free` and `source_identity_preserved` flags
required by the strict verifier. It is not accepted as a prune or unlink
receipt. The new receipt is emitted by the current prune path and pinned by
SHA-256 into both the offload manifest and journal archive manifest.

Manifest archive objects use `<manifest_sha256>.json.gz`, gzip level 6.
Every write is read back, decompressed and rehashed before it is recorded as
`ARCHIVED_VERIFIED`. The canonical JSON files remain in the hot
`capture_ingestion` directory; this work does not authorize their deletion
or change `ManifestStore.read` to fetch from cold storage. Archive-aware
retrieval and replay/recovery acceptance remain a separate cutover.

A missing current parity receipt, stale Bronze plan, `READY_TO_PRUNE` row,
partial journal unlink, missing archive member, or mismatched archive digest
blocks the relevant session and its referenced manifests. The archived
`8f4a8cde2c0e417b93d80352045c7452` session has no current pre-prune parity
receipt in the supplied archive metadata. Reconciling its prune marker alone
cannot make it eligible: a parity check run after all Bronze rows were deleted
is not independent proof of the original pre-prune state. Keep it blocked unless
a one-time, independent reconciliation of the archived source segments against
the retained Parquet and Silver lineages is performed and recorded under an
explicit legacy-recovery contract.

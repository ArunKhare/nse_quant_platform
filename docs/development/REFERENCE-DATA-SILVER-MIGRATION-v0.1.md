# Reference-data Silver reconciliation and migration v0.1

## Purpose

Consolidate legacy `reference_data.duckdb` Silver assessments into the unified
Medallion owner without regenerating assessments or changing their provenance.
The migration preserves exact assessment context and record bytes, revision
identity, supersession links, original audit jobs/events, and RBI session-freeze
records when present in the legacy source.

It does not migrate Bronze. The target Medallion database must already contain
the exact Bronze batches referenced by the legacy Silver assessments.

## Read-only preflight

Run from the repository root:

```powershell
python scripts/migration/reconcile_reference_data_silver.py `
  --legacy-bronze-db "C:\path\to\legacy_bronze.duckdb" `
  --legacy-silver-db "C:\path\to\reference_data.duckdb" `
  --target-medallion-db "C:\path\to\medallion.duckdb"
```

The command is read-only unless `--apply` is supplied. It verifies:

- Every assessment context hash and deterministic revision identity.
- Exact source Bronze batch and manifest pins.
- Source-record identity and payload hashes.
- Target Bronze parity by immutable batch, event, envelope, payload, and source/receipt clocks.
- Original Silver audit job identity, successful state sequence, and recorded-at ordering.
- Existing target revision and RBI freeze conflicts.

Store-local audit job IDs and recorded-at clocks are not used as Bronze parity
keys. Silver assessment audit lineage is preserved separately by copying the
original job/event rows, including parent-job ancestry.

## Apply

Only after the preflight reports `READY`, take a filesystem backup of the
target Medallion database and run the same command with `--apply`.

The apply path initializes the governed reference Silver and RBI freeze
structures, then copies the verified immutable rows in one target transaction.
Existing identical rows are exact retries. Any differing revision, record,
audit job/event, or freeze identity aborts the transaction; source databases
are never modified.

The report includes inserted assessment, record, audit job/event, and freeze
counts. `decision_eligibility_asserted` remains false.

## Rollback and retirement gates

- Keep `reference_data.duckdb` and the legacy Bronze source unchanged.
- If acceptance fails, stop the owner and restore the target database from the
  pre-migration backup. Do not delete source rows to simulate rollback.
- Re-run the preflight and compare exact assessment/revision counts and pins.
- Retire the legacy database only after all reference consumers are proven to
  read from the unified owner, session-freeze replay succeeds after restart,
  and rollback/parity acceptance is documented.

The command deliberately does not re-run current normalizers over historical
source records. A missing Bronze batch, unavailable source audit, or provenance
conflict is a blocker requiring explicit reconciliation, not an invitation to
reconstruct or overwrite historical lineage.

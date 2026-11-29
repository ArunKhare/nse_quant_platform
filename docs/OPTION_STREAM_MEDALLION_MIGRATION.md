# Option Stream Medallion Migration

## Purpose

This document covers two distinct ingestion routes for the option stream:

- Existing legacy rows are migrated as immutable `historical_import` Bronze artifacts.
- New live capture batches are written by `kite_stream` as immutable `live_provider` Bronze artifacts, then independently normalized into Silver and derived into Gold.

The live route does not replace the operational option stream. `market_data.duckdb` remains the low-latency operational source and is still owned exclusively by `kite_stream`.

## Live capture route

```text
kite_stream
  ├── writes market_data.duckdb.option_stream (operational state)
  ├── snapshots exact persisted rows every 30 seconds
  └── appends live_provider Bronze event
          ↓
data/medallion/bronze/option_stream/option_stream_bronze.duckdb
          ↓ read-only
scripts/run_option_stream_medallion.py
  ├── writes audited option_stream Silver revisions
  └── writes versioned option_chain_features Gold revisions
```

The live Bronze payload format is `live-option-stream-snapshot@2`. Each per-expiry snapshot binds the underlying, expiry, capture run, exact capture timestamp, and all option-stream rows for that expiry persisted in that cycle. Its receipt carries the snapshot hash, event ID, envelope hash, batch recording fingerprint, and audit job ID. The market-state publication includes the latest receipt/status as observational lineage metadata.

Both live Bronze append paths require a real 40-character lowercase Git
revision. The process resolves it from `NSE_QUANT_CODE_REVISION`,
`GIT_COMMIT`, or `SOURCE_VERSION`, then falls back to `git rev-parse HEAD`.
Deployments without a Git checkout must set `NSE_QUANT_CODE_REVISION`; the
capture process reports Bronze as unavailable rather than inventing a revision.

The same capture cycle also preserves each expiry through the existing native
option-chain snapshot codec in the dedicated native IV30 Bronze store:

```text
data/medallion/bronze/native_iv30/option_chain_bronze.duckdb
```

These `native-option-chain-snapshot@1` artifacts retain the raw option quote
marks, contract identity, and quote source clocks required by the exact-pinned
native surface/IV30 workflow. They are recorded as `live_provider` and use
the existing `preserve_option_chain_snapshot` contract. This is a distinct
evidence contract from the enriched option-stream snapshot: the native codec
does not store calculated IV/Greeks, while the option-stream Bronze artifact
preserves the exact operational rows including those calculated fields. The
two recordings serve different consumers and are not silently substituted for
one another.

The native raw-chain Bronze append does not by itself create a native IV30
surface observation or decision-time input. The existing reviewed expiry
calendar, forward/rate evidence, native surface Silver recording, and exact
observation/hash pin requirements remain in force. No latest-row discovery or
automatic IV30 eligibility is introduced here.

Bronze connections are short-lived and closed for each append; `kite_stream` does not hold the Bronze file lock for its lifetime. The independent worker opens Bronze read-only only while copying a bounded batch into memory, closes it before Silver writes, and owns the Silver and Gold writers. A short cross-process Bronze lock collision is retried. A pending capture is retained in memory and retried; operational market-state publication and paper-loop evaluation do not wait for Silver or Gold.

Run the independent worker in a separate terminal:

```powershell
uv run python scripts/run_option_stream_medallion.py
```

It polls every five seconds by default. Use `--once` to process one bounded batch and exit, or `--poll-seconds 10` to change the polling cadence. It never authenticates to Kite or opens `market_data.duckdb`.

The worker writes:

- `data/medallion/silver/option_stream/option_stream_silver.duckdb`
- `data/medallion/gold/option_stream/option_stream_gold.duckdb`

Paths follow the configured Medallion layer roots and therefore honor `TRADING_DATA_ROOT`.

The Silver builder verifies exact Bronze payload, event envelope, source/origin, batch fingerprint, and live-ingestion audit job before normalization. Silver revisions have their own audit job and attempt record. Gold refuses a live Silver revision whose audit job, revision binding, or attempt record does not verify.

## Historical migration safety

The historical migration command remains historical-only:

- No live acquisition.
- No trading.
- No production cutover.
- No deletion or mutation of source `option_stream` rows.
- No decision eligibility.
- Idempotent by canonical snapshot identity.
- Legacy source DB is opened read-only.
- Bronze writes go only to a dedicated Bronze DB.

## Artifact format

Legacy `option_stream` snapshots are preserved as:

```text
legacy-option-stream-snapshot@1
```

They are **not** reshaped into `native-option-chain-snapshot@1`.

The native option-chain codec requires a strict snapshot schema that legacy `option_stream` rows do not reliably satisfy. Forcing legacy rows into that format would misrepresent their provenance and structure.

## Migration flow

```text
legacy option_stream timestamp
  -> legacy-option-stream-snapshot@1 canonical JSON
  -> BronzeEvent
  -> Bronze append_batch
  -> immutable historical_import artifact
  -> audit job
  -> migration ledger
```

## Source label

Each snapshot receives a distinct source label:

```text
legacy_option_stream_historical_import:<content-hash>
```

The content hash includes:

- Underlying.
- Trading date.
- Snapshot timestamp.
- Exact legacy rows.

This satisfies Bronze first-write original-obligation semantics: one immutable scope per snapshot.

## Gap policy

Do **not** fill, interpolate, or synthesize missing `option_stream` data before Bronze migration.

Migrate rows exactly as they exist. Gaps are historical availability evidence and must be preserved, not fabricated.

Any later gap filling must be a separately versioned derived dataset, clearly labeled as estimated or interpolated, and must never overwrite Bronze.

## Commands

Dry run:

```powershell
uv run python scripts/migration/migrate_option_stream_to_medallion.py `
  --source-db .\data\nse_quant.duckdb `
  --bronze-db .\data\medallion_bronze.duckdb `
  --underlying NIFTY `
  --start-date 2026-10-18 `
  --end-date 2026-11-18 `
  --code-revision <git-sha> `
  --mode dry-run
```

Apply:

```powershell
uv run python scripts/migration/migrate_option_stream_to_medallion.py `
  --source-db .\data\nse_quant.duckdb `
  --bronze-db .\data\medallion_bronze.duckdb `
  --underlying NIFTY `
  --start-date 2026-10-18 `
  --end-date 2026-11-18 `
  --code-revision <git-sha> `
  --mode apply
```

Replace `<git-sha>` with the output of:

```powershell
git rev-parse HEAD
```

## Database separation

The script requires two distinct database files:

```text
--source-db   legacy nse_quant.duckdb, read-only
--bronze-db   dedicated medallion_bronze.duckdb, write target
```

The script refuses to run if both paths resolve to the same file.

## Bronze initialization

Before migration, the script initializes:

```text
BronzeEventStore
AuditLedger
migration ledger
```

This creates:

```text
bronze schema and Bronze tables
medallion_audit schema and audit tables
medallion_audit.option_stream_migration ledger
```

## Migration ledger

The ledger is:

```text
medallion_audit.option_stream_migration
```

It records:

- Underlying.
- Trading date.
- Snapshot timestamp.
- Source label.
- Snapshot ID.
- Bronze capture event ID.
- Bronze envelope hash.
- Bronze recording fingerprint.
- Status.
- Error code.
- Migration time.

A previously succeeded snapshot is skipped on rerun. A failed snapshot can be retried.

## Failure semantics

Common rejection meanings:

| Error | Meaning |
|---|---|
| `Use a dedicated Bronze DB, not the legacy source database` | Bronze target contains disallowed schemas or the same DB was passed as source and Bronze. |
| `FIRST_WRITE_ORIGINAL_OBLIGATION` | The same source-label scope was already written; each snapshot needs a distinct source label. |
| `SNAPSHOT_FIELDS_REQUIRED` | Legacy rows were incorrectly being validated against the native option-chain snapshot codec. |
| `Catalog Error: jobs does not exist` | Audit ledger was not initialized before Bronze preserve. |
| `Catalog Error: bronze.schema_versions does not exist` | Bronze was not initialized before the migration ledger. |

## Tests

```powershell
uv run pytest tests/data_platform/test_option_stream_history_migration.py -q
uv run pytest tests/data_platform -q
uv run pytest tests -q
uv run ruff check .
uv run mypy .
git diff --check
```

## Next step

After Bronze migration succeeds, derive Silver option-chain observations from Bronze.

Do **not** derive Silver directly from `option_stream`; that would bypass Bronze provenance and weaken Medallion lineage.

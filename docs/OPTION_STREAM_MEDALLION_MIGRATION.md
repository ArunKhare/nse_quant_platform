# Option Stream Medallion Migration

> **Current-state reconciliation — 2026-12-12**  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`. The enriched `kite_live_option_stream:` producer has been removed from the active Kite runtime, and the unified Medallion owner no longer discovers or imports the enriched option-stream Bronze sidecar. Historical reconciliation/backfill of that enriched lineage is explicitly waived; existing sidecar and legacy Silver/Gold files are archival and are not deleted by repository changes.  
> **Retirement update (2026-12-26):** The legacy option-stream migration receipt tables and migration procedures described below are archival. The owner no longer creates these tables, and the retired migration utilities are not supported or executable.
>  
> Native provider option-chain capture, raw capture journals and captured RV lineage remain preserved. Native option-chain Silver and immutable Research Gold Black-76 are the supported analytical path; derived IV/Greeks, features and regimes are recalculated through Medallion rather than migrated from enriched legacy outputs. The standalone option-stream Silver/Gold worker and historical enriched import utilities are not production runtime components.  
>  
> The checked-in `config/settings.yaml` sets `medallion.warmup.enabled: false`. The MTF Gold, VRP Gold, decision-context publication and Gold-coverage cycles remain independent of warmup evaluation. HAR-RV Gold requires its separate realized-volatility policy, which is not configured. Environment variables and `.env` values override YAML; deployments must not set `MEDALLION__WARMUP__ENABLED=true` before approval.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized. The operator reported QA passed on the preceding retirement head. The subsequent deletion tranche is not yet locally validated with Ruff, mypy, full pytest or `git diff --check`.

**Status (2026-12-12):** The enriched producer and automatic sidecar import are retired; operator-confirmed QA passed for the retirement and the native surface envelope-validation correction. No enriched historical Silver/Gold reconciliation or backfill is required. A separate one-off NIFTY historical Bronze import from `nse_quant.main.option_stream` was subsequently executed and source-to-target identity/hash reconciled; this is compatibility/audit evidence only and does not reinstate the producer or create a Silver/Gold requirement. See `docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md` for exact scope, counts, query outcomes and limitations. Native capture, captured RV, native IV30 and reference-data lineages remain governed separately. Existing source/sidecar files are not deleted or modified. See `docs/MD02_COMPLETION_TRANCHE.md`.  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` v1.3.0 and `docs/MARKET_DATA_MIGRATION_PLAN.md`

## Purpose

## Legacy calculated-feature migration boundary

The target Medallion path does not migrate retained legacy feature snapshots,
legacy spot-feature rows, or legacy regime labels as current analytical outputs.
Those values are derived from prior implementations and are not canonical
provider observations. Their Bronze/Silver preservation packages are retired
from the target migration scope.

The migration boundary is source observations captured by the provider/option
stream and explicitly approved realized-volatility observations captured with
that stream. Medallion Silver and Gold must recompute spot features, option
analytics, regimes and other derived outputs from accepted source records under
their current versioned definitions. A retained legacy calculation may remain
available only as clearly labelled historical audit material; it cannot seed
current Gold, evidence policy, strategy eligibility or decision context.

The target migration also excludes the former whole-table Bronze/Silver
migration suites for legacy decisions, event-impact evidence, evidence
snapshots, gate results and market events. These are not provider observations
or captured realized-volatility inputs, and they are not inputs to current
Medallion Silver/Gold derivation. Their legacy adapter tests have therefore
been retired from the active test suite; this does not delete historical source
databases or authorize deletion of retained audit records.

The same boundary excludes legacy whole-table migration suites for orders,
positions, post-trade reviews and risk decisions. These are retained legacy
operational records, not provider source observations or approved captured
realized-volatility inputs; their historical stores and audit material are not
deleted by retiring those migration tests. This does not retire the current
paper-order/decision operational contracts or their native tests.

Provider spot-candle history remains a source-data concern and is not included
in that retirement. The legacy spot-candle tests remain active pending their
adapter/import-path reconciliation; they must not be retired merely because
they share a legacy Bronze helper dependency. The target provider-candle path
must preserve source identity and provenance through the governed capture and
Medallion ingestion contracts.

This exclusion does not retire native raw option-chain capture or the exact-pinned
native IV30/VRP evidence path. It also does not authorize sidecar deletion or
operational cutover before the separately required reconciliation, backup and
rollback acceptance gates.


This document records the existing option-stream capture and migration contracts
and defines their transition to the target Medallion architecture.

The target does not retain `market_data.duckdb` as a separate operational
database. New live source observations must flow from the single Kite capture
owner through the durable intake handoff into Bronze. Silver and Gold are
written by the single Medallion store owner. The target Medallion database
contains governed Bronze, Silver and Gold schemas.

Two existing artifact families must remain distinct:

- Native raw option-chain snapshots preserve quote marks, contract identity and
  source clocks. They are the appropriate source observations for native
  Black-76/IV30 replay.
- Enriched option-stream snapshots preserve legacy operational rows that
  already contain calculated IV/Greeks. They are not pristine raw provider
  observations and must not be reclassified as such.

## Current implementation — transitional

The current implementation has three relevant transitional paths:

1. kite_stream writes the operational market_data.duckdb.option_stream and
   periodically records an enriched option-stream snapshot into a standalone
   option-stream Bronze database.
2. Native option-chain snapshots are now also encoded as exact
   native-option-chain-snapshot@1 payloads and submitted to the existing
   bounded capture intake journal, one observation per expiry. The continuous
   Medallion owner validates and imports these envelopes into unified Bronze.
3. For compatibility with the existing exact-pinned native surface reader,
   kite_stream still writes the same native snapshot family to the standalone
   native-IV30 Bronze store. This sidecar is transitional and must not be
   mistaken for the target persistence path.

The independent `scripts/run_option_stream_medallion.py` worker historically
read enriched option-stream Bronze events and wrote separate Silver and Gold
databases. The unified `MedallionCaptureConsumer` now validates and migrates
the exact enriched source events into unified `medallion.duckdb` Bronze only.
It does not initialize or build `silver.option_stream_*` or
`gold.option_chain_feature_*`. The standalone worker and its sidecar
Silver/Gold stores remain rollback/diagnostic artifacts only; do not run them
as production workers or concurrently with the unified owner.

The enriched option-stream Bronze path is retained only as explicitly labelled
compatibility evidence. It is not a pristine provider payload and must not be
used as a substitute for native raw option-chain source observations. Its
payload bytes, source event identity, envelope, source audit and first-write
batch lineage are preserved exactly in Bronze.

The unified owner does not normalize the enriched payload or build its legacy
Silver/Gold projection. The standalone worker still contains that historical
calculation implementation for rollback/diagnostics, but it is not part of the
target analytical path. Existing legacy Silver/Gold tables and source sidecars
are not modified or deleted by the Bronze-only handoff.

The native Research Gold Black-76 reader path resolves immutable artifacts
from `gold.research_black76_surface_artifacts` with
`medallion_audit.research_gold_black76_schedule` lineage. The decision-context
option-chain resolver now accepts only this native Research Gold artifact
lineage; it has no fallback to `gold.option_chain_feature_sets`,
`gold.option_chain_feature_attempts`, or
`gold.option_chain_feature_observations`. The compatibility
`medallion_audit.option_chain_gold_schedule` row written by native Research
Gold publication is not a legacy cohort fallback. Native context remains
research-only with `decision_eligibility_asserted=false`.

### Live enriched Bronze owner migration — implementation tranche

The owner opens the dedicated enriched option-stream Bronze database read-only,
validates the original live Bronze payload, event envelope, batch fingerprint,
input artifact and successful source audit history, then reconstructs the
original `BronzeEvent` without changing its payload bytes or envelope identity.
It appends that event to unified `medallion.duckdb` Bronze under a new
migration batch and records source/target lineage in
`medallion_audit.option_stream_bronze_migrations`.

The migration receipt binds the original source capture-event ID and envelope
hash, source batch fingerprint, source first-write job and source recorded-at
clock to the target batch fingerprint, target first-write job and migration
audit job. The source sidecar is not modified. Each owner cycle is bounded;
durable receipts support restart recovery. Conflicting variants remain
visible in Bronze. No compatibility Silver or Gold projection is built after
the exact source event is accepted into unified Bronze. The enriched
`live-option-stream-snapshot@2` contract and `live_provider` origin are
retained; this is not a conversion to native raw-chain data.

The current focused owner tests verify exact payload/event/envelope and source
audit lineage, unified Bronze insertion, first-write receipt replay,
restart/idempotency, bounded catch-up and the absence of new legacy
Silver/Gold tables. Historical-import Bronze migration follows the same
Bronze-only rule. The standalone sidecar's old Silver/Gold parity is not an
acceptance gate for the target owner; source-writer cutover and raw-field
reconciliation against native option-chain Bronze remain separate gates.


## Bounded parallel capture-segment preparation

The unified Medallion owner retains exclusive ownership of the DuckDB write
connection. Capture-segment preparation is parallelized inside that owner with
a bounded thread pool (default two workers, configurable from one to eight).
Workers perform only sealed-file verification, bounded reads, JSONL parsing
and source-envelope validation. They never open or use the Medallion DuckDB
connection and never write Bronze or Silver.

Prepared segments are consumed in journal order by the owner thread. At most
the configured worker count of segment payloads is in flight, and each segment
is appended through the existing single-writer transaction and deterministic
batch identity. This preserves replay ordering and failure isolation while
overlapping file I/O and CPU preparation. The worker count is a tuning
parameter, not a promise of linear throughput scaling; benchmark peak RSS,
segment throughput and retry behavior before increasing it.

The initial production default is two preparation workers. A value of one
retains sequential preparation. The maximum accepted setting is eight to
prevent unbounded per-owner concurrency. Provider acquisition concurrency is
separate and remains governed by the existing provider-specific controls.

### Durable segment receipt reuse and conflict handling

Before preparing a segment for Bronze append, the owner checks the unified
Bronze `ingest_batches` receipt using the complete identity
(`capture_session_id`, segment filename and sealed SHA-256). A segment is
skipped only when the receipt's input hash and record count match the verified
seal, the content-addressed input artifact is present and hashes correctly,
the stored first-write count matches the batch receipt, the batch counts
reconcile with zero conflicts, and the corresponding segment audit job is
successful. The existing receipt is then carried into the parent session
manifest; no duplicate Bronze append or segment preparation is performed.

A missing receipt remains eligible for normal preparation and append. An
incomplete audit transition is recovered through the existing full
`append_batch` fingerprint check rather than being trusted as a completed
checkpoint. A receipt with inconsistent counts, missing/mismatched source
artifact, invalid audit lineage, recorded conflicting variants, or a different
checksum already committed under the same session/segment name fails closed.
The owner never treats a filename alone as proof of completion and never
silently overwrites a prior segment identity.

The journal's sealed-session verification remains mandatory before receipt
reuse. For a previously receipted segment, verification rechecks the sealed
file checksum and the exact acknowledgement bytes against their preserved
content-addressed manifests, then skips repeated per-row JSONL decoding. Any
segment without a complete trusted receipt, or any session whose acknowledgement
evidence is not preserved, follows the full row-by-row validation path. This
optimization does not delete or compact source journals, weaken source
checksum/acknowledgement validation, resolve pre-existing conflicting event
variants, or authorize journal retirement. Bronze conflict variants continue
to block downstream normalization until independently reconciled.

## Target live capture route

```text
Kite provider
    |
    v
kite_stream — sole capture owner
    |
    v
durable append-only capture intake journal
    |
    v
Medallion store owner — sole writer of medallion.duckdb
    |
    v
bronze.option_chain_observations
    |
    v
silver.option_quotes / silver.option_chain_revisions
    |
    v
gold.contract_analytics / gold.surface / gold.iv30
    |
    v
published point-in-time decision context
```

The exact target table names and schemas must be registered in their versioned
dataset contracts; names in the diagram are logical examples, not authorization
to create unreviewed schemas.

The intake journal must preserve event identity, source clocks, receipt/durable
clocks, source payload/envelope hashes, schema version, ordering, acknowledgement
and restart recovery. It is a durable transport/recovery boundary, not another
database or a second capture owner.

The controlling end-to-end live path is:

```text
kite_stream
  -> durable capture intake journal
  -> Medallion store owner
  -> Bronze -> Silver -> Gold
  -> published point-in-time decision context
  -> paper_loop and dashboard
```

No direct capture-to-Silver/Gold path, dashboard read of mutable Bronze/Silver,
or paper-loop read of the transitional market_data database is part of the
target architecture.

## Native raw option-chain contract

The existing `native-option-chain-snapshot@1` contract retains raw option
quote marks, contract identity and quote source clocks required by the
exact-pinned native surface/IV30 workflow. It does not store calculated
IV/Greeks. Its original event identity, payload/envelope hashes, audit
references and source clocks must be preserved during consolidation.

### Durable intake integration — initial MD-02 tranche

The live Kite owner now submits one canonical native snapshot payload per
expiry to the capture journal using the native-option-chain-snapshot@1
payload format. The Medallion consumer validates the codec, source label,
source timestamp and underlying/expiry reference before the envelope is
accepted into unified Bronze. The journal's exact payload hash and source
record identity remain attached to the imported event.

The standalone native-IV30 Bronze writer remains active in
`kite_stream` as a transitional duplicate capture path. The Medallion owner's
S2 surface recording/replay path now consumes the unified Bronze recording
contract through the exact-pinned owner reader; the owner-side paper transport
also publishes the verified receipt from this unified path.
The owner initializes the S2 surface Silver recorder only when native surface
underlyings are configured. Generic Medallion startup still creates the
independent native-IV30 surface schedule used by downstream workflows, but does
not initialize the S2 recorder or validate its writer identity when the
capability is disabled. Enabling native surface capture initializes the audited
S2 table on the unified owner connection before recording begins. The sidecar writer
is not yet retired because its capture/configuration cleanup and operational
rollback acceptance are separate migration work. Do not remove its writer
until the remaining consumers and rollback path are explicitly reconciled.

A raw-chain Bronze append does not by itself create a native IV30 surface
observation or a decision-time input. The reviewed expiry calendar,
forward/rate evidence, native surface Silver recording, calibration and exact
observation/hash pin requirements remain in force. No latest-row discovery or
automatic decision eligibility is introduced by migration.

## Native reference-data Silver boundary — consolidation audit (2026-12-06)

The owner-side reference workflow is implemented, but it is not part of
`migrate_native_iv30_sidecars_to_medallion.py`. The native IV30 migration
moves the native snapshot Bronze events and audited `silver.s2_surface_variants`
records only. It does not migrate the RBI, NSE expiry-calendar or Kite matched-
forward reference assessments.

The current migration runner and read-only reconciliation compare migrated and
source counts, but an empty source S2 table is a valid zero-equals-zero result:
the CLI can exit successfully and reconciliation can report `PASS` with
`source_surface_record_count=0`. Therefore a green result must always be read
together with the reported source and target counts. If the operational
acceptance objective includes an available native IV30 surface, zero source
surface records is a separate readiness blocker, not successful evidence that
the surface path was migrated or exercised. Establish the expected non-zero
surface scope from the operator's actual capture/session evidence; do not invent
a minimum row count or turn an empty source into synthetic observations.

The current configured owner factory passes the unified
`settings.root_path / "medallion.duckdb"` path as both `medallion_db` and
`reference_silver_db` to `MedallionCaptureConsumer`. Reference Silver
initialization and normalization therefore use the same unified owner
connection for this branch. The former
`<medallion_db parent>/silver/reference_data.duckdb` path is a transitional
sidecar/migration source, not the configured runtime writer target. This
matches `docs/MEDALLION_OPERATIONAL_GUIDE.md` and
`docs/MD02_COMPLETION_TRANCHE.md`.

This code-wiring finding does not prove that historical sidecar contents have
been migrated or reconciled. The sidecar must remain available read-only until
its actual inventory, source/audit receipts, assessment revisions, source pins,
session-freeze lineage, target parity, backup/restore and rollback are accepted.

Reference acquisition is conditional, not an automatic consequence of native
option-chain Bronze ingestion. The one-shot owner path requires a configured
native-surface underlying scope, a governed trading calendar and an active NSE
session. The continuous owner path additionally gates native reference work on
a successful normalized RBI assessment for the current session; it then
acquires the NSE expiry calendar and matched Kite forwards, resolves explicit
assessment/source-record pins, freezes the session rate, and only then attempts
native S2 surface recording. The configured YAML currently opts in to native
surface capture for NIFTY, but the effective process arguments/environment and
whether the owner actually completed these runtime cycles are not established
by repository inspection.

The existing 2026-12-06 source inventory reported zero rows in the standalone
reference-data Silver file and zero rows in the unified owner's reference-data
Silver tables. It also reported zero unified S2 surface variants while native
IV30 Bronze had recorded events. Those counts are a point-in-time inventory
observation, not proof that the reference workflow was never invoked or that
the sources are absent. No local database was opened in this audit, and no
provider/runtime outcome log was available to reconcile acquisition attempts,
assessment receipts or session freezes.

**Consolidation disposition:** the native IV30 sidecar migration does not close
the reference-data store boundary. Before claiming store consolidation, the
operator must reconcile the actual reference Silver file, its source assessments,
the unified Bronze reference acquisitions, and the exact owner session-freeze
receipts. The architecture owner must then explicitly confirm whether reference
Silver remains a governed separate store or is to be consolidated into the
unified owner; do not silently copy rows across databases or change the owner
connection boundary. The existing incomplete source inventory blocks migration
execution. No writer cutover, sidecar deletion, publication disablement or
decision eligibility is authorized by this audit.

## Native option-chain Silver source projection

The Medallion store owner now creates `silver.native_option_quotes` from
committed `native-option-chain-snapshot@1` events in unified Bronze. It runs
after the session ingestion job and immutable session receipt have succeeded.
If normalization fails, the owner retries from that committed receipt on a
later pass; it does not append a second Bronze copy.

The Silver projection uses the exact owner-only Bronze recording reader for
each source snapshot. It retains and verifies the complete event/envelope and
payload identity, session receipt, parent/child ingestion audit history,
segment batch fingerprint and retained segment artifact before writing.
Each quote row preserves:

- Source snapshot, event, envelope, payload and recording-fingerprint pins.
- Capture session, source record and quote ordinal.
- Underlying, expiry, spot, market-open state and full contract identity.
- Original LTP, bid, ask, volume and open interest.
- Exchange timestamp, trade timestamp, quote receipt timestamp and capture
  receipt timestamp.
- The complete immutable source snapshot bytes.

The two tables are versioned together as
`medallion-native-option-chain-silver@1`. The immutable snapshot payload is
stored once in `silver.native_option_chain_snapshots`; row-level
`silver.native_option_quotes` records refer to its capture-event and hash
pins instead of duplicating the full payload for every contract. Observation
identity and revision identity are deterministic; exact retries are idempotent
and conflicts fail closed. This is a source-observation layer,
not a calculated analytics dataset. It does not add IV/Greeks, Gold, decision
context or eligibility. Both publication and decision-eligibility assertions
remain false.

The enriched `option_stream` artifact family now has bounded live and historical Bronze import paths under the unified Medallion owner. Its original contract, origin, payload/envelope identity and audit provenance are retained; calculated IV/Greeks are not reclassified as raw observations. Existing Silver/Gold transformations run on the same owner connection. A regression test independently builds legacy sidecar Silver/Gold from the exact source Bronze payload and compares normalized Silver rows, feature IDs and Gold feature values with the unified owner; audit job IDs and wall-clock recording timestamps remain target-specific provenance. The user must run the new parity test locally and reconcile every actual sidecar. Full source inventory, native IV30 migration, backup/restore and rollback acceptance remain MD-02 gates.

## Enriched option-stream artifact contract

The existing `live-option-stream-snapshot@2` artifact snapshots exact
persisted option-stream rows and includes calculated IV/Greeks. It is a
historical operational/derived snapshot contract, not the raw native-chain
contract. Preserve its existing contract version, origin, hashes and audit
lineage if retained for historical research or reconciliation. Do not copy its
calculated columns into the target raw Bronze dataset.

New live Bronze capture must originate from the source observations before
analytical enrichment. If the provider transport does not expose original
wire bytes, document the earliest retained decoded representation rather than
claiming byte-for-byte provider payload preservation.

## Transitional worker

The existing `scripts/run_option_stream_medallion.py` worker currently reads
the standalone option-stream Bronze store in bounded batches and writes
separate Silver/Gold stores. It is a transitional implementation and must not
be extended into a competing Medallion pipeline.

The target worker/service will:

- Consume the durable intake journal.
- Write Bronze, Silver and Gold through one Medallion database owner.
- Preserve exact Bronze event and source pins.
- Normalize and validate raw quote observations into Silver.
- Reuse the canonical option analytics and Black-76/IV30 kernels.
- Publish versioned Gold artifacts with point-in-time availability.
- Never block Kite capture or synchronously run inside the paper-loop hot path.

The former worker's polling cadence and standalone DB paths are not target
architecture guarantees. The unified owner now owns live sidecar-to-Bronze
migration and Silver/Gold calculation. The standalone worker must remain
stopped while the unified owner is active. Its sidecar stores are retained
read-only until migration parity, consumer cutover, rollback and operator
retention gates pass.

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

## Legacy SQL source inventory classification

The read-only source inventory declares the legacy SQL tables separately from
the existing Bronze sidecars:

- `main.option_stream` is staged as
  `legacy-option-stream-snapshot@1` with
  `origin_kind='historical_import'`. It is an enriched legacy snapshot:
  stored IV/Greeks remain historical audit fields and are not canonical
  analytics. Medallion calculations must be recomputed from approved source
  observations.
- `main.spot_candles` is identified as
  `legacy-spot-candles-snapshot@1` with
  `origin_kind='legacy_snapshot'`. The existing whole-table preservation
  codec is bounded to 1,000 rows and therefore is not a migration mechanism
  for a larger retained table. Do not run it against an oversized source or
  split the table into arbitrary chunks without a separately reviewed,
  deterministic chunk-manifest contract.

Inventory visibility does not imply migration acceptance. The legacy candle
lineage must first be reconciled against canonical Kite historical 1m and
daily Silver observations. Any unmatched intervals or rows require an explicit
source/provenance decision; they must not be silently imported as native
market truth. Neither inventory contract authorizes source deletion, writer
cutover, sidecar retirement or decision eligibility.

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

## Transitional database separation

The historical importer still creates a dedicated historical Bronze
sidecar as a staging artifact. A separate owner-managed import command now
opens that database read-only and migrates its exact historical-import events
into the unified `medallion.duckdb` through the same exclusive owner lock.
It validates the historical migration ledger, source audit job and terminal
audit history, payload/envelope identity, source batch fingerprint and
historical provenance before appending. Its durable historical migration
receipt also preserves the source event recorded-at clock, ingest sequence and
source batch commit clock. It then builds the existing option-stream Silver
and feature Gold contracts on the owner connection. Historical events retain
`origin_kind='historical_import'`; they are never relabelled as live data or
native raw option-chain observations.

Run the owner-managed historical import in bounded batches:

```powershell
uv run python scripts/migration/import_historical_option_stream_bronze_to_owner.py `
  --source-bronze-db .\data\medallion_bronze.duckdb `
  --underlying NIFTY `
  --start-date 2026-10-18 `
  --end-date 2026-11-18 `
  --max-batch 100 `
  --code-revision $(git rev-parse HEAD)
```

The source path is explicit because historical Bronze may be stored separately
from the live enriched option-stream sidecar. The command writes only to the
configured unified Medallion database. It does not modify or delete the source
sidecar. Re-running the same date range validates durable target receipts and
does not duplicate Bronze, Silver or Gold records.

The original `migrate_option_stream_to_medallion.py` command remains the
legacy-source-to-historical-Bronze staging step; do not use it with
`medallion.duckdb` as its target. The new owner command is the only supported
route from that historical Bronze staging file into the unified store.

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
uv run pytest tests/data_platform/test_option_stream_medallion_reconciliation.py -q
uv run pytest tests/data_platform -q
uv run pytest tests -q
uv run ruff check scripts/migration/reconcile_option_stream_medallion.py tests/data_platform/test_option_stream_medallion_reconciliation.py
uv run mypy scripts/migration/reconcile_option_stream_medallion.py tests/data_platform/test_option_stream_medallion_reconciliation.py
uv run ruff check .
uv run mypy .
git diff --check
```


## Read-only Bronze inventory reconciliation

After importing **all** live enriched and historical-import source Bronze
sidecars, run the inventory gate with every source file supplied. The command
opens every source and the unified owner database read-only. It verifies the
Bronze stores, compares the exact event/envelope identity, payload hash and
bytes hash, source contract, envelope, batch fingerprint and source clocks,
then verifies the durable owner migration receipt and its preserved source
clock fields. It fails on missing target events, mismatched variants, missing
or conflicted receipts, and target-only enriched option-stream events.

Example (include both actual source files; paths below are illustrative):

```powershell
uv run python scripts/migration/reconcile_option_stream_medallion.py `
  --source-bronze-db .\data\bronze\option_stream\option_stream_bronze.duckdb `
  --source-bronze-db .\data\medallion_bronze.duckdb `
  --owner-db .\data\medallion\medallion.duckdb `
  --output .\data\reports\option-stream-bronze-reconciliation.json
```

The source file list must represent the complete set of live and historical
sidecars in scope. A partial source inventory is not a retirement acceptance
basis. Preserve the JSON report and its SHA-256 as migration evidence. A
`PASS` establishes Bronze inventory parity only; it does not establish
Silver/Gold replay parity, restore recovery, rollback readiness, or authorize
writer cutover or sidecar deletion. A `FAIL` exits with code 2.

The reconciliation tool is read-only with respect to all databases. Its report
always sets `sidecar_retirement_authorized=false`,
`writer_cutover_authorized=false`, and
`decision_eligibility_asserted=false`.

## Next step

Run the consolidated MD-02 focused and full QA gates, then populate
the complete source-family inventory with actual owner/writer/reader and lock
metadata. Execute the combined option-stream Bronze + Silver/Gold parity and
native IV30 reconciliation against every actual sidecar. Complete backup,
restore and rollback rehearsal before stopping any transitional writer or
retiring any sidecar.

Do **not** derive target Silver directly from the legacy enriched
`option_stream` table; that would bypass the target Bronze provenance boundary.
Do not treat the enriched option-stream snapshot as raw provider data.

## Source inventory layout resolution

The read-only source inventory resolves `option_stream_silver` against the
configured unified `medallion.duckdb` owner database. The normalized
`silver.option_stream_observations`, `silver.option_stream_revisions` and
related attempt records are already held in that database; a missing
`silver/option_stream/option_stream_silver.duckdb` sidecar is not evidence
that the target Silver dataset is absent.

Inventory output marks logical source families that resolve to the same
physical database with `storage_layout=SHARED_UNIFIED_MEDALLION_DATABASE`
and lists their `physical_store_families`. This is a discovery annotation,
not an assertion that their dataset contracts or row counts are interchangeable.

The same inference is deliberately **not** applied to
`option_stream_gold` or `native_iv30_silver`. The current unified Gold
option-chain feature tables are not proof of the legacy enriched
option-stream Gold contract, and `silver.native_option_quotes` is a raw
source-observation projection, not the exact-pinned native IV30 surface
dataset. Those families remain separately inventoried until their contract
and physical source are positively identified.

This path correction does not populate missing ownership metadata, declare
unknown artifact roots absent, authorize migration, or authorize writer
cutover/sidecar retirement. The operator must still supply complete
source-family paths and ownership/reader/writer/lock evidence before the
inventory can become a migration acceptance basis.

## Legacy market-state publication and artifact inventory

The `immutable_market_state_snapshots` inventory family is a filesystem
artifact root, not a DuckDB database or a canonical Medallion dataset. Its
configured path is the same path used by `kite_stream`:
`Path(settings.medallion.root_path).expanduser().parent / "market_state"`.
The inventory discovers this root alongside the configured Kite capture
journal and hashes its files without interpreting their contents as migrated
provider datasets.

The current `kite_stream` owner still publishes:
- `snapshots/*.json` plus `latest.json` through
  `publish_market_state_snapshot`;
- Parquet history datasets and `history/latest.json` through
  `publish_market_state_history`;
- optionally, the same current `market_state_v1` payload into the
  `market_state_snapshot_slot` Quack service.

This composite publication is not a clean source-only migration unit. The
current JSON payload combines captured spot/option-chain state with calculated
option features and spot features. Its Parquet history includes retained
option-stream/IV history, legacy daily-RV observations, legacy daily market
regimes and regime policies, in addition to candle history. Those calculated
and legacy-derived components must not be copied into current Medallion Gold
or treated as canonical provider observations. Only independently identified
provider observations and the separately audited option-stream-time captured-RV
snapshot lineage are within the migration boundary. The captured-RV importer
and exact receipt reconciliation remain operator-run acceptance gates.

The live `run_paper_loop.py` path now explicitly uses receipt-confirmed
six-family Medallion Gold context and does not open market-state snapshots or
the transitional market-data database. The legacy read helpers and
`PublishedMarketStateProvider` remain in the repository, with focused tests,
but their presence alone does not establish a live paper-loop dependency.

The retained read surface is broader than the current paper-loop entry point:
`SnapshotMarketDataStore` opens the immutable Parquet history manifest as
read-only views, including legacy `daily_rv_observations`, `market_regimes`
and `regime_policies`. Its class docstring describes it as exposing reads used
by `DecisionLoop`. The inspected repository call-site evidence is narrower:
the concrete `open_market_state_snapshot_store` uses found are in
`tests/market_data/test_market_state_history.py`, where the store is used for
feature/evidence replay parity and refresh-generation tests. The tested
`DecisionLoop` receives the snapshot store as its `store` argument; this is a
test/replay path, not proof that the production `run_paper_loop.py` constructs
it. The production paper-loop entry point does not construct this store.
Accordingly, classify the adapter as a retained replay/test compatibility
surface unless another runtime or external caller is identified; do not remove
it until the broader repository/runtime consumer check is complete.

Separately, `market_snapshot_service.py` reads a service-owned
`market_snapshot_slot`; this is not the `market_state_snapshot_slot` used by
the Kite market-state Quack publisher. In the inspected source tree its
`read_snapshot` call site is its focused unit test
`tests/market_data/test_market_snapshot_service.py`; no production producer
or runtime consumer was identified in the inspected entry points. Treat this
as an apparently orphaned read contract, not as a confirmed active service,
and retain it until a repository-wide and deployment-level check establishes
whether an external producer/consumer exists.

The Kite `market_state_snapshot_slot` remains a different publication path
owned by `kite_stream`. The current paper-loop trace and these source-level
call-site findings do not establish that external/operator consumers have
been migrated. Keep the Kite publication and its rollback capability until
each consumer has an explicit disposition.

The source inventory now discovers the configured `market_state` artifact
root as `immutable_market_state_snapshots`. This is discovery only: file
hashes and counts do not establish semantic parity, consumer acceptance,
rollback readiness or retirement authorization. Keep the Kite publication and
Quack writer intact until those gates are explicitly accepted.

## Capture-journal and realized-volatility lineage

Configured source discovery includes the Medallion consumer intake root at
`medallion.bronze.root_path / journals`, matching the path passed to the
`MedallionCaptureConsumer`. The native capture CLI separately requires an
explicit `--journal-root`; operators must point it at this same root for the
configured discovery to cover the writer's output. If deployment uses another
root, pass that exact path explicitly with `--artifact-root
kite_capture_journal=PATH` so it overrides the configured default.

The inventory hashes the journal-root files as an artifact family; it does
not reinterpret the journal as a DuckDB database or assume that every session
is complete. Session closure, segment seals, acknowledgements and the capture
audit lifecycle remain separate verification requirements before a session
can be drained.

The Kite journal is a raw capture/transport source. Its presence does not
establish a standalone `captured_rv` dataset. Raw frames, explicitly captured
and approved RV observations, retained legacy RV SQL snapshots, and Gold
HAR-RV builds are distinct lineage classes and must not be merged by name or
row-count similarity.

### Captured-RV source investigation and migration disposition (2026-12-10)

The inspected provider option-stream payloads and native option-chain contract
do not contain a provider-native RV field. A separate locally computed
capture-time RV lineage was identified in immutable market-state snapshots.
This is the approved captured-RV source lineage for migration; it is distinct
from provider-native quote payloads, legacy daily-RV SQL outputs and derived
Gold HAR-RV.

The read-only audit covered 500 immutable snapshots:

- 492 `spot.latest_feature.rv_1m_30` values were replay-verified against the
  original operational candle inputs and active calculation method.
- Eight snapshots have no captured RV value and remain explicit absences.
- All 492 present values replayed exactly; there were no mismatches or
  unresolved present-value cases.

The bounded importer at
`scripts/migration/migrate_captured_rv_market_state_to_bronze.py` preserves
the exact source JSON as `market_state_snapshot` Bronze events and writes
typed source-file and measurement lineage through the exclusive Medallion
owner. The deterministic manifest binds snapshot IDs, source hashes,
measurement status/value, source clocks, run IDs and methodology identity.
The expected import is 500 source snapshots: 492 replay-verified measurements
and eight explicit missing-value records. No synthetic values are created.

The importer code and focused tests exist. Operator execution, Bronze receipt
reconciliation, inventory acceptance and rollback evidence remain separate
gates. This import does not publish Silver or Gold, assert decision eligibility,
authorize writer cutover, or permit deletion of source files/manifests.

See `docs/CAPTURED_RV_SOURCE_GAP.md` for the detailed replay evidence and
acceptance boundary.
The legacy `main.daily_rv_observations` and
`main.underlying_iv_observations` tables are inventoried as source-database
evidence only. Their rows are legacy-calculated outputs, not provider source
observations and not the approved option-stream-time captured-RV lineage.
They are classified `EXCLUDED_LEGACY_DERIVED_OUTPUT`; they are not separate
required Bronze families, and their legacy Bronze/Silver/Gold adapters are
not part of the target migration. The original source database remains
unchanged for audit and rollback. Do not copy these tables into target Bronze,
Silver, Gold, HAR-RV, IV30 or VRP.

The read-only inventory reports the source tables and their observed row
counts/columns under the `legacy_market_data` entry. The source table facts
are not target Bronze receipts, do not create target migration obligations,
and must not be counted as captured-RV or native-IV30 coverage. The
`immutable_market_state_snapshots` and `captured_rv` lineages remain distinct.

Current `medallion_har_rv_gold.py` builds recompute daily realized variance
and HAR forecasts from eligible canonical `silver.market_candles_1m`
observations, with exact source pins and calculation metadata. These are
versioned derived outputs, not source-captured RV measurements.
The implementation trace confirms why that family remains unresolved:

- `src/nse_quant/data_platform/native_kite_capture.py` implements the journal
  envelope and asynchronous writer. `KiteRawCallbacks.on_message` records
  SDK-provided WebSocket bytes (or explicitly marked UTF-8 re-encoding), while
  `RawFrameJournalWorker.submit_observation` accepts encoded source bytes and
  preserves them. The journal has no RV-specific decoder, calculation,
  measurement schema or publication step. Because some frames remain opaque,
  this source review cannot prove that no provider frame ever contains an
  undocumented RV-like field; it proves only that the repository does not
  extract or persist such a field as a typed captured-RV observation.
- `src/nse_quant/data_platform/native_option_chain_snapshot.py` defines a
  strict snapshot schema. Its top-level fields are `ts`, `underlying`, `spot`,
  `expiry`, `is_market_open` and `quotes`; quote fields are contract identity,
  `ltp`, `bid`, `ask`, `volume`, `oi`, `exchange_ts`, `trade_ts` and
  `received_at`. There is no RV field in this codec.
- `src/nse_quant/data_platform/live_native_option_chain_bronze.py` builds that
  payload from the in-memory option-chain snapshot and tick marks, then submits
  it using `native-option-chain-snapshot@1`. It deliberately keeps this raw
  contract separate from calculated IV/Greeks; it does not compute or emit RV.
- `src/nse_quant/data_platform/live_option_stream_bronze.py` writes a separate
  enriched legacy contract. Its row builder includes quote marks and calculated
  IV/Greeks, but no realized-volatility measurement field or RV-specific
  measurement identity. Its existence is not evidence of captured RV.
- `src/nse_quant/data_platform/medallion_capture_consumer.py` exposes
  `import_captured_rv_market_state_batch`, which validates the immutable source
  manifest and exact snapshot/event bindings, appends the original snapshot
  events, and writes typed `bronze.captured_rv_source_files` and
  `bronze.captured_rv_measurements` lineage. This path is separate from native
  option-chain quote normalization.
- `src/nse_quant/data_platform/medallion_har_rv_gold.py` is a separate derived
  analytics path. It selects canonical `silver.market_candles_1m` observations,
  validates exact source lineage and complete NSE session coverage, then
  recomputes daily realized variance and HAR-RV. Its source filter is
  `source='kite_rest_historical'` and `origin_kind='historical_import'`; its
  output explicitly records `legacy_captured_rv_used=false`. It is not a
  capture-time RV producer.


The inspected provider option-stream payloads do not contain a provider-native
RV field. A separate locally computed capture-time RV lineage was identified
in immutable market-state snapshots. The source audit verified replay parity
for all 492 snapshots that contain `spot.latest_feature.rv_1m_30`; eight
snapshots explicitly lack a captured value and remain absences. The source
manifest binds snapshot IDs, source hashes, measurement status/value, source
clocks, run IDs and methodology identity.

The bounded importer at
`scripts/migration/migrate_captured_rv_market_state_to_bronze.py` preserves the
exact source JSON as Bronze events and writes typed source-file and measurement
lineage through the exclusive Medallion owner. Its expected disposition is
500 source snapshots: 492 replay-verified measurements and eight explicit
missing-value records. The importer code and tests exist; the operator-run
import, Bronze receipt reconciliation and migration acceptance remain
separate gates. This capture-time lineage is not provider-native RV, legacy
daily-RV output, or recomputed Gold HAR-RV.

The migration preserves the original source files and manifests. It does not
publish Silver or Gold, assert decision eligibility, authorize writer cutover,
or permit deletion of the source evidence.

## Runtime and Quack publication boundary — follow-up audit

The source-level runtime check confirms that the legacy market-state publisher
is conditional on the transitional operational store. In
`kite_stream._open_operational_store`, `--capture-only` returns `None`
without opening that store. The file/Parquet market-state publication block is
also guarded by `store is not None`; the legacy Quack market-state service
requires both that store and `settings.quack.enabled`. Therefore capture-only
mode bypasses both the legacy market-state file/Parquet publisher and its
Quack writer. This does not disable or replace the independent durable capture
journal and Medallion intake path.

The checked-in `config/settings.yaml` sets `quack.enabled: false` and
`native_surface_quack.enabled: false` by default. These are distinct
services: the legacy `quack` setting serves `market_state_snapshot_slot`
(port 8765 by default), whereas `native_surface_quack` serves the exact-pinned
`native_surface_iv30_slot` (port 8766 by default). The paper-loop entry point
imports and configures the native-surface reader/provider; it does not
construct the legacy market-state reader. Do not conflate native IV30
transport acceptance with acceptance of legacy market-state publication or
its external consumers.

This is a source/configuration finding, not proof of the operator's effective
environment overrides or deployed process arguments. No external deployment
consumer inventory, rollback rehearsal, or consumer sign-off was available in
this audit. Keep the legacy publication implementation and rollback path
until those are explicitly reconciled; do not disable publication, remove the
writer, or retire the transitional store on this evidence alone.


## Legacy API consumer disposition — repository call-site audit

The targeted source and entry-point review distinguishes the retained adapters
from the active capture writer:

- **Active legacy writer:** `src/nse_quant/market_data/kite_stream.py` owns
  the operational-store-backed market-state JSON, Parquet-history and optional
  legacy Quack publication. The path is gated by the transitional store; its
  capture-only mode bypasses this publication.
- **Supported non-replay paper loop:**
  `scripts/run_paper_loop.py` sets its market-data provider to `None`, uses
  the receipt-confirmed Medallion decision-context cache, and constructs
  `PersistedChainSnapshotProvider` only inside the isolated replay branch.
  Its native IV30 Quack reader is a separate service and slot.
- **Snapshot history adapter:** the concrete
  `open_market_state_snapshot_store` call sites found in the reviewed tree
  are in `tests/market_data/test_market_state_history.py`. These exercise
  historical feature/evidence replay and refresh behavior; no production
  construction was found in the reviewed paper-loop, dashboard or operational
  entry points.
- **Published snapshot facade:**
  `PublishedMarketStateProvider` and
  `read_published_market_state_payload` are exercised by
  `tests/market_data/test_market_state_process_integration.py` and
  `tests/market_data/test_market_state_consumer.py`; no production construction
  was found in the reviewed entry points.
- **Legacy Quack read boundary:**
  `read_market_state_snapshot` is covered by the market-state Quack unit and
  integration tests. The separate `market_snapshot_slot` read contract is
  exercised by `tests/market_data/test_market_snapshot_service.py` and the
  corresponding Quack boundary tests; no production reader was found in the
  reviewed entry points.
- **Dashboard and operational status:** the reviewed
  `src/nse_quant/ui/dash_app.py`, `src/nse_quant/ops/live_snapshot.py` and
  `scripts/run_dashboard.py` contain no legacy market-state snapshot or Quack
  reader references; the dashboard's supported context/status path is
  documented separately in the migration plan.

The repository's `scripts/README.md` contained stale startup instructions
claiming that the paper loop consumed `market_state_v1`, that the independent
option-stream sidecar worker should be started alongside it, and that a fresh
legacy snapshot was mandatory. Those instructions have been corrected to
reflect the receipt-confirmed Medallion paper-loop path, the unified owner, and
the remaining capture/rollback gates.

This is a targeted review of the named runtime, dashboard, operational,
market-data and migration entry points plus the cited tests—not a claim that
all 1,863 repository paths, deployment overlays, operator machines or external
consumers have been exhaustively inspected. The external-consumer and effective
configuration gaps remain open. Consequently, the legacy writer, publication
contracts and rollback capability remain retained; no API or runtime code is
removed by this audit.


## Native option-chain Silver-to-Gold calculation boundary — implementation update (2026-12-07)

The prior 2026-12-06 audit correctly identified the missing per-contract
analytics and decision-context integration, but understated the existing
native-source Gold path. The repository already has an owner-managed
Research Gold Black-76 surface builder:

- `MedallionCaptureConsumer._build_native_research_source_artifact` builds
  a source artifact from exact native Bronze snapshots after verifying the
  corresponding `silver.native_option_chain_snapshots` and
  `silver.native_option_quotes` projection, including the Silver audit job.
- `_publish_native_research_gold_black76_on_connection` resolves the exact
  pinned calendar, matched-forward and frozen-rate artifacts and invokes
  `research_gold_black76.build_research_gold_black76_bundle`.
- The immutable artifact is written through
  `research_gold_black76_store.publish_research_gold_black76` and scheduled
  in `medallion_audit.research_gold_black76_schedule`.
- The existing surface result contains IV30, IV90, call/put 25-delta metrics
  and exact evidence hashes. It is not, by itself, a per-contract Greeks
  dataset or a decision-context option-chain cohort.

### Per-contract Black-76 analytics

The owner-managed Research Gold artifact now additionally contains
`contract_analytics` version `native-black76-contract-analytics@1`.
For each two-sided native quote, it uses the exact expiry calendar close,
matched-forward observation and frozen-rate artifact already supplied to the
surface build. It recalculates the bid/ask-mid implied volatility and Greeks
with the canonical `constant_maturity_inputs` Black-76 kernel; no legacy
IV/Greeks are read.

Methodology contract:

- Time to expiry: ACT/365 Fixed.
- Premium: two-sided bid/ask midpoint; crossed, non-positive or unidentifiable
  premiums are rejected.
- Delta: existing `black76_undiscounted_forward_delta_v1` convention.
- Gamma: discounted second derivative with respect to forward.
- Vega: currency units per one volatility percentage point (0.01).
- Theta: currency units per calendar day, holding forward, rate and volatility
  fixed.
- Each contract record includes exact forward/rate reference hashes, source
  and receipt clocks, expiry close, contract identity and quality status.
- Missing exact matched-forward/rate coverage, stale or unordered clocks,
  invalid premiums and non-identifiable IV fail the build closed.
- Artifact replay recomputes the contract analytics from the embedded
  source-linked surface evidence and rejects mutated Greeks.

The surface artifact remains immutable and research-only. This calculation
does not set publication or decision eligibility to true.

### Native Gold decision-context reader

The decision-context option-chain member now has a separate native Research
Gold reader path. After a successful native Gold build, the owner also advances
`medallion_audit.option_chain_gold_schedule` to that exact Research Gold
artifact ID and valuation-as-of clock. The member build ID is therefore the
exact Research Gold artifact ID. For the active head, the reader resolves the
immutable schedule row and checks its exact artifact SHA-256; for historical
bundle replay after schedule rotation, it resolves the same immutable artifact
by ID from the Gold store and verifies the stored digest. It replays the
artifact, verifies the six-stage Research Gold publication audit, and checks
the artifact valuation-as-of and recorded knowledge clocks against the context
cutoffs.

The reader also verifies every native source snapshot pin against
`silver.native_option_chain_snapshots`, every token against
`silver.native_option_quotes`, the capture-session normalization receipt,
and the successful native Silver audit job. Per-contract records must carry
the matching snapshot pins and native `kite_live_option_chain:` source
lineage. It rejects partial quote coverage: all captured quote tokens must
have valid two-sided Black-76 contract analytics before the native
option-chain member can be assembled.

This path is distinct from the legacy
`gold.option_chain_feature_sets` cohort reader. The enriched
`kite_live_option_stream:` compatibility projection remains rejected. The
native Research Gold member remains research-only;
`decision_eligibility_asserted=false` remains invariant. A context bundle
containing this member is still not trading authorization; downstream
evidence policy and operator acceptance remain separate gates.

No migration, writer cutover, sidecar deletion or live trading is authorized
by the native Gold reader.


## Option-stream reconciliation verification — 2026-12-08

The read-only Bronze reconciliation now recomputes capture-event identity,
checks canonical envelope content against the persisted event fields, verifies
envelope and payload hashes, and independently reconstructs touched ingest
batch fingerprints from the immutable input artifact and ordered first-write
event identities. If exact-retry events prevent reconstruction of the complete
batch event list from first-write rows, reconciliation fails closed.

Historical note: the Silver/Gold parity command described below
predates the Bronze-only owner handoff recorded in the 2026-12-11 update at
the end of this document. Its unified-owner Silver/Gold comparison is no
longer the target acceptance contract. Retain the reconciliation utility only
for read-only inspection of historical sidecar artifacts; do not use its
legacy Silver/Gold parity result as authorization to restart the old projection
path or delete source artifacts.


## Bronze-only compatibility handoff — 2026-12-11

The unified owner now imports enriched live and historical option-stream
events into Bronze only. It retains the source payload bytes, capture-event
identity, envelope hash, source batch fingerprint, source audit lineage and
migration receipt. Exact retries replay-verify the immutable target Bronze
event. The owner does not build compatibility Silver or Gold and no longer
initializes the legacy option-stream Silver/Gold schemas on a new Medallion
database.

Native option-chain Bronze/Silver and immutable Research Gold Black-76 remain
the supported analytical path. The standalone option-stream worker, Silver
builder, Gold builder and their sidecar databases are retained only for
rollback/diagnostic inspection; they are not to be launched as production
workers. Existing sidecar/source data and existing unified legacy tables are
not deleted or modified by this code change.

The focused contract test now checks Bronze-only live migration, exact
payload/event/envelope parity, first-write receipt replay, bounded catch-up,
historical-import Bronze replay, and absence of new legacy Silver/Gold
projection tables. QA must be run on the operator's Windows checkout before
this tranche is accepted. No producer cutover, sidecar deletion, source
artifact deletion, decision eligibility or live execution is authorized.


## Retirement decision — enriched option-stream path (2026-12-12)

The legacy enriched live option-stream producer is retired. Kite capture no longer builds or writes `live-option-stream-snapshot@2` events, and the unified Medallion owner no longer imports the enriched option-stream Bronze sidecar. No historical reconciliation or backfill of this enriched lineage into unified Medallion is required or authorized by this retirement decision.

The standalone enriched option-stream Silver/Gold worker is not part of the supported runtime. Historical enriched sidecar files and existing Silver/Gold databases are archival artifacts only; they are not read by the active owner or native option-chain analytics path. This code change does not delete operator-local database files.

The supported option-chain source path is the native `kite_live_option_chain` capture, with provider quote marks and source clocks preserved in native Bronze and downstream native Silver/Research Gold calculations. Captured RV source lineage and the raw Kite capture journal remain separate preserved inputs. Do not migrate legacy calculated IV/Greeks or derived features/regimes as source data. No live-order execution or positive decision eligibility is introduced.


## 21. Current retirement disposition — 2026-12-12

The earlier sections describing an active enriched producer, live/historical
enriched Bronze import, option-stream Silver/Gold construction, sidecar
reconciliation commands and their acceptance gates are historical design and
implementation records. They are superseded by the operator-authorized
retirement and this current disposition:

- The Kite enriched `kite_live_option_stream:` producer and its dedicated
  application Bronze writer module are removed from the active code path.
- The unified owner no longer imports enriched live or historical option-stream
  sidecars. Its dormant live/historical enriched import methods are removed.
- The legacy option-stream history migration adapter, separate Silver/Gold
  builders and schemas, completeness/retrieval/inspection utilities, and
  enriched quote/analytics/Medallion reconciliation tools are retired.
- No historical enriched-sidecar reconciliation or backfill is required.
  Old sidecar and legacy Silver/Gold files remain archival operator data; code
  changes do not delete or rewrite them.
- The distinct provider-only migration adapter
  `nse_quant_option_stream_provider_migration.py` remains because it validates
  provider observation fields, rejects derived IV/Greeks in provider payloads,
  and preserves exact source payload identity. Its dedicated tests and CLI
  remain in scope pending independent source inventory and migration acceptance.
- Native Kite option-chain capture, raw capture journals, captured RV lineage,
  native IV30 and reference-data paths remain separate governed inputs.
  Features, regimes and option analytics are calculated by the native
  Medallion pipeline; legacy derived outputs are not migrated as truth.

The current code does not provide an active legacy option-stream Silver/Gold
path. Do not run the retired commands in earlier historical sections. This
retirement does not delete source databases, operator-local sidecars, audit
history or captured-RV evidence; it does not authorize positive decision
eligibility or live order execution.

The operator reported QA passed on the preceding head before this deletion
tranche. The deletion tranche itself still requires local Ruff, mypy, full
pytest and `git diff --check`; no test execution is claimed here.

A separate one-off NIFTY provider-only historical Bronze import was executed
on 2026-12-12 from `nse_quant.main.option_stream` into unified
`medallion.duckdb` and its source/target identity and hash reconciliation
was reported complete. This was not part of, and does not reverse, the
enriched-producer retirement decision: it is compatibility/audit Bronze
evidence only, not an active runtime path and not a Silver/Gold migration
obligation. See `docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md`.
For the next supported analytical validation, use
`docs/NATIVE_OPTION_CHAIN_SILVER_VALIDATION.md`; do not normalize the
enriched compatibility projection.


## Historical provider-observation migration completion — 2026-12-12

The one-off historical provider-only import from
`nse_quant.main.option_stream` into unified `medallion.duckdb` was completed
and source/target identity and hash reconciliation was reported complete.
The operator's audit record documents 1,394,014 source rows and matching
Bronze provider-observation projections, event variants and migration
receipts, with zero reported missing projections/receipts, source payload
hash mismatches, event-ID mismatches, envelope-hash mismatches or Bronze
conflicts. This is a provider-observation Bronze import only; it did not
restore the retired enriched producer or legacy Silver/Gold calculations.
See `docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md` for scope,
command and operator-reported reconciliation detail.

Following completion, the provider-only migration adapter, CLI, dedicated
tests and owner import method have been retired. The unified Bronze provider
observations and their immutable event/envelope and migration audit receipts
remain preserved. No source database or target data was deleted. The
one-off migration is not a runtime dependency; future live observations use
the native Kite capture and Medallion owner path. Do not recreate or rerun the
retired historical importer as part of normal operation.

Captured-RV migration completion is recorded separately in
`docs/CAPTURED_RV_SOURCE_GAP.md`. Its immutable snapshot Bronze events,
typed source-file receipts and typed measurement/absence records remain
preserved in unified Medallion. Current features, regimes and analytical RV
remain calculated through the native Medallion architecture. This closes the
historical source migration tasks, not Gold publication or strategy/decision
readiness. No live order execution or positive decision eligibility is
introduced.

## Native option-chain replay across ingestion recovery attempts

A sealed capture session can be ingested over more than one
`medallion.ingest_kite_session@1` attempt when an earlier owner cycle
committed some segment batches before interruption. The durable
`capture_session_receipts` row identifies the final successful session
attempt; it is not required to be the first-writer parent of every segment.

Native Bronze replay validates each segment against its own first-writer
lineage: the segment child job and committed batch must be successful, while
the first-writer session-attempt parent must have a valid terminal audit
history. That parent may be `SUCCEEDED`, `FAILED` with reason
`EXECUTION_ERROR`, or `CANCELLED` with reason `INTERRUPTED`. A recovery
attempt's `scope_ref` is its own content-addressed plan pin and is therefore
not compared with the final receipt's `manifest_sha256`; those identify
different attempts and can legitimately differ. The attempt pin must remain a
well-formed SHA-256 reference. The final successful parent is independently
validated against the final receipt's manifest pin.

The segment child scope must bind the exact session ID, segment filename and
segment artifact SHA-256. The committed batch's `input_file_hash` must equal
that segment SHA-256, and the content-addressed Bronze input artifact must
re-hash to the same value and retain the child job as first writer. Batch
fingerprint, event first-writer identity, counts, conflict counters and audit
clock ordering remain mandatory. Audit clocks must reflect nested execution:
the attempt parent starts before the segment child, the segment child completes
before the attempt parent reaches its terminal state, and the final receipt
parent succeeds before its receipt timestamp. The receipt's final parent job
remains the parent of the Silver normalization job.

This accepts deterministic recovery of already committed immutable segments;
it does not accept failed/cancelled segment jobs, unsupported terminal reason
codes, incomplete/malformed parent histories, cross-session reuse, altered
segment identity, missing audit jobs, invalid artifact hashes or conflicting
Bronze data. The attempt-level plan pin is checked for valid SHA-256 syntax;
segment identity is independently enforced through the immutable segment job
scope and batch/artifact lineage; this reader does not reopen historical
attempt-plan manifest files. This recovery path does not rewrite Bronze,
re-ingest committed segments, or relax publication/decision-eligibility
controls.

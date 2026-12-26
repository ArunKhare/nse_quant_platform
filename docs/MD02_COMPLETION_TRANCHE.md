# MD-02 — Bronze source preservation and sidecar consolidation

> **Retirement update (2026-12-26):** The legacy Parquet warehouse, native IV30 sidecar migration implementation, and their migration/reconciliation CLIs have been retired. The procedures and file references below are archival evidence only and are no longer executable or part of the supported runtime.

**MD-02 implementation status (2026-12-01):** implementation and local Windows QA are user-confirmed complete. MD2-03 through MD2-06 are the separate source-inventory, replay-parity, lineage and recovery acceptance gates; their executable acceptance runner is `scripts/migration/accept_medallion_migration.py`. Running that runner against the operator's actual reports and data roots remains an explicit operational action. This document does not authorize sidecar retirement, writer cutover, decision eligibility or live execution.

## 1. Scope and ownership

MD-02 preserves and migrates existing Bronze source families and their migration contracts into the single `medallion.duckdb` owner. It does not change `kite_stream` as sole live market-data writer, `paper_loop` as decision/paper-order owner, or the Bronze → Silver → Gold separation. Existing sources remain immutable/read-only throughout the migration.

Included families:
- Live and historical enriched option-stream Bronze, with their original derived/legacy provenance.
- Native option-chain snapshot Bronze and audited native S2 surface Silver.
- Legacy `market_data.duckdb`, immutable market-state snapshots/manifests, captured RV, reference data, Black-76 artifacts, other analytics, decisions and paper orders for inventory and explicit classification.

Do not migrate calculated option-stream IV/Greeks as pristine native observations. Do not migrate calculated features/regimes as Bronze. Preserve ambiguous or provenance-limited material as explicitly labelled legacy evidence or quarantine it.

## 2. Implemented components

### 2.1 Read-only source-family inventory

`scripts/migration/inventory_medallion_sources.py` inventories explicitly supplied DuckDB files and artifact roots. It records file SHA-256, schema/table inventory, row counts, available timestamp ranges, file sizes, audit job counts by command/state, contract/registry table names, and operator-declared owner, writer, readers and writer-lock status. Every required family must include all four ownership fields; use an explicit `readers=none` when no reader exists and a truthful lock state such as `NOT_HELD`, `HELD` or `NOT_APPLICABLE`. It fails closed for missing, busy, unstable, duplicate-family or symlinked sources. `source_scope_complete=true` is emitted only when every required family is declared, inspected and has complete ownership metadata. Ownership and lock state are operator-declared, not inferred from database metadata.

Default required family keys: `legacy_market_data`, `operational_market_data`, `option_stream_live_bronze`, `option_stream_historical_bronze`, `option_stream_silver`, `option_stream_gold`, `native_iv30_bronze`, `native_iv30_silver`, `native_iv30_silver_sidecar`, `black76_gold`, `kite_capture_journal`, `immutable_market_state_snapshots`, `captured_rv`, `reference_data`, `reference_data_silver_sidecar`, `decisions`, `paper_orders`, `other_analytics`.

Legacy `daily_rv_observations` and `underlying_iv_observations` are discovered as tables inside `legacy_market_data` and explicitly classified `EXCLUDED_LEGACY_DERIVED_OUTPUT`. They are not separate required Bronze families and do not block target source-scope completion. The source database and its rows remain unchanged for audit/rollback; no legacy-derived RV/IV adapter may promote them into target Bronze, Silver or Gold. This exclusion does not apply to the separately governed option-stream-time captured-RV lineage. `kite_capture_journal` and immutable market-state snapshots are artifact roots and must be supplied with `--artifact-root` using their actual resolved locations.

Example (replace every path with the actual resolved path from the active configuration; repeat for all required families):

```powershell
uv run python scripts/migration/inventory_medallion_sources.py `
  --discover-configured `
  --database option_stream_historical_bronze=.\data\staging\option_stream_historical.duckdb `
  --artifact-root kite_capture_journal=.\data\medallion\bronze\journals `
  --artifact-root immutable_market_state_snapshots=.\data\market_state `
  --database captured_rv=.\data\captured_rv.duckdb `
  --owner legacy_market_data=legacy_market_data_owner `
  --writer legacy_market_data=legacy_market_data_writer `
  --readers legacy_market_data=paper_loop,dashboard,research `
  --writer-lock-status legacy_market_data=NOT_HELD `
  --output .\data\reports\md02-source-inventory.json
```

`--discover-configured` resolves the legacy monolith, operational stores (honoring `TRADING_DATA_ROOT`), option-stream live Bronze/Silver/Gold, native IV30 Bronze, unified native IV30 Silver, the former native IV30 Silver sidecar, unified reference-data Silver, the former reference-data Silver sidecar and the unified Medallion database from active settings. Historical option-stream staging, immutable market-state artifacts, captured-RV sources and other analytics sidecars remain explicit inputs. A manually supplied `--database FAMILY=PATH` overrides the configured path for that family.

If the configured legacy database is genuinely absent after checking the resolved data root and all configured readers/writers, pass `--confirmed-absent-family legacy_market_data` and `--confirmed-absent-family other_analytics` because both logical families resolve to the same legacy database path. The report records `NO_SOURCE_ROWS_CONFIRMED`; a missing path without this explicit operator confirmation remains unresolved. An existing empty database is inventoried normally with zero row counts.

The command intentionally does not guess paths or claim that one inventory is exhaustive. Repeat `--owner`, `--writer`, `--readers` and `--writer-lock-status` for every declared family; the single metadata example above is not by itself a complete inventory. If a family is stored in a shared database, declare its physical path under each logical family key and document the table subset/ownership in the operator evidence. Add additional `--required-family` entries for any discovered family not covered by the defaults.

### 2.2 Native IV30 Bronze/Silver sidecar migration

The inventory distinguishes the canonical `native_iv30_silver` dataset in the
unified owner from the former `native_iv30_silver_sidecar` migration source.
The migration CLI validates the latter family against the explicit source path;
the owner family is inspected independently. A missing sidecar remains an
unresolved source until the operator confirms it is absent after checking all
configured roots and readers.

`src/nse_quant/data_platform/native_iv30_migration.py` and `scripts/migration/migrate_native_iv30_sidecars_to_medallion.py` migrate the dedicated native snapshot Bronze and `silver.s2_surface_variants` into the existing unified owner database.

Bronze migration:
- Opens source Bronze read-only and validates every native snapshot through the original `native_option_chain_snapshot_bronze.read_recording_bytes` contract, including source payload, event/envelope identity, source batch, input artifact, audit job history and recording fingerprint.
- Reconstructs the original `BronzeEvent` and requires identical `capture_event_id`, `envelope_hash`, envelope JSON and payload bytes.
- Appends through `BronzeEventStore` using a deterministic migration batch key and owner audit job.
- Preserves source database hash, source recording fingerprint, source batch/job identity, source `recorded_at`, source ingest sequence and source batch commit clock in `medallion_audit.native_iv30_bronze_migrations`.
- Creates a receipt-backed native Bronze read path. It does not falsely classify historical sidecar snapshots as live capture-journal sessions.

Silver migration:
- Opens the source S2 Silver database read-only and validates each immutable observation/digest/job.
- Replays the source surface against source Bronze before import.
- Rebuilds the same canonical body under the unified owner connection using the exact migrated Bronze pins and original calendar, forward, rate and optional RBI session-freeze artifacts.
- Persists the immutable observation in unified `silver.s2_surface_variants`, retaining the observation ID and digest, with a new unified audit job and source-to-target receipt.
- Replays the migrated surface against unified Bronze/Silver and requires semantic result parity before reporting success.

Run only after the source inventory is complete and while **both** the normal Medallion owner and the `kite_stream` native-IV30 sidecar writer are stopped. The latter is still an active transitional writer; stopping only the Medallion owner does not make the source Bronze/Silver files stable. Keep both processes stopped through migration and the combined source-family reconciliation so the report hashes bind to one quiescent source snapshot. The command acquires the same OS owner lock; it fails rather than writing concurrently with a running owner. This is a temporary migration quiescence window, not authorization to remove or permanently disable either writer:

The migration CLI requires `--inventory-report`. It validates the report
schema and digest, complete default family scope, empty missing/unresolved/
ownership-metadata lists, and quiescent writer-lock declarations. It also
requires the report's native IV30 Bronze, native IV30 Silver and unified owner
paths and file hashes to match the command arguments. These checks are repeated
under the owner lock immediately before opening the target writable. This is a
preflight enforcement of the inventory/quiescence prerequisite, not migration
authorization: the inventory's `migration_authorization` remains false, and
the command does not authorize cutover or retirement.

The default sidecar paths below follow `NativeIV30StorePaths.from_settings`: `medallion.bronze.root_path/native_iv30/option_chain_bronze.duckdb` and `medallion.silver.root_path/native_iv30/surface_silver.duckdb`. With default settings these resolve beneath `data/medallion`; `TRADING_DATA_ROOT` rebases them beneath `<TRADING_DATA_ROOT>/medallion`. Use the actual resolved paths from the active settings when they differ.


```powershell
$revision = git rev-parse HEAD
uv run python scripts/migration/migrate_native_iv30_sidecars_to_medallion.py `
  --source-bronze-db .\data\medallion\bronze\native_iv30\option_chain_bronze.duckdb `
  --source-silver-db .\data\medallion\silver\native_iv30\surface_silver.duckdb `
  --owner-db .\data\medallion\medallion.duckdb `
  --inventory-report .\data\reports\md02-source-inventory.json `
  --actor md02-native-iv30-migration `
  --code-revision $revision `
  --output .\data\reports\md02-native-iv30-migration.json
```

The source files are never opened writable. A changed source hash, missing audit, conflicting target identity, missing migration receipt, or failed replay aborts the tranche. A rerun is idempotent when source files and their hashes are unchanged.

### 2.3 Cross-family reconciliation

`scripts/migration/reconcile_medallion_source_families.py` combines the read-only option-stream Bronze reconciliation, option-stream Silver/Gold semantic parity, and native IV30 source/target reconciliation. It recomputes Bronze capture-event IDs, canonical envelope contents and envelope hashes from the persisted fields, verifies payload hashes and reconstructs each touched ingest-batch fingerprint from its immutable input artifact and ordered event identities, checks migration receipts and source clocks, compares option-stream Silver observations and Gold feature values (excluding only target-specific audit job IDs and wall-clock recording timestamps), and requires bidirectional equality of Silver revision and Gold feature-set revision identities, including no target-only revisions or target Gold orphans. It also verifies native IV30 recording fingerprints and old/new S2 surface replay results.

```powershell
uv run python scripts/migration/reconcile_medallion_source_families.py `
  --option-stream-source-bronze-db .\data\medallion\bronze\option_stream\option_stream_bronze.duckdb `
  --option-stream-source-bronze-db .\data\staging\option_stream_historical.duckdb `
  --option-stream-source-silver-db .\data\medallion\silver\option_stream\option_stream_silver.duckdb `
  --option-stream-source-gold-db .\data\medallion\gold\option_stream\option_stream_gold.duckdb `
  --native-iv30-source-bronze-db .\data\medallion\bronze\native_iv30\option_chain_bronze.duckdb `
  --native-iv30-source-silver-db .\data\medallion\silver\native_iv30\surface_silver.duckdb `
  --owner-db .\data\medallion\medallion.duckdb `
  --output .\data\reports\md02-source-family-reconciliation.json
```

The first `--option-stream-source-bronze-db` argument must be the live enriched option-stream Bronze paired with the selected Silver/Gold evidence; additional Bronze arguments (for example the historical import sidecar) are included in Bronze-only reconciliation. If `silver.option_stream_revisions` is already in the unified owner, pass the owner database as `--option-stream-source-silver-db`. In that mode the analytics check verifies owner Silver audit/lineage against the live Bronze source and compares the retained Gold sidecar against unified Gold; it does not claim an independent legacy-Silver replay. If a genuine legacy Silver sidecar still exists, pass that distinct file instead to obtain legacy-to-unified Silver semantic parity.

A PASS requires all supplied option-stream source events and native IV30 source observations/recordings to have exact target counterparts and accepted receipts. A partial source list is not full inventory acceptance. All supplied source databases must remain unchanged; compare the inventory and reconciliation report hashes and retain the JSON reports as migration evidence.

### 2.4 Reference-data Silver consolidation

The runtime reference-data Silver catalog is the `silver` schema in the unified
`medallion.duckdb` owner. The former `reference_data.duckdb` path remains an
explicit inventory/migration source (`reference_data_silver_sidecar`); it is
not opened by the configured owner. RBI, NSE expiry-calendar and Kite
matched-forward assessments must be written through the single Medallion owner
connection, preserving assessment revisions, source pins, effective clocks and
session-freeze lineage. The shared-catalog normalizer requires Bronze and Silver
operations to use the same owner connection; it does not open a second writer.
Existing non-empty sidecar contents must be reconciled and migrated with exact
source/audit receipts before retirement. An empty sidecar is not evidence that
provider adapters or reference assessments are complete.

### 2.5 Captured-RV source lineage inspection

`scripts/migration/inspect_captured_rv_lineage.py` performs a read-only join of
`ingest.captured_rv_market_state_snapshot@1` audit jobs with immutable JSON
market-state snapshots. It reports job IDs/state histories, source file hashes,
snapshot clocks and candidate RV field paths/types. It does not import values,
assert source authority, or grant decision eligibility. This is deliberate:
the field mapping, units, measurement window, methodology identity, capture
receipt pins and source-to-job relationship must be reviewed from the actual
snapshot payloads before a Bronze importer can be safely enabled.

Run it against the operator's current data root:

```powershell
uv run python scripts/migration/inspect_captured_rv_lineage.py \\
  --owner-db .\\data\\medallion\\medallion.duckdb \\
  --snapshot-root .\\data\\market_state \\
  --output .\\data\\reports\\captured-rv-lineage.json
```

The report always sets `import_authorized=false` and
`decision_eligibility_asserted=false`. A successful inspection is not RV
migration acceptance. The completed source investigation found no native
captured-RV producer or typed measurement in the inspected option-stream
lineage; see
`docs/CAPTURED_RV_SOURCE_GAP.md` for the evidence boundary and disposition.
Do not populate `bronze.captured_rv_measurements` from legacy daily-RV table
outputs, option IV/Greeks, India VIX or derived Gold HAR-RV. The required
`captured_rv` family remains outstanding until the immutable market-state
source files are imported and their Bronze receipts are reconciled.

### 2.6 Excluded legacy-derived RV/IV tables

The original `legacy_market_data` database may still contain
`main.daily_rv_observations` and `main.underlying_iv_observations`. These are
legacy-calculated outputs, not provider source observations and not the
approved option-stream-time captured-RV lineage. The inventory reports their
observed row counts and columns under the `legacy_market_data` source entry
with `migration_disposition=EXCLUDED_LEGACY_DERIVED_OUTPUT` and
`target_migration_required=false`.

These tables are deliberately not separate required Bronze families. Their
presence, absence, or historical row counts do not satisfy or block any target
source family. Do not run their legacy Bronze/Silver/Gold adapters as part of
the target migration, and do not copy their values into target Bronze, Silver,
Gold, HAR-RV, IV30 or VRP. Preserve the original source database and inventory
evidence unchanged until migration acceptance and retention approval.

The independently governed option-stream-time captured-RV lineage remains a
separate migration input. It must retain its own capture identity, clocks,
method/version, source payload pins and exact reconciliation; it must never be
substituted with `daily_rv_observations` or recomputed HAR-RV.

`captured_rv` remains a required family until its approved source contract and
inventory evidence are satisfied. Excluding the legacy daily-RV table does not
satisfy that requirement.
### 2.7 MD2-03 through MD2-06 acceptance runner

The implementation tranche is complete; the remaining acceptance work is split
into four independently reported gates. The runner consumes the SHA-256-verified
inventory and combined reconciliation reports and then performs an isolated
backup/restore rehearsal. It does not write to any inventoried source or to the
unified Medallion database.

- **MD2-03 — source inventory:** requires every default-required family to be
  inspected or explicitly confirmed absent, with ownership metadata, quiescent
  writer-lock declarations and a valid inventory report hash. It rechecks
  every source file/artifact-root manifest and binds the parity reports to the
  exact option-stream, native IV30 and unified-owner file hashes/paths.
- **MD2-04 — replay parity:** requires the combined report to show PASS for
  option-stream Silver/Gold semantic parity and native IV30 exact surface replay.
- **MD2-05 — source/audit lineage:** requires no missing/mismatched Bronze
  migration receipts, Silver/Gold replay exceptions, native IV30 Bronze/Silver
  receipt exceptions, or Gold orphan revisions.
- **MD2-06 — recovery/rollback rehearsal:** copies every inspected database and
  artifact root into a new backup root, restores each into a separate new root,
  verifies exact file/tree hashes, and opens restored DuckDB files read-only to
  compare schema/table identity and row counts. The restored unified owner also
  replays every retained native S2 surface pin when present. Source
  hashes/manifests are checked again after the copy.

Run after the inventory and combined reconciliation commands above have
completed successfully and while all source writers and the Medallion owner
are quiescent:

```powershell
uv run python scripts/migration/accept_medallion_migration.py `
  --inventory-report .\\data\\reports\\md02-source-inventory.json `
  --reconciliation-report .\\data\\reports\\md02-source-family-reconciliation.json `
  --backup-root .\\data\\migration_acceptance\\md02_backup `
  --restore-root .\\data\\migration_acceptance\\md02_restore `
  --output .\\data\\reports\\md02-03-through-md2-06-acceptance.json
```

The backup and restore roots must be new or empty, separate from each other,
and outside all inventoried source paths. DuckDB files with a sibling `.wal`
file are rejected until the owner is stopped and the database is checkpointed.
The runner refuses pre-existing family destinations, symlink traversal,
report-hash mismatch, incomplete inventory, active writer-lock declarations,
source drift, parity/lineage exceptions, or restored schema/row-count
differences. Preserve the resulting
acceptance report and its `report_sha256` with the inventory, migration and
reconciliation evidence. A PASS is migration/recovery acceptance only; it does
not authorize cutover, sidecar deletion, decision eligibility or live trading.

## 3. QA gates

Run on the supported Windows environment from the repository root:

```powershell
uv run pytest tests/data_platform/test_native_iv30_store.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_source_inventory.py tests/data_platform/test_medallion_source_inventory_audit.py tests/data_platform/test_medallion_source_family_reconciliation.py tests/data_platform/test_option_stream_medallion_reconciliation.py tests/data_platform/test_live_option_stream_medallion_pipeline.py tests/data_platform/test_medallion_migration_acceptance.py tests/migration/test_option_stream_analytics_reconciliation.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_research_gold_black76.py -q
uv run ruff check scripts/migration/reconcile_option_stream_medallion.py scripts/migration/reconcile_option_stream_analytics.py scripts/migration/reconcile_medallion_source_families.py tests/data_platform/test_option_stream_medallion_reconciliation.py tests/migration/test_option_stream_analytics_reconciliation.py src/nse_quant/analytics/constant_maturity_inputs.py src/nse_quant/data_platform/research_gold_black76.py src/nse_quant/data_platform/research_gold_black76_store.py src/nse_quant/data_platform/medallion_decision_context.py src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/data_platform/research_gold_black76_quack.py src/nse_quant/data_platform/native_iv30_migration.py src/nse_quant/data_platform/medallion_native_option_chain_bronze.py scripts/migration/inventory_medallion_sources.py scripts/migration/migrate_native_iv30_sidecars_to_medallion.py scripts/migration/reconcile_medallion_source_families.py scripts/migration/reconcile_option_stream_analytics.py scripts/migration/accept_medallion_migration.py tests/migration/test_option_stream_analytics_reconciliation.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_research_gold_black76.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_source_inventory.py tests/data_platform/test_medallion_source_inventory_audit.py tests/data_platform/test_medallion_source_family_reconciliation.py tests/data_platform/test_live_option_stream_medallion_pipeline.py tests/data_platform/test_medallion_migration_acceptance.py
uv run mypy
uv run pytest -q
git diff --check
```

The new regression tests cover native IV30 Bronze/Silver migration, source-store immutability, exact target surface replay and idempotent rerun; source inventory completeness; bidirectional option-stream Silver/Gold revision-set parity; native-only option-chain decision-context lineage, native Research Gold artifact routing and exact-ID retrieval, fail-closed Silver-lineage checks, Black-76 Greek finite-difference/replay validation and incomplete-quote rejection; and semantic parity between the legacy sidecar calculation and the unified owner. Audit job IDs and wall-clock recording timestamps are intentionally treated as new target provenance, not as market-result parity fields.

## 4. Post-implementation acceptance and operational gates

The MD-02 implementation tranche and local QA are user-confirmed complete.
The following operator-run checks are the MD2-03..MD2-06 acceptance evidence
and the remaining prerequisites for any later cutover; they do not reopen the
completed implementation scope:
1. The complete source-family inventory is supplied, inspected and reviewed; all discovered source paths, tables, row/date ranges, owners, writers and readers are accounted for.
2. The native IV30 migration command completes against the actual configured sidecars and unified owner DB; its report is retained.
3. The combined option-stream/native IV30 reconciliation report returns PASS against every actual sidecar; all old/new surface and Silver/Gold parity results are reviewed.
4. The full repository quality gates pass on the operator's Windows environment.
5. Quiescent backup/restore and rollback rehearsal are completed with exact file hashes, source retention and owner replay evidence.
6. The sustained multi-day operational acceptance is reviewed where it is a prerequisite to the next cutover stage.
7. Legacy `daily_rv_observations` and `underlying_iv_observations` are classified as `EXCLUDED_LEGACY_DERIVED_OUTPUT` within the source-database inventory. They are not required Bronze families and are not promoted by adapters. Their source database remains unchanged for audit/rollback. The separate option-stream-time captured-RV lineage remains in scope and requires its own exact source-to-target reconciliation.

No sidecar is deleted or redirected by these tools. `sidecar_retirement_authorized=false`, `writer_cutover_authorized=false` and `decision_eligibility_asserted=false` remain invariant. The separate MD-01 soak/backup acceptance and MD-03 Gold/publication work are not silently closed by MD-02.


### Option-stream reconciliation verification corrections (2026-12-08)

The Bronze reconciliation now independently recomputes the capture-event
identity, validates canonical envelope JSON against persisted event fields,
recomputes the envelope SHA-256 and payload SHA-256, and verifies each touched
ingest-batch fingerprint against its immutable input artifact and ordered
first-write event identities. Batches whose full event identity set cannot be
reconstructed (for example, batches containing exact retries that are not
represented in first-write event rows) fail closed rather than receiving a
false PASS.

The analytics reconciliation now supports the configured layout in which
option-stream Silver is already in the unified owner database. In this mode it
uses the owner connection for Silver audit/lineage validation and compares
source Gold against unified Gold. This is explicitly reported as
`OWNER_SELF_AUDIT_AND_BRONZE_LINEAGE`, not independent legacy Silver parity.
A distinct retained Silver sidecar continues to use the full
`LEGACY_TO_UNIFIED_SEMANTIC_PARITY` path. The combined source-family runner
allows only this one source/owner alias; all other source databases remain
distinct.

Focused tests were added for event/envelope integrity, batch fingerprint
recomputation and unified-owner Silver path resolution. These tests and the
full Windows QA suite must be executed in the operator environment before
the code changes are considered verified. These changes do not authorize
sidecar retirement, writer cutover or decision eligibility.


## 5. Historical option-stream and captured-RV source migration completion — 2026-12-12

This section supersedes earlier statements in this document and in
`docs/CAPTURED_RV_SOURCE_GAP.md` that the provider-only historical option-stream
Bronze import or captured-RV market-state Bronze import had not yet executed,
that their source/target receipts remained pending, or that the captured-RV
family was still outstanding.

The operator confirms both historical source families have been migrated into
the unified Medallion database and their documentation updated:

- Historical provider-only option-stream observations: the operator audit
  reports 1,394,014 source rows with matching provider-observation projection,
  Bronze event variant and migration receipt rows, with zero reported
  identity/hash mismatches or conflicts. This was a Bronze-only import; it
  does not revive enriched legacy analytics or legacy Silver/Gold parity.
- Captured RV: immutable market-state snapshots and their source-file,
  measurement and explicit-absence lineage are present in unified Bronze.
  These are capture-time local RV measurements, not provider-supplied RV and
  not a substitute for recomputed HAR-RV/Gold features.

The one-off migration modules, CLIs, owner entrypoints and migration-only
tests for these two completed imports have been retired. Target Bronze rows,
event variants, manifests and audit receipts remain. Read-only RV lineage and
replay/recovery audit tools remain available. No source database or archival
sidecar was deleted.

The older acceptance runner instructions that require the retired
`test_option_stream_medallion_reconciliation.py`,
`test_live_option_stream_medallion_pipeline.py`,
`test_option_stream_analytics_reconciliation.py`, or the retired historical
import tests are historical command snapshots and should not be copied as a
current test invocation. The source-migration completion does not close
separate native IV30 replay, backup/restore, rollback, operational soak,
analytical Gold publication, decision-context, PaperLoop or strategy
acceptance gates. No live-order execution or positive decision eligibility is
authorized.


## 2.4 Superseding reconciliation scope — 2026-12-12

The historical combined reconciliation procedure in section 2.3 is superseded
for option-stream source families. The operator confirmed that historical
provider-observation option-stream data and captured-RV lineage have been
migrated into unified Medallion. The corresponding one-off importers and
legacy option-stream Silver/Gold reconciliation implementations were retired.
Do not invoke or restore the removed
`reconcile_option_stream_medallion` or
`reconcile_option_stream_analytics` modules.

`scripts/migration/reconcile_medallion_source_families.py` remains as a
native-IV30-only read-only reconciliation entrypoint. It verifies dedicated
native IV30 Bronze and S2 Silver source recordings against the unified owner.
Its current invocation is:

```powershell
uv run python scripts/migration/reconcile_medallion_source_families.py `
  --native-iv30-source-bronze-db <native-iv30-bronze.duckdb> `
  --native-iv30-source-silver-db <native-iv30-silver.duckdb> `
  --owner-db <medallion.duckdb> `
  --output reports/native-iv30-reconciliation.json
```

The report's PASS status means native IV30 reconciliation and owner-file
stability passed for that run. It does not authorize sidecar deletion, writer
cutover, decision eligibility, or live execution. Historical option-stream
migration completion does not imply native option-chain Silver or Research
Gold readiness; those remain separate validation gates.

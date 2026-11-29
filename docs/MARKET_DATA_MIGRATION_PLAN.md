# Operational Market-Data Migration Plan

**Status:** Proposed migration contract; implementation and data cutover not authorized  
**Branch:** `feat/medallion-feature-store`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` and `docs/OPERATIONAL_STORE_OWNERSHIP.md`  
**Scope:** Clean migration and rebuild of the operational `market_data.duckdb` store

## 1. Purpose

This plan defines how the operational market-data store is to be populated from provider-captured market observations without carrying forward legacy calculated features, legacy regime labels, or legacy derived market-state outputs.

The target is one authoritative, charter-compliant operational market-data implementation:

- `kite_stream` remains the sole writer of `market_data.duckdb`.
- Provider-captured observations are the migration inputs.
- Captured realized-volatility (RV) observations that are available only from the live stream are preserved as source evidence.
- Current feature definitions and the current canonical options-regime classifier are rebuilt from eligible source observations.
- The validated immutable market-state publication is generated from the rebuilt operational state and is consumed by `paper_loop`.
- The live decision path does not wait for Bronze, Silver, or Gold processing.

This is a migration and rebuild plan, not evidence that the target database has been migrated or accepted.

## 2. Locked migration decisions

1. The target `market_data.duckdb` must not contain legacy regime labels or legacy calculated feature values represented as current operational outputs.
2. Only provider-captured market observations and explicitly approved captured RV observations are migrated as historical inputs.
3. Current features, feature snapshots, and regime classifications are rebuilt using the current approved implementations.
4. Derived values that cannot be reproduced from eligible source observations remain unavailable/incomplete. They are never copied from legacy outputs to fill gaps.
5. Historical source records are preserved with their actual source identity, timestamps, origin, and provenance. Unknown provenance remains unknown.
6. Migration must not modify or delete the source database. The original source remains available for rollback and audit until separate retention approval.
7. The three operational stores remain separate. This plan changes only the market-data store.
8. Bronze/Silver/Gold remain a separate governed analytical pipeline. They are not the live decision feed and are not a prerequisite for each market-data refresh.
9. Paper-only execution remains in force. This migration grants no live broker execution or production cutover authority.

## 3. Migration scope and field-level classification

The migration unit is an observation or source record, not an entire legacy table. Tables containing both source fields and calculated fields must be split using an explicit reviewed field allowlist.

### 3.1 Preserve and migrate

| Source data | Treatment | Conditions |
|---|---|---|
| Provider-captured spot quotes/ticks | Preserve | Retain provider, instrument identity, source/exchange time when supplied, receipt/capture time, and original units |
| Provider-captured option quote marks | Preserve | Retain contract identity, expiry, strike, option side, bid/ask/LTP and available source clocks |
| Provider-captured option-chain observations | Preserve | Retain exact capture identity, expiry scope, quote rows, source provenance and completeness evidence |
| Provider-captured OHLCV candles | Preserve | Retain interval, session/date, timestamp convention, volume semantics and provider identity |
| Provider-captured instrument/contract references | Preserve as source references | Do not treat vendor identifiers as canonical identity without the approved instrument mapping |
| Provider-captured market depth or other supported fields | Preserve | Only fields actually supplied by the provider and covered by an approved schema |
| Live-stream RV observations | Preserve | These are an explicit exception because the captured RV series is not necessarily reconstructible from the other retained provider history; retain its original value, units, window, as-of/capture clocks, calculation/source identity and provenance |

A captured RV record is retained as an observation with its actual origin and calculation semantics. It must not be relabelled as a newly rebuilt feature. If its source clock, window, units, or calculation identity is missing, preserve the record as provenance-limited historical evidence but do not make it decision-eligible until the missing contract is resolved.

### 3.2 Do not migrate as current operational outputs

| Legacy data | Treatment |
|---|---|
| Legacy spot/technical/option feature values | Exclude; rebuild from eligible source observations |
| Legacy feature snapshots and feature caches | Exclude; regenerate |
| Legacy daily spot regime labels such as `BULL|NORMAL` | Exclude from the target operational regime output |
| Legacy daily IV regime labels | Exclude as current canonical regime classifications |
| Legacy options-regime labels or partial regime labels | Exclude; rebuild with the current canonical classifier |
| Legacy regime-policy decisions or derived policy labels | Do not migrate as current regime/policy outputs; use the separately governed approved policy artifact path |
| Legacy derived market-state payloads and cached aggregates | Exclude; republish from the rebuilt target state |
| Interpolated, synthesized, or gap-filled observations | Exclude unless separately specified as an explicitly labelled derived dataset; never present them as provider-captured observations |
| Records with ambiguous source/derived semantics | Quarantine for review; do not silently classify as source observations |

### 3.3 Mixed tables

Some legacy tables may contain both provider fields and calculated columns. The migration must:

1. Inspect the actual schema and active writer.
2. Define a version-controlled field mapping for each source table.
3. Preserve only the approved source-observation fields and the captured-RV exception.
4. Exclude calculated feature/Greek/regime fields from the operational source migration unless a field is independently proven to be a provider-supplied observation.
5. Record rejected, quarantined, and unmapped columns in the migration report.

A table name alone does not establish that all of its columns are raw provider data.

## 4. Target operational data flow

```text
Historical provider-captured observations
             |
             v
      Migration staging
             |
   identity / clock / schema /
   duplicate / provenance checks
             |
             v
      market_data.duckdb
      (source observations
       + captured RV evidence)
             |
             v
     Current feature builders
             |
             v
     Current canonical regime
          classifier
             |
             v
    validated operational state
             |
             v
    immutable market_state_v1
             |
             v
         paper_loop
```

For ongoing live operation, `kite_stream` continues to acquire provider observations and remains the sole writer. It updates the operational store, refreshes the current features and regimes, and publishes immutable snapshots. The migration runner must not become a second concurrent writer.

The Medallion path is separate:

```text
Provider capture / retained source evidence
       -> Bronze -> Silver -> Gold
```

Medallion processing may preserve raw evidence, normalize source-linked records, and build governed analytical artifacts. It must not be inserted synchronously between the live operational store and `paper_loop`.

## 5. Rebuild requirements

### 5.1 Features

All current operational features must be generated from the approved feature implementations and eligible migrated observations.

- Use the charter's canonical candle resampler and completed-bar semantics.
- Enforce warm-up requirements and session boundaries.
- Preserve source and calculation provenance.
- Version feature definitions and calculation code.
- Keep unavailable values null/unavailable with an explicit reason; never replace them with zero or legacy values.
- Ensure live refresh and offline/rebuild implementations are reconciled before their outputs are treated as equivalent.
- Rebuild dependent snapshots only after their source inputs pass validation.

Captured RV observations are retained as described in Section 3.1. Any separately calculated RV feature may be rebuilt only where its input observations and formula contract support a reproducible calculation. Do not overwrite the preserved captured RV evidence with a recomputed value.

### 5.2 Canonical options regimes

The operational regime output must use the current canonical four-component taxonomy:

1. IV state
2. Term structure
3. Skew
4. Price action

Every regime result must retain, at minimum, the applicable regime version, classifier version, as-of timestamp, input references/provenance, and availability/completeness status.

Daily spot labels such as `BULL|NORMAL` are contextual market information only. They are not canonical options regimes and must not be mapped into, or used as a fallback for, the four-component regime.

A regime must not be emitted as decision-eligible when any required component or its point-in-time input is unavailable. The implementation must preserve an explicit unavailable/incomplete state rather than inventing a classification.

### 5.3 Snapshot publication

After rebuilding and validation, publish a new immutable `market_state_v1` generation. The publisher must:

- Reference one coherent set of market-data, feature, and regime inputs.
- Retain source watermarks and as-of/capture clocks.
- Report component-level completeness and freshness.
- Keep capture completeness distinct from decision eligibility.
- Verify artifact hashes, row counts, schemas, and manifest references.
- Atomically advance the latest pointer only after validation.
- Leave the previous valid generation available if a new generation fails validation.

The existing `market_state_history_v1` capture-history bundle remains an operational history/read-model artifact. It is not a Gold decision artifact.

## 6. Source inventory and mapping deliverables

Before any write to the target database, produce and review the following inventories:

1. **Source database inventory:** exact source paths, database identity, schema versions, tables, row counts, date ranges, and whether any process currently owns a writer lock.
2. **Provider observation inventory:** table/column classification, provider, dataset, instrument/contract keys, source timestamp, receipt/capture timestamp, units, interval, and provenance availability.
3. **Captured RV inventory:** source table, observation count, underlying, window, units/scaling, calculation/source identity, as-of semantics, capture time, and gaps.
4. **Derived-data exclusion inventory:** legacy feature/regime/cache tables and columns excluded from migration.
5. **Target mapping specification:** explicit source-to-target field mapping, canonical identity mapping, timestamp conversion rules, null handling, and duplicate policy.
6. **Uncertainty/quarantine report:** ambiguous rows, missing clocks, unmapped instruments, invalid contracts, conflicting duplicates, and unknown provenance.
7. **Rebuild dependency manifest:** ordered feature and regime builders, required source datasets, formula/classifier versions, warm-up and coverage requirements.
8. **Reconciliation report:** counts and hashes by source, target, dataset, instrument, expiry, interval, and trading date.

Do not infer exact table names, source authority, or field semantics from this plan. The inventory must be derived from the checked-out schema and active code at implementation time.

## 7. Migration execution protocol

Migration is performed against a closed, verified source snapshot and a new target file. It must not run against a database actively held by `kite_stream` or another writer.

### Phase 0 — Preflight (read-only)

- Record Git commit, configuration identity, data-root resolution, and migration tool version.
- Confirm no active writer owns the source snapshot.
- Create a consistent backup using the approved DuckDB ownership procedure.
- Verify the backup by reopening it read-only and checking expected schema and counts.
- Inventory source schemas, tables, columns, row counts, date ranges, and provider/source identity.
- Produce the field-level allowlist and exclusion/quarantine report.
- Resolve canonical instrument/contract identity mappings.
- Abort on unresolved critical schema drift or ambiguous source-vs-derived fields.

### Phase 1 — Build an isolated target

- Create a new target `market_data.duckdb` at a staging path using the current role-scoped schema.
- Do not overwrite or mutate the existing operational database.
- Apply only reviewed schema migrations.
- Record schema version and migration-run identity.
- Keep the target inaccessible to the live decision loop during staging.

### Phase 2 — Migrate source observations

- Read the source snapshot read-only.
- Migrate only approved provider-captured fields and the captured-RV exception.
- Preserve original source timestamps and receipt/capture timestamps independently.
- Normalize timestamps only under a documented, deterministic timezone contract; retain original values when available.
- Preserve original units and explicitly record any unit conversion.
- Resolve instrument/contract identity through the approved canonical mapping.
- Use deterministic source-observation identities and idempotent retry semantics.
- Do not synthesize missing bars, quotes, RV values, or source clocks.
- Record every migrated, rejected, quarantined, and duplicate/conflict outcome.

### Phase 3 — Rebuild features

- Run the current feature builders against the migrated source observations.
- Use the exact code/config/formula versions recorded in the rebuild manifest.
- Enforce completed-session/bar rules, warm-up, point-in-time cutoffs, and source availability.
- Rebuild current feature snapshots; do not import legacy feature snapshots.
- Preserve captured RV records separately from recomputed RV features.
- Fail the rebuild when required inputs are absent or invalid; do not silently downgrade to legacy logic.

### Phase 4 — Rebuild regimes

- Run the current canonical options-regime classifier using point-in-time eligible rebuilt inputs.
- Persist the required regime/classifier versions, as-of timestamps, input references, and component availability.
- Do not import or translate legacy daily regime labels.
- Do not publish a decision-eligible regime when any mandatory component is unavailable.
- Validate deterministic replay for a fixed input set and as-of timestamp.

### Phase 5 — Validate and stage publication

- Run schema, identity, timestamp, duplicate, provenance, coverage, freshness, and feature/regime validation.
- Compare source observation counts and hashes with target migrated counts and hashes.
- Reconcile captured RV observations independently.
- Verify feature and regime rebuild lineage and versions.
- Generate and verify the immutable market-state manifest and Parquet artifacts.
- Confirm that the previous published generation remains intact if validation fails.
- Keep the target staged until all acceptance gates pass.

### Phase 6 — Controlled cutover

Cutover is a separate, explicitly approved operation:

1. Stop the existing `kite_stream` process cleanly.
2. Confirm all writers have closed their connections.
3. Take a final source backup and record the cutover watermark.
4. Apply any approved delta captured after the staging snapshot, using the same idempotent mapping and validation rules.
5. Run final reconciliation and rebuild affected features/regimes.
6. Configure the target operational data root/path for the new store.
7. Start `kite_stream` as the sole market-data writer.
8. Verify fresh live observations, features, regimes, and snapshot publication.
9. Start `run_paper_loop.py` only after the published snapshot passes freshness and completeness checks.
10. Keep paper-only execution and monitor the system through the defined acceptance window.

Do not run old and new market-data writers concurrently against the same target. Do not let the paper loop open the mutable market-data database.

## 8. Data quality and reconciliation rules

The migration must prove all of the following:

- Every accepted target source observation maps to an identified source record or explicitly documented capture batch.
- No source record is silently dropped.
- No derived legacy feature or regime value enters the target as a current output.
- Duplicate handling is deterministic and conflicts are reported, not silently overwritten.
- Source time, exchange time, receipt time, capture time, and processing time are not conflated.
- Timezone and session conversion rules are explicit and reproducible.
- Instrument, expiry, strike, option side, interval, and provider identities are valid under current contracts.
- RV units, window, scaling and as-of semantics are consistent; captured RV counts and hashes reconcile.
- Missing historical coverage remains missing; no synthetic continuity is introduced.
- Rebuilt features and regimes can be reproduced from the exact migrated input set and code/config versions.
- Published snapshots contain only the validated target generation and are internally coherent.
- The paper loop fails closed on missing, stale, incomplete, or inconsistent snapshots.

Any failed reconciliation gate blocks cutover.

## 9. Rollback and recovery

- The original source database and pre-migration operational database remain unchanged and backed up.
- The new target is built separately; staging failure does not alter the current operational path.
- Before cutover, rollback means discard/quarantine the failed staging target and retain the previous operational path.
- After cutover, rollback requires stopping `kite_stream`, closing all target connections, restoring the previously verified database/path and matching snapshot generation, and restarting only after validation.
- Do not merge post-cutover target writes back into the legacy database by ad hoc SQL.
- Capture the cutover watermark and retain post-cutover provider evidence so any recovery/replay can be performed deterministically.
- A failed rebuild or publication must not replace the last known valid immutable snapshot pointer.

## 10. Acceptance gates

### Migration acceptance

- [ ] Source inventory and field-level mapping reviewed.
- [ ] Backup and restore verified.
- [ ] Target schema is current and role-scoped.
- [ ] Provider-captured observations reconciled by source and dataset.
- [ ] Captured live-stream RV observations reconciled independently.
- [ ] Legacy feature and regime labels excluded.
- [ ] Quarantined/unmapped records accounted for.
- [ ] Current features rebuilt with recorded versions and deterministic inputs.
- [ ] Canonical options regimes rebuilt with all required provenance.
- [ ] Missing inputs remain explicitly unavailable/incomplete.
- [ ] Immutable snapshot manifest and artifacts validate.
- [ ] Rollback procedure rehearsed against staging.

### Operational acceptance (separate gate)

- [ ] Actual `kite_stream` and `run_paper_loop.py` run concurrently as separate processes.
- [ ] Live observations continue advancing while the paper loop consumes snapshots.
- [ ] The paper loop consumes the latest complete, fresh snapshot.
- [ ] Stale, missing, partial, or inconsistent state blocks new entries.
- [ ] Decision and paper-order writes remain isolated in their respective stores.
- [ ] Restart, writer failure, snapshot recovery, and cleanup are verified.
- [ ] No legacy labels or fallback calculations enter decision inputs.
- [ ] Paper-only controls remain enforced.

Passing migration tests or synthetic replay does not by itself satisfy operational acceptance. Live broker execution is outside this plan and remains disabled.

## 11. Implementation work packages

The implementation should proceed sequentially, with one reviewed tranche at a time:

| Work package | Deliverable | Dependency |
|---|---|---|
| MD-MIG-01 | Source schema/table/column inventory and writer audit | None |
| MD-MIG-02 | Provider observation and captured-RV field-level mapping | MD-MIG-01 |
| MD-MIG-03 | Current target schema and isolated migration runner | MD-MIG-02 |
| MD-MIG-04 | Idempotent source-observation migration and reconciliation ledger | MD-MIG-03 |
| MD-MIG-05 | Feature rebuild orchestration and reproducibility tests | MD-MIG-04 |
| MD-MIG-06 | Canonical options-regime rebuild and point-in-time tests | MD-MIG-05 |
| MD-MIG-07 | Snapshot publication, validation, and rollback tests | MD-MIG-06 |
| MD-MIG-08 | Controlled data-root cutover and live operational acceptance | MD-MIG-07 |

No work package may silently widen its source-field allowlist or import legacy derived outputs. Schema changes and formula/classifier changes must be versioned and reviewed.

## 12. Explicit non-goals

This plan does not:

- Make Bronze the live feed to the decision engine.
- Require Bronze/Silver/Gold processing before a live decision cycle.
- Move decisions or paper orders into `market_data.duckdb`.
- Merge the three operational databases.
- Treat `market_state_history_v1` as a Gold decision artifact.
- Promote legacy daily regimes to canonical options regimes.
- Infer source authority from provider registration order.
- Synthesize missing provider history or fabricate source clocks.
- Enable Quack for operational use; it remains subject to its separate acceptance gate and disabled-by-default configuration.
- Authorize live broker orders or production trading.

## 13. Related contracts

- `docs/IMPLEMENTATION_CHARTER.md`
- `docs/OPERATIONAL_STORE_OWNERSHIP.md`
- `docs/P0_IMPLEMENTATION_CLOSURE.md`
- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`
- `docs/MEDALLION_ARCHITECTURE_DESIGN.md`

The option-stream Medallion migration is a separate evidence workflow. Its Bronze/Silver/Gold artifacts do not replace the operational source-observation migration or the live `market_data.duckdb` path.

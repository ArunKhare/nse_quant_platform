# Native Analytics Storage Reconciliation

> **Current-state reconciliation — 2026-12-11**  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`  
> Base inspected HEAD: `252c5929c5b41778b83f9ead6be3750d25601350`  
> The checked-in `config/settings.yaml` now sets `medallion.warmup.enabled: false`. The four versioned MTF policy definitions (1m, 15m, 60m and 4h), 60-second evaluation interval and five-instrument cycle limit are retained unchanged for review. The owner warmup evaluator therefore remains inactive under the checked-in configuration until empirical Silver-coverage review and explicit threshold approval are complete. The separate MTF Gold, VRP Gold, decision-context publication and Gold-coverage cycles remain independent and continue; they are not gated by the warmup evaluator switch. HAR-RV Gold also has an independent cycle but requires a realized-volatility policy, which is not configured. No realized-volatility warmup policy is configured.  
>  
> Warmup evaluation/checkpointing is distinct from Gold feature construction and paper-loop decision-context cache warmup. Environment variables and `.env` values override YAML; deployments must not set `MEDALLION__WARMUP__ENABLED=true` before approval.  
>  
> The legacy enriched option-stream Bronze-to-Silver/Gold path remains present in the owner, and the decision-context option-chain resolver still has a legacy cohort fallback. Native-only resolution and legacy producer retirement are not yet complete.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized.

**Historical status snapshot (2026-12-05; superseded by the 2026-12-11 reconciliation above):** MD-02 implementation and focused local Windows QA remain user-confirmed complete; operator execution of MD2-03..MD2-06 against the actual configured source inventory, parity/lineage reports and backup/restore roots remains separate and is not certified here. MD-03 includes owner-managed source resolution, scheduled Black-76 Gold publication, spot-feature and multi-timeframe Gold, HAR-RV Gold v2, exact-pinned native VRP Gold and the receipt-confirmed context-only paper consumer. The context-only consumer, relay and cache focused Windows QA was user-confirmed passed on 2026-12-04. New-entry eligibility remains false. The current context-only `DecisionLoop` blocks existing-position monitoring when complete fresh Gold leg coverage is unavailable; it does not fall back to legacy snapshot-history analytics. No sidecar retirement or writer cutover is authorized.  
**Working branch:** `chore/legacy-analytics-retirement-20261210`  
**Historical PR base:** `feat/md02-native-surface-integration`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md`, `docs/MARKET_DATA_MIGRATION_PLAN.md`, and `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`

## 1. Decision

The only approved final analytics database is `medallion.duckdb`. Its governed `gold` schema is the durable destination for rebuilt, versioned analytics. The `silver` schema retains normalized, validated, replayable source-linked evidence. The three target primary databases remain:

- `medallion.duckdb`: Bronze, Silver, Gold, audit, evidence evaluations and published point-in-time context.
- `decisions.duckdb`: decisions and the exact evidence/policy context consumed.
- `paper_orders.duckdb`: paper-order lifecycle.

No new analytics database is approved. Quack is optional transport; Redis is operational telemetry/coordination only. Neither is an analytics system of record.

## 2. Code-inspected storage inventory

| Family | Current implementation/storage | Current status | Consolidation destination |
|---|---|---|---|
| Native option-chain Bronze | `NativeIV30StorePaths` resolves `medallion.bronze.root_path/native_iv30/option_chain_bronze.duckdb`; table family is the generic Bronze event/audit schema with native snapshot codec and dedicated native recording obligations | Transitional dedicated store; live snapshots are also submitted through the durable Kite journal and imported to unified Bronze | Unified `medallion.duckdb` Bronze |
| Native IV30 surface Silver | `medallion.silver.root_path/native_iv30/surface_silver.duckdb`; `silver.s2_surface_variants`; contract `native-s2-surface-recording@1` | Dedicated audited, immutable surface recording; exact observation ID + SHA-256 replay | Unified `medallion.duckdb` Silver |
| Native IV30 decision provider | `NativeSurfaceIV30Provider` reads exact configured pins through `NativeIV30StoreOwner`; replays the surface against Bronze and checks underlying/decision contract | Active exact-pin reader; no latest-row discovery; missing/invalid evidence fails closed | Read-only exact-pin reader over unified Bronze + Silver |
| Enriched option-stream Bronze | Sidecar path from `option_stream_bronze_path(settings)`; owner validates and copies exact event/envelope/payload into unified Bronze | Bounded, audited live and historical migration receipts implemented; source remains read-only for rollback; user-confirmed focused QA passed | Unified `medallion.duckdb` Bronze, retaining `live-option-stream-snapshot@2` and `live_provider` origin |
| Option-stream Silver | `MedallionCaptureConsumer` initializes the existing `silver.option_stream_*` schema in `medallion.duckdb` and normalizes exact-pinned live Bronze payloads on the owner connection | Unified owner integration implemented; user-confirmed focused QA passed | Unified `medallion.duckdb` Silver |
| Option-stream Gold | `MedallionCaptureConsumer` initializes and builds existing `gold.option_chain_feature_*` tables on the same owner connection | Unified owner integration implemented; feature context and audit lineage retained; publication/decision eligibility remain false | Unified `medallion.duckdb` Gold |
| Research Black-76 surface | `research_gold_black76.py` builds `research-gold-black76-surface@1` documents and has deterministic replay; `research_gold_black76_store.py` persists immutable audited artifacts | Native source/reference resolution and durable per-underlying/source-snapshot scheduling are wired through the Medallion owner and `medallion_audit.research_gold_black76_schedule`. Decision-context still has a separate legacy cohort fallback and shared `option_chain_gold_schedule` coupling; native-only consumer resolution is not yet complete. | Unified Gold artifact writer/reader contract |
| Black-76 standalone research artifact table | Earlier design discussions referenced `gold.duckdb` / `gold.research_black76_surface_artifacts` | Exact writer, schema, and current branch consumer were not verified in this inspection; do not assume this is active or migrate/delete it without path-level inventory | Reconcile actual file/table before migration; then migrate eligible artifacts to unified Gold |
| Remaining analytics (surface/skew/term, regimes) | Existing modules and stores require a complete writer/reader inventory before cutover | RV/HAR-RV Gold v2 and exact-pinned VRP Gold implementations are committed; QA pending | Unified Gold, reusing canonical calculation kernels |

## 3. Important implementation findings

### 3.1 Native IV30

- `native_iv30_store.py` retains the transitional dedicated Bronze/Silver owner and also exposes `configured_medallion_native_iv30_provider` for exact-pin read-only access to unified `medallion.duckdb`.
- `medallion_native_option_chain_bronze.py` verifies journal-imported native observations against the session receipt, segment batch, immutable input artifact, parent/child audit jobs, event/envelope hashes, codec and source-label pins.
- `native_surface_recording.py` supports both the legacy separate-store mode and the Medallion-owner shared-connection mode (`persist_medallion`, `replay_medallion`). The latter writes the immutable audited surface to `silver.s2_surface_variants` without opening a competing writer.
- `MedallionCaptureConsumer` selects exact source snapshot cohorts, resolves the governed calendar, matched forward and frozen RBI rate, records the surface under its existing owner connection, and can publish a validated receipt through the optional native-surface Quack boundary.
- The paper-loop runner consumes the owner-published surface through authenticated Quack when enabled. The exact-pin DuckDB provider remains a read-only factory and must not be used to bypass the active writer lock.
- `docs/NATIVE_INTERNAL_CM_IV30_DECISION_INTEGRATION.md` retains the exact-pin, causal timestamp, 300-second freshness and fail-closed contract. No live-order authority is introduced.

**MD-02 implementation:** `native_iv30_migration.py` now migrates the dedicated native snapshot Bronze and immutable S2 Silver recordings into the unified Medallion owner. It verifies source audit/recording fingerprints, preserves event/envelope/payload identities and source clocks in durable receipts, imports immutable surface bodies with their original observation IDs/digests, and requires old/new replay result parity. `medallion_native_option_chain_bronze.py` now supports receipt-backed replay of these migrated legacy snapshots without misclassifying them as live capture-journal sessions. The owner-locked CLI is `scripts/migration/migrate_native_iv30_sidecars_to_medallion.py`. `scripts/migration/inventory_medallion_sources.py` inventories explicitly declared DuckDB/artifact source families, including the MD-01 capture journal and the separately governed captured-RV market-state snapshot source. Legacy daily-RV and underlying-IV SQL outputs are excluded source-table evidence, not required Bronze families. `scripts/migration/reconcile_medallion_source_families.py` is now scoped to native IV30 Bronze/S2 Silver replay reconciliation only. The historical option-stream Bronze/Silver/Gold reconciliation dependency was retired after the operator confirmed historical provider observations and captured RV were migrated and the enriched analytics path was retired. See the superseding completion note in `docs/MD02_COMPLETION_TRANCHE.md`.

**Remaining native IV30 acceptance:** Run the native IV30 migration/reconciliation only when the dedicated native Bronze/S2 Silver source stores are still present and their migration receipts require verification. Retain reports and complete backup/restore and rollback rehearsal before any sidecar retirement. Historical option-stream source-family reconciliation is complete per the operator's 2026-12-12 confirmation and is not part of this command.

### 3.2 Option-stream analytics

- `MedallionCaptureConsumer._open_store` initializes the existing option-stream Silver schema and Gold feature schema in `medallion.duckdb`.
- The owner reads the dedicated enriched option-stream Bronze database read-only and validates each source event using the existing live Bronze reader, including payload hash, exact envelope, original batch fingerprint, source audit command and successful audit clock sequence.
- It reconstructs the original `BronzeEvent` and appends the same capture-event ID, envelope hash, source/session/record identity, received clock, payload bytes, payload format and `live_provider` origin to unified Bronze. It does not re-encode or relabel the enriched snapshot as native raw option-chain data.
- `medallion_audit.option_stream_bronze_migrations` records source batch key/fingerprint, source first-write audit job, source recorded-at clock, source ingest sequence and batch commit clock, target batch key/fingerprint/job, migration audit job and status. The source sidecar remains read-only.
- Migration and downstream normalization are bounded per owner cycle. A durable migration receipt prevents duplicate copies after restart; missing Silver/Gold work is resumed from the same source payload and exact recording fingerprint. Conflicting event identities remain visible in Bronze and are not normalized into Silver.
- Silver normalization reuses `build_silver_snapshot`; Gold feature generation reuses `build_option_chain_features`. Both write through the existing owner connection and preserve the existing Silver revision IDs, audit jobs, Gold feature IDs and replay behavior.
- `decision_eligibility_asserted=false` remains embedded in the Gold feature context.
- `scripts/run_option_stream_medallion.py` remains a transitional standalone compatibility worker for rollback/diagnostics only. It must not run concurrently with the unified owner against the same source Bronze because it writes its own Silver/Gold sidecars. The production owner path is the `MedallionCaptureConsumer` integration.

**Remaining:** The live and historical sidecar-to-owner Bronze import paths are implemented and user-confirmed focused QA passed. The sidecar remains the upstream capture destination until the Kite writer itself is migrated to the durable intake route. The read-only reconciliation utility is implemented and QA passed, but must still be run against the complete operator-supplied source set. the legacy-to-unified option-stream Silver/Gold parity test and read-only reconciliation utility are implemented, but the combined report must still be run against every actual sidecar. Backup/restore, rollback rehearsal and retirement gates remain open. Do not delete or redirect those stores until those gates pass.

### 3.3 Research Black-76

- `research_gold_black76.py` consumes source-linked research observations plus exact calendar, forward and rate artifacts and builds the canonical `research-gold-black76-surface@1` document using the existing Black-76 kernel.
- `research_gold_black76_store.py` already provides immutable audited publication and exact as-of retrieval; it validates the candidate by replay and preserves `decision_eligibility_asserted=false`.
- The Medallion owner initializes this existing store in the unified `gold` schema on its single writer connection.
- `MedallionCaptureConsumer.build_and_publish_research_black76` now performs one bounded build/publish operation while holding the owner lock and using the existing Medallion connection. It delegates calculation to the canonical builder and publication/replay to the audited immutable store; it does not open another writer or select latest source/reference rows.
- `MedallionCaptureConsumer.retrieve_research_black76_as_of` now serializes exact artifact retrieval under the owner lock, closes the writer connection before opening a read-only connection, and delegates digest, audit, canonical replay and availability-time checks to the existing Gold store.
- The operation requires the caller to supply the Research Gold source artifact, its exact SHA-256, the exact calendar/forward/rate artifact bytes and hashes, snapshot clock and policy. This deliberately prevents implicit source/reference selection while the upstream option-stream/reference source consolidation is incomplete.
- The persisted artifact remains research-only: `decision_eligibility_asserted=false`. Gold availability is not publication to a decision context and does not create paper-loop eligibility.

**MD-03 reconciliation (2026-12-02):** The Medallion owner continuously migrates/builds option-stream Silver and versioned Gold feature records; native option-chain snapshots are projected into Silver; the owner acquires and normalizes RBI, NSE expiry-calendar and Kite matched-forward reference evidence; and native S2 surfaces are recorded with exact Bronze/reference pins and session-frozen RBI-rate provenance. The owner now constructs a Research Gold source artifact from the exact native Bronze cohort only after verifying its byte-identical audited Silver snapshot projection, every normalized quote row, quote count/revision and successful Silver normalization job. Both Bronze recording pins and Silver revision/job pins are retained. The owner resolves the exact calendar/forward/frozen-rate artifacts in the same owner cycle and invokes the immutable Black-76 Gold store through the existing owner connection. The new durable schedule is keyed by underlying/source snapshot and records successful publication, exact retry, fail-closed block and retryable failure. The Black-76 build accepts causal source observations earlier than valuation as-of only within the configured freshness bound; original quote clocks and source pins remain retained. Focused regression tests were added; local Windows QA has not yet been executed for this tranche.

The remaining MD-03 closure work is broader than this native Black-76 path: (1) the option-stream Gold feature contract explicitly does not publish a decision bundle; (2) native S2 surface recordings remain Silver evidence and are not part of a common Gold publication; (3) complete Gold coverage for the approved spot/candle, multi-timeframe, RV/HAR-RV, VRP and regime families is not yet demonstrated; and (4) there is no atomic published context binding all required Gold builds, regimes, evidence evaluations, policy/strategy versions, quality/freshness and market-as-of/knowledge-cutoff clocks for the decision loop and dashboard. Do not introduce another pricing kernel, writer, implicit latest-row selection or eligibility escalation.

## 3.4 Legacy analytical retirement boundary — authoritative MD-03 rule

The legacy analytical system is being retired. Historical migration is limited
to source observations that cannot be reconstructed from the target capture
path and have explicit provenance:

- provider-captured market observations/candles required as Bronze/Silver
  source history; and
- RV observations captured at option-stream time, preserved as source
  observations with their original event/as-of clocks, receipt/recording
  clocks, provider/capture identity and exact payload lineage.

No legacy-derived feature, indicator, regime, IV, VRP, or Gold bundle output is
a migration input or an authoritative target artifact. In particular,
`legacy_daily_rv.py` and its Bronze/Silver/Gold adapters, together with
`legacy_underlying_iv.py` and its Bronze/Silver/Gold adapters, were removed in
PR #19. Their source SQL tables remain untouched and are excluded from target
migration. `legacy_spot_features_gold.py` and `legacy_market_regimes_gold.py` remain
reference-only during the transition; their persisted outputs are not copied
into target Gold. The legacy spot-candle SQL snapshot/reconciliation adapter
has been retired; canonical provider-captured candles continue through the
provider-neutral Bronze/Silver path. The research-only
legacy bundle is not a target decision-context dependency.

The target calculation path is exclusively:

```text
approved provider source observations + option-stream-time RV captures
    -> Bronze (immutable source payloads and capture lineage)
    -> Silver (canonical validated provider observations/candles)
    -> Gold (native, versioned calculations from exact Silver/source pins)
    -> atomic point-in-time decision context
```

Spot candles, spot features, multi-timeframe features, daily RV/HAR-RV, IV30,
VRP and market regimes are calculated by governed Medallion-native builders.
A legacy formula may be inspected as historical reference, but its output,
stored feature value, or regime label must not be treated as native truth.
Any reused methodology must be re-expressed as a versioned native calculation
with explicit inputs, availability clocks, quality rules and deterministic
replay. Missing source history remains missing; no legacy Gold backfill,
synthetic candle, interpolated feature or inferred regime may conceal it.

The captured RV observations are retained as observations, not silently
substituted for recalculated daily RV. A native RV build must distinguish
captured RV inputs from independently recomputed RV outputs and pin both
lineages where both are used. VRP may consume only the approved native,
point-in-time IV30 and RV artifacts. Regime classification must consume
versioned native Gold features and its explicit regime policy/version.

Decision eligibility remains false until all required native Gold families
are complete, causally available, quality-validated, exactly replayable and
bound into the atomic context publication. This boundary does not authorize
writer cutover, source deletion, sidecar retirement or live execution.

### Native spot-feature Gold implementation (QA passed)

`medallion_spot_features_gold.py` now defines the first native spot-feature
Gold builder (`medallion-spot-features-gold@2`) with a version-checked schema. It reads only canonical `silver.market_candles_1m` provider
revisions, selects revisions recorded by the market-as-of/knowledge-cutoff,
requires 50 complete regular NSE sessions, and refuses to publish when any
selected session has a missing, duplicate or out-of-grid minute. It derives
versioned daily SMA-20/SMA-50, SMA-seeded EMA-20, five-session momentum,
annualized sample-standard-deviation 21-session realized volatility, Wilder
ATR-14 and RSI-14, daily range, current volume versus the prior 20-session
average, and a volume-weighted typical-price proxy (not trade VWAP). The immutable reader validates payload/manifest hashes and build identity;
its replay path recomputes the exact as-of Silver view without publishing a new
artifact. Exact Bronze capture event/envelope/session/source-record identity,
Silver revision/payload identity, source receipt/recording clocks and source
job IDs are retained in the immutable source manifest. Gold writes are owned
by `MedallionCaptureConsumer`, use a durable bounded per-instrument schedule,
and remain explicitly decision-ineligible.

The focused and full QA gates, including Ruff, mypy and pytest, were user-confirmed
passed on 2026-12-01 after the replay datetime narrowing correction. The builder
is only the spot-feature family; it does not close MD-03 or authorize
decision-context publication.

### Native multi-timeframe Gold implementation (QA passed)

`medallion_multi_timeframe_gold.py` adds immutable native multi-timeframe
feature publication from exact as-of `silver.market_candles_1m` revisions.
The builder uses the existing NSE-session-anchored resampler and only the
explicitly supplied `1m`, `15m` and/or `60m` intervals; it never infers or
adds another timeframe. It requires 60, 16 and 61 completed buckets
respectively, rejects incomplete session source grids, verifies the canonical
source payload against its Silver projection, and pins source observation,
revision, capture event/envelope, session/record, payload and receipt/recording
clock/job identities. The artifact includes trend, relative change, momentum,
SMA/EMA, ATR, RSI and latest completed-bar OHLCV summaries where the required
history exists. Schema-version checks, immutable publication, integrity-checked
reading and exact as-of replay are implemented. The original `as_of` clock is
persisted separately from the maximum source knowledge clock so replay uses the
same availability boundary.

The Medallion owner initializes the Gold store and runs a bounded durable
schedule using only the timeframe scopes explicitly configured under the
existing `multi_timeframe_trend` warmup policies. No second writer or
analytics database is introduced. Decision eligibility remains false. Focused
regression tests cover publication/replay/idempotency, source-gap rejection,
unsupported intervals and payload tampering. The user confirmed focused and
full QA/tests passed on 2026-12-01. This tranche does not close MD-03 or
authorize context publication.

### Native calibrated daily RV / HAR-RV Gold implementation (QA pending)

`medallion_har_rv_gold.py` now publishes
`medallion-har-rv-gold@2` in separate immutable v2 schema/build tables,
leaving the earlier v1 artifacts and schema untouched. It recomputes daily
realized variance from exact-as-of canonical `silver.market_candles_1m`
revisions using the existing methodology: 5-minute intraday squared log
returns plus the squared overnight return. The 252-session HAR model forecasts
30-calendar-day / 21-session annualized realized volatility.

The v2 build requires 325 complete regular NSE sessions: one predecessor
session for the first overnight return and 324 daily RV observations. This
provides 30 chronological rolling-origin forecast-error calibration samples
after the 252-session training window, 22-observation HAR history and
21-session forecast horizon. The existing calibration kernel and
`har_rv_30d_calibration_v1` version are reused; its 90th-percentile absolute
annualized-variance forecast error is retained as the conservative VRP margin.
Insufficient source coverage, an unavailable forecast, or ineligible
calibration fails closed and does not publish a calibrated artifact.

The immutable Gold artifact retains the daily RV series, 21-session
annualized realized-volatility measure, HAR forecast and calibration
diagnostics, exact per-minute Silver source/revision/capture/payload/receipt/
recording/job pins, source manifest, and separate market-as-of, as-of,
knowledge-cutoff, evaluation and publication clocks. Exact replay and reader
integrity checks remain mandatory. Legacy captured RV is never substituted
for recalculated native RV and remains provenance-only.

The owner schedule remains bounded by the existing `realized_volatility / 1d`
instrument policy and the same unified Medallion writer. No new database,
writer or calculation kernel is introduced. The calibrated HAR forecast itself
remains diagnostic-only; VRP may use it only after the separate calibration
gate passes. Local Windows Ruff, mypy, focused pytest and full pytest are
pending for this v2 extension.

### Native VRP Gold implementation (QA pending)

`medallion_vrp_gold.py` publishes immutable
`medallion-vrp-gold@1` artifacts in unified `gold.vrp_builds`. The owner API
`build_and_publish_native_vrp` requires explicit exact pins for the native
Silver IV30 observation ID/SHA-256 and the calibrated HAR-RV Gold build ID.
It does not discover a latest surface or latest HAR build.

The IV30 input is read through
`native_surface_recording.read_recording_metadata_owner` and replayed with
`replay_medallion_owner` against retained Bronze on the existing owner
connection. The existing `resolve_replayed_internal_iv30` contract verifies
`internal_cm`, Black-76 kernel identity, exactly 30-day constant maturity,
causal source/receipt/surface clocks, expiry interpolation bracket, market
reference lineage and the 300-second freshness limit. The recording's
successful audit-event clock is also required to be no later than VRP as-of.
India VIX, near-expiry ATM IV and unpinned Research Gold candidates are not
accepted as substitutes.

The RV input must be the exact calibrated HAR-RV v2 build for the same
underlying. The builder checks the HAR method/version/horizon/measure,
30-sample walk-forward calibration eligibility, forecast-error margin,
daily-close freshness and source/publication availability clocks. It reuses
`evaluate_variance_risk_premium` without changing the existing formula,
strict threshold comparison or calibration-margin rule. The effective
minimum VRP is the configured minimum plus the calibrated 90th-percentile
forecast-error margin.

Each immutable VRP record stores both exact input pins, source/recording
identity, model/calibration versions, policy, IV/RV values, VRP and gate
diagnostics, market-as-of, knowledge-cutoff, evaluation and publication
clocks, payload digest and audit job. Reader integrity, publication-audit
verification, idempotency and exact replay are implemented. A passing
`gate_passed` is an evidence result only: `publication_asserted=false` and
`decision_eligibility_asserted=false` remain mandatory. This tranche does not
publish an atomic decision context, change paper-loop consumption, authorize
execution, or close MD-03. Local Windows Ruff, mypy, focused pytest and full
pytest remain pending.


## 4. Required unified Gold artifact contract

Each persisted analytics build must retain, at minimum:

- immutable artifact/build ID and artifact contract/version;
- analytics family and canonical kernel/calculation version;
- exact Silver revision IDs and content hashes;
- exact Bronze source pins where the calculation depends on source observations;
- exact reference evidence pins (calendar, rates, forwards, instrument master, policy/config);
- instrument/underlying and contract scope;
- event/as-of time, source receipt/durable clocks where available, and Gold `published_at`;
- canonical payload bytes, payload SHA-256 and deterministic replay identity;
- audit job ID, actor, code revision, parent/child lineage and terminal state;
- quality/completeness/freshness state and explicit unavailable/rejection reasons;
- `decision_eligibility_asserted=False` unless a separately approved eligibility contract explicitly authorizes otherwise.

The Gold persistence API must be idempotent for exact retries, preserve conflicting variants/quarantine, never overwrite an immutable artifact, and never select a latest row implicitly. Publication is a separate atomic step that pins the exact Gold build IDs and point-in-time knowledge cutoff. Gold presence alone must not grant decision eligibility.

## 5. Analytics warmup contract

Live analytics warmup is independent of Gold production. Validated Silver/source
observations initialize analytics; Gold stores governed analytical outputs and
publication artifacts only after calculation. Gold presence is not a warmup
precondition and warmup completion does not grant decision eligibility.

The initial deterministic contract is implemented in
`src/nse_quant/data_platform/analytics_warmup.py`:

- Versioned policy identity and canonical policy hash.
- Instrument/timeframe-scoped source evidence with exact source pins, valid
  observation counts, history-window bounds, freshness, maximum observed gap,
  quality result and dependency states.
- Explicit states: `COLD`, `WARMING`, `READY_OBSERVATION`, `READY`,
  `DEGRADED` and `INVALIDATED`.
- `READY_OBSERVATION` means the source window is adequate; `READY` additionally
  requires all declared analytics dependencies to be `READY`.
- A canonical checkpoint payload binds policy hash, evidence hash, source pins,
  scope, state and evaluation clock.
- Durable storage is implemented in
  `src/nse_quant/data_platform/analytics_warmup_store.py`. The single
  `MedallionCaptureConsumer` owner initializes the `analytics_warmup` schema
  inside `medallion.duckdb`; no second database or writer is introduced.
- Checkpoints are immutable, SHA-256 addressed records. A per-scope head is
  advanced with compare-and-swap against the expected prior checkpoint. Audit
  attempts use the existing `medallion_audit` ledger. Exact retries retain a
  separate audit attempt without duplicating the checkpoint.
- Restart restoration reads the committed scope head, verifies the checkpoint
  hash and successful audit lineage, and requires the caller to supply the
  expected policy hash and exact source pins. Missing heads return no checkpoint;
  dangling, tampered, unaudited or mismatched records fail closed.
- The RV/HAR-RV family adapter in
  `src/nse_quant/data_platform/medallion_har_rv_warmup.py` reads point-in-time
  canonical provider 1m Silver revisions, requires 275 complete regular NSE
  sessions to produce 274 daily realized-variance observations, and binds
  each complete session to a SHA-256 manifest of its exact source
  observation/revision/payload identities. It evaluates the generic warmup
  policy and optionally persists its checkpoint through the existing audited
  compare-and-swap store. Focused QA was user-confirmed passed on 2026-11-30.
- The multi-timeframe family adapter in
  `src/nse_quant/data_platform/medallion_multi_timeframe_warmup.py` evaluates
  only explicitly requested 1m/15m/60m/4h scopes from exact as-of Silver revisions
  using the existing NSE-session-anchored resampler. It enforces 60/16/61/16
  completed buckets respectively (4h uses 240-minute session-anchored bars),
  validates source-minute quality and
  every exchange session spanned by the selected history, pins each validated
  session manifest, and optionally persists one audited checkpoint per
  timeframe. Maximum-gap policy is measured within each NSE session; overnight,
  weekend and configured market-closure intervals are not treated as missing
  intraday observations. Its focused QA was user-confirmed passed on 2026-11-30.
- HAR-RV forecasts remain diagnostic-only. Both adapters leave decision
  eligibility false; Gold publication and point-in-time decision-context
  admission remain separate gates.

The evaluator deliberately does not read or write Gold and does not calculate
family-specific indicators. Family-specific adapters must derive its evidence
summary from validated Silver records and preserve the exact revision pins.
A count-only warmup is insufficient: adapters must supply verified coverage,
quality and clock evidence.

## 5.1 Medallion-native live market Silver — initial implementation

The Medallion store owner now normalizes sealed-session
`kite_decoded_tick_json@1` Bronze events into
`silver.market_observations` in the same `medallion.duckdb` file.
Normalization runs only after the session's Bronze segments have been
committed, under a child audit job of the session-ingestion job. Sessions with
conflicting capture-event variants are not normalized.

The versioned Silver contract retains the exact capture event, envelope and
payload hashes, session/record identity, instrument token, source exchange
clock, receipt clock, decoded price/OHLC/volume/OI fields and exact source
payload bytes. Source revisions are deterministic. Existing rows are immutable:
an identical retry is idempotent and a conflicting revision fails closed.
The schema explicitly records `publication_asserted=false` and
`decision_eligibility_asserted=false`.

This is the tick-observation Silver layer only. It is not a canonical
candle/bar dataset and must not be used directly as RV/HAR-RV or multi-timeframe
warmup evidence, Gold publication or paper-loop decision context. The canonical
provider 1m candle path is implemented separately in section 5.3. Both warmup
adapters read only that provider-captured 1m candle Silver dataset; tick Silver
remains excluded. Derived-candle persistence remains pending.

### 5.2 Source-aware provider candle intake — journal foundation

The durable Kite journal now records the source identity at the session and
event-envelope levels. Existing `kite_websocket` sessions retain their original
default identity. A dedicated `kite_rest_historical` session can preserve exact
provider-candle payload bytes through the same bounded worker, fsynced segment,
acknowledgement, sealed-session verification and Medallion Bronze ingestion
contracts. The consumer reconciles conflicts within the session's declared
source and does not run the WebSocket tick normalizer against historical-candle
payloads.

This section records the journal-only milestone and is superseded by section
5.3. The provider poller and `silver.market_candles_1m` normalizer are now
implemented. Session-aware resampling and both family warmup adapters are
implemented (RV/HAR-RV and multi-timeframe warmup QA user-confirmed accepted on 2026-11-30).
Restart cursor recovery and durable completeness-policy governance remain
open.

### 5.3 Provider-captured 1-minute candles — first end-to-end tranche

`kite_stream` now owns a separate, audited `kite_rest_historical` capture session
for provider-returned 1-minute candles. It journals a deterministic JSON
representation of each decoded Kite REST candle (not raw HTTP response bytes),
with the provider candle timestamp, NSE symbol/token/interval reference, and
`historical_import` origin. A bounded asynchronous journal worker applies
backpressure for larger historical warm-up ranges. The owner polls the Kite
historical 1-minute endpoint for completed candles. It fingerprints a bounded
overlap window, submits new candles and changed provider revisions, and skips
unchanged repeats. The high-water timestamp and recent fingerprints are
in-process only; they are not restart-durable.

The Medallion consumer validates source/origin, envelope and payload hashes,
provider instrument identity, 1-minute interval, candle/exchange clock
agreement, OHLC consistency and volume/OI before writing
`silver.market_candles_1m`. Silver identity is stable across capture sessions
(`source_observation_id` from provider instrument and candle timestamp), while
`revision_id` preserves distinct provider payload revisions. Exact duplicate
revisions are idempotent. Publication and decision-eligibility flags remain
false. Tick-derived `silver.market_observations` remain a separate dataset and
are not used as canonical candle input.

Session-aware validation and higher-timeframe resampling are now implemented
in `market_data/session_candle_resampler.py`. The expected minute grid is
anchored to the configured NSE session open, represented as UTC instants, and
excludes the session close. Gaps, duplicates, conflicting revisions and
out-of-session bars are explicit quality findings. A higher-timeframe bucket
is emitted only when every expected source minute is present exactly once;
affected buckets are omitted and partial final buckets are never emitted.
The Medallion reader selects latest revisions as of an explicit aware timestamp
and returns exact source observation/revision/payload pins for downstream
lineage. A multi-session history adapter now applies the same session contract
to legacy research evidence inputs, resolving the calendar from the store's
governed settings and requiring each 1-minute source candle to have completed
by a strict as-of clock: a source minute is eligible only when its
end timestamp is earlier than the decision timestamp. For an in-progress
session, quality coverage is clipped to fully elapsed exchange minutes;
future and boundary-equal minutes are not reported as gaps, while prior
sessions retain their full expected grids. The
multi-timeframe trend, technical-indicator,
volume-flow and market-structure evidence plugins now use this adapter instead
of UTC wall-clock buckets. Each timeframe result carries a source-quality
summary (missing, duplicate, conflicting and out-of-session minute counts)
separate from indicator completeness. Market-structure opening range is
anchored to the configured session open and reports completeness in source
minutes. The older UTC resampler remains available for
non-migrated legacy consumers, including the offline spot-feature builder.
Holiday closures and special sessions are supplied through governed
`trading_calendar` settings; the application does not yet fetch or certify
official NSE calendar updates. Derived bars are not persisted to Silver/Gold,
and restart cursor recovery and exchange holiday-data governance remain
pending. RV/HAR-RV and multi-timeframe warmup QA are user-accepted as of
2026-11-30. Both adapters compute source-backed warmup state and can persist
audited checkpoints; neither publishes Gold or grants decision eligibility.
The governed `medallion.warmup` configuration is now connected to the existing
Medallion owner. The owner evaluates only explicitly configured instruments
and family/timeframe policies, applies a persisted per-instrument cadence and
per-cycle instrument bound, and advances each checkpoint through the existing
audited compare-and-swap store. The cadence survives owner restart in
`analytics_warmup.runtime_schedule`. The production setting remains disabled
until the operator explicitly configures and enables a reviewed scope. The
runtime integration is implemented but still requires focused and full QA.

## 6. Sequential implementation order

No parallel implementation. Complete and validate each stage before advancing:

1. **Warmup foundation and owner integration:** deterministic policy/evaluator,
   Medallion-owned durable checkpoints, HAR-RV and multi-timeframe source
   adapters, explicit scope/policy configuration, and bounded owner execution
   are implemented. Retain its separate owner-runtime acceptance gates.
2. **Native IV30 Bronze/Silver sidecar consolidation:** the receipt-backed
   Bronze importer, exact-pin replay compatibility, immutable S2 surface
   import, and old/new surface parity checks are implemented. Run them against
   the inventoried operator sidecars and retain the migration/reconciliation
   reports. A provider configuration change or writer cutover is a separate
   approved operation.
3. **Option-stream source consolidation:** live and historical enriched Bronze
   import paths, same-owner Silver/Gold processing, legacy-vs-unified semantic
   parity tests, and read-only reconciliation are implemented. Run the
   combined reconciliation against every actual live and historical sidecar.
   Do not run the standalone compatibility worker concurrently with the owner.
4. **Black-76 Gold scheduling:** the immutable writer/reader and owner-managed
   bounded build/retrieval are implemented. Next wire exact source-artifact
   retrieval and exact reference evidence resolution from governed unified
   Silver, then add durable cadence/cursor recovery.
5. **Analytics inventory completion:** reconcile every RV/HAR-RV, VRP, skew/term,
   regime, spot/multi-timeframe and contract-Greek writer/reader against the
   unified Gold dataset registry.
6. **Publication and consumers:** publish atomic point-in-time Gold context;
   migrate paper-loop and dashboard readers to the same published context.
   Decisions DB records consumed pins; it does not duplicate Gold analytics.
7. **Retirement:** retire standalone analytics stores only after path/table/row
   inventory, rebuilt artifact reconciliation, consumer cutover, rollback
   acceptance and operator-approved retention.

## 7. Acceptance gates

- One Medallion store-owner process is the only writer to `medallion.duckdb`.
- Kite capture remains non-blocking and does not write Silver/Gold.
- Native IV30 exact-pinned replay reproduces the same complete result and audit lineage before and after migration.
- No latest-row lookup, source fallback, pin relaxation, audit bypass or eligibility escalation.
- Exact retries are idempotent; conflicting immutable variants remain visible and quarantined.
- Restart/recovery and partial-session replay are covered.
- Gold builds pin all exact inputs, kernel/config versions and point-in-time clocks.
- Warmup is evaluated from validated Silver/source evidence without a Gold dependency; checkpoint restoration verifies exact policy and source pins.
- Publication is atomic and independent from calculation completion.
- Paper-loop and dashboard read only published point-in-time context; decisions record consumed IDs/hashes.
- Focused tests, Ruff, mypy and full pytest pass on the user's Windows environment; live operational acceptance remains separate.
- No source store is deleted or redirected before the migration and rollback gates are accepted.

## 8. Current status

Live and historical enriched option-stream source events now have bounded owner-managed import paths into unified `medallion.duckdb` Bronze. Exact event/envelope/payload identity, source batch/audit lineage and source clocks are preserved in durable migration receipts. Silver and Gold are built on the same owner connection. The read-only Bronze inventory reconciliation utility verifies source/target event identity, payloads, batch lineage and migration receipts. User-confirmed focused QA passed for live import, historical import and reconciliation on 2026-12-01. The source sidecars remain read-only for rollback; the standalone option-stream worker must not run concurrently with the unified owner.

The live native option-chain journal integration and the owner-managed native IV30 sidecar migration/replay path are implemented. The inventory and combined reconciliation utilities are also implemented, including option-stream Bronze reconciliation, option-stream Silver/Gold semantic parity and native IV30 Bronze/Silver replay parity. Actual source-file migration and complete inventory/reconciliation reports remain operator-run acceptance gates; backup/restore and rollback acceptance remain open. No source deletion, sidecar retirement, writer cutover or decision-eligibility change is authorized.

## Live paper-loop decision-context cutover guard (2026-12-02)

The live `run_paper_loop.py` now reads only receipt-confirmed immutable
contexts through the existing `medallion_decision_context_relay.read_received_contexts`
interface. The reader selects a context for the configured symbol only when
its `market_as_of` and `knowledge_cutoff` are no later than the decision clock
and its market age is within the configured runtime freshness limit. It does
not open `medallion.duckdb` and does not read Bronze or Silver.

The existing relay contract explicitly requires
`decision_eligibility_asserted=false`. Accordingly, `DecisionLoop` audits the
received bundle identity and fails closed for new entries when context is
missing, stale, or not decision-eligible. With no open positions, this gate now
runs before `SpotFeatureService`, feature availability, legacy feature stores,
or evidence plugins are read; the audit records
`legacy_analytics_read=false`. When positions are already open, the loop first
tries the exact Gold context path described below. If complete, fresh quote
marks cover every open leg at the position expiry, it monitors and evaluates
exits from that immutable context and records `legacy_analytics_read=false`.
If the context is missing, incomplete, stale, or does not cover every leg, the
existing legacy monitoring path remains a compatibility fallback; the later
entry gate still blocks new proposals and records `legacy_analytics_read=true`.
Isolated replay and legacy compatibility runners without the live context
provider retain their existing behavior.

The decisions audit now projects exact immutable context pins without copying
the full Gold payload: bundle ID/hash and publication sequence, market and
knowledge clocks, feature-set version, each member build/version/payload hash,
source-manifest hash, job ID and source pins, plus evidence registry version,
policy snapshot ID/hash, strategy version ID, policy identity and per-family
evaluation IDs/hashes/source pins/roles. This provides an inspectable record of
the context considered by the live consumer even while it remains ineligible.

A read-only `medallion-strategy-context-adapter@1` now validates and projects
the six Gold families into one strategy-facing observation document:
- option-chain aggregate spot/expiry/ATM-IV/PCR/OI/expected-move fields become
  the option-market feature projection;
- spot Gold daily close/realized-volatility and multi-timeframe Gold interval
  features remain separate contextual inputs;
- HAR-RV retains its diagnostic-only and non-gate-eligible semantics;
- VRP retains its native gate result as evidence, not as independent trading
  authority;
- institutional regime retains availability/label/reason as classified context.

The adapter checks exact family scope, member-level false eligibility,
source build/evaluation/policy pin coherence, symbol coherence, and
point-in-time clock awareness/order. It maps Gold metrics into the canonical
`MarketFeatures` model without treating HAR-RV's diagnostic forecast as a
gate input. Its output always sets
`decision_eligibility_asserted=false` and `execution_ready=false`.

To support safe existing-position valuation, option-chain Gold is now versioned
as `option_chain_features@2`. Its feature context carries a complete-or-explicitly
incomplete quote-mark projection with instrument token, trading symbol,
expiry, strike, option type, lot size, LTP, bid/ask, volume, OI, IV/Greeks,
source timestamp and quality status. These are projected from the exact
normalized Silver revision; Bronze/Silver remain the source-of-truth layers.
The adapter constructs a typed `ChainSnapshot` only when every quote mark is
present, valid, unique and belongs to the same symbol/expiry/time cohort. The
live loop uses that snapshot for existing-position monitoring only when every
open leg is covered and the full quote cohort passes freshness checks. It does
not fabricate missing marks or grant entry/exit authority; normal exit policy
still decides whether a covered position should close.

This is a staged consumer migration, **not completion of Item 11/12**. In the current context-only `DecisionLoop`, complete and fresh Gold quote coverage is required for existing-position monitoring. If context or coverage is unavailable, the loop records an explicit monitoring-blocked outcome and does not use legacy snapshot-history analytics as a fallback. New-entry strategy evaluation remains blocked by the false eligibility contract. Remaining acceptance includes all-position coverage, point-in-time replay, mark parity, freshness, restart/recovery, rollback and all-consumer operational acceptance. No legacy database or sidecar is deleted by this step.


## Multi-expiry option-chain cohort contract (2026-12-02)

A first, additive cohort contract is now implemented in
`medallion_option_chain_cohort.py`. It assembles a deterministic envelope
from exact, already-published `option_chain_features@2` revisions. It does
not mutate those revisions or promote their observations to a new source of
truth. Each expiry retains its Gold build ID, payload hash, source-manifest
hash, job ID, Silver revision/context hash and Bronze recording pins.

The assembler enforces a shared underlying and point-in-time cutoff, unique
expiry revisions, valid Silver audit status, complete quote-mark projections,
expiry/timestamp coherence, valid contract identity and globally unique
instrument tokens across the cohort. Expiries are canonically ordered and the
cohort ID/payload hash are deterministic. The output remains explicitly
`decision_eligibility_asserted=false`.

This is the cohort data contract and deterministic assembler only. The live
decision-context publisher still selects one option-chain feature revision,
and `ChainSnapshot`/position monitoring still operate on one expiry at a
time. The cohort is not yet wired into the published context or paper-loop
monitoring. Do not remove the snapshot-history fallback or claim multi-expiry
monitoring coverage until owner persistence/publication, per-expiry monitoring
integration, mark parity, freshness, restart and replay tests are complete.

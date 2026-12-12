# Market-Data and Native Analytics Migration to Medallion

> **Current-state reconciliation — 2026-12-12**  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`  
> Current implementation HEAD is tracked by the branch; earlier dated snapshots below remain historical records, not current-state assertions.  
> The checked-in `config/settings.yaml` now sets `medallion.warmup.enabled: false`. The four versioned MTF policy definitions (1m, 15m, 60m and 4h), 60-second evaluation interval and five-instrument cycle limit are retained unchanged for review. The owner warmup evaluator therefore remains inactive under the checked-in configuration until empirical Silver-coverage review and explicit threshold approval are complete. Separate MTF Gold, VRP Gold, decision-context publication and Gold-coverage cycles remain independent and continue; HAR-RV Gold requires a separate realized-volatility policy, which is not configured. No realized-volatility warmup policy is configured.  
>  
> Warmup evaluation/checkpointing is distinct from Gold feature construction and paper-loop decision-context cache warmup. Environment variables and `.env` values override YAML; deployments must not set `MEDALLION__WARMUP__ENABLED=true` before approval.  
>  
> The enriched option-stream producer and automatic sidecar import into the unified owner have been retired. No enriched historical Silver/Gold reconciliation or backfill is required. A one-off NIFTY historical Bronze import from `nse_quant.main.option_stream` was separately completed and source-to-target identity/hash reconciled as compatibility/audit evidence only; it does not reinstate the producer, make enriched rows canonical native observations, or add a Silver/Gold replay gate. See `docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md`. Native option-chain capture remains the supported provider path; captured RV lineage remains preserved, and derived analytics are rebuilt through Medallion. Older migration/reconciliation sections below document historical decisions and must not be interpreted as authorization to restart the retired producer or legacy analytics worker.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized.

**Historical status snapshot (2026-12-05; superseded by the 2026-12-11 reconciliation above):** On `feat/md03-evidence-calibration`, `scripts/run_paper_loop.py` optionally starts the authenticated loopback `DecisionEventServer`, which feeds a bounded `DecisionEventInbox` and per-instrument latest-event hot state. The inbox independently enforces one session identity and contiguous sequence beginning at 1; session rollover, duplicate events and sequence gaps latch a fault. Recovery is an explicit operator restart of both runtime processes, followed by a new session and fresh spot event; there is no in-place inbox reset or automatic replay of missed ticks. The paper loop drains ordered event batches and wakes `DecisionLoop` on market events while retaining receipt-confirmed Gold context as the evidence boundary. Transport faults fail the paper process closed. Recovery tests are committed; target-Windows QA and multi-process operational acceptance remain operator-run gates. New-entry eligibility remains false and no live execution path is introduced. The pre-correction 2026-12-11 configuration had enabled analytics warmup (`medallion.warmup.enabled: true`) before the approval mismatch was identified. The current checked-in YAML has since been corrected to disabled; the four candidate MTF policies remain registered pending empirical Silver coverage review and explicit threshold approval (`docs/MTF_4H_POLICY_REVIEW.md`). Source-sidecar reconciliation, sustained operational acceptance, strategy eligibility, execution authorization and legacy-store retirement remain separate open gates.  
**Working branch:** `chore/legacy-analytics-retirement-20261210`  
**Historical PR base:** `feat/md02-native-surface-integration`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` v1.3.0, `docs/P0_IMPLEMENTATION_CLOSURE.md`, and the applicable Bronze/Silver/Gold dataset contracts  
**Scope:** Retire the transitional `market_data.duckdb` path and consolidate live/historical market observations and analytical artifacts into the target Medallion store.

## Native analytics reconciliation reference

The code-inspected inventory of native IV30, Black-76 research and option-stream analytics storage, including current writer/reader paths and the sequential unified-Gold migration contract, is maintained in [`docs/NATIVE_ANALYTICS_CONSOLIDATION.md`](NATIVE_ANALYTICS_CONSOLIDATION.md). Treat standalone analytics databases as transitional. Do not redirect, delete or retire them until the exact replay, audit, consumer-cutover and rollback gates in that document are accepted.

## 1. Purpose

The target architecture has three primary DuckDB databases:

- `medallion.duckdb`: Bronze, Silver, Gold, evidence evaluations and published analytical/decision-context bundles.
- `decisions.duckdb`: decisions, consumed evidence, policy snapshots, eligibility and decision audit.
- `paper_orders.duckdb`: paper orders, fills, positions, exits and lifecycle audit.

`market_data.duckdb` is a transitional source store, not a target database. It must be retired only after its required source observations have been inventoried, migrated or explicitly excluded, the analytical outputs have been rebuilt, and all approved consumers have moved to published Gold decision context.

The migration preserves the P0 ownership guarantees already implemented:

- `kite_stream` remains the sole live market-data capture owner.
- `paper_loop` remains the owner of decisions and paper-order writes.
- Quack remains an optional, validated snapshot transport.
- Redis remains optional telemetry/cache infrastructure and is not an authority or data store.

The target adds one Medallion store-owner process/service that serializes all writes to `medallion.duckdb`. `kite_stream` must not open that file as a competing writer.

This document is a migration contract. It does not authorize live acquisition, historical backfill, user-data migration, publication eligibility, operational cutover, production trading or live broker execution.

The low-latency event channel has an optional receiver-to-paper-runtime integration. `kite_stream` publishes normalized sequenced ticks; `run_paper_loop` starts the authenticated receiver when enabled, enqueues events into a bounded inbox, applies them to per-instrument latest-event hot state, and invokes an event-triggered context-only decision cycle. The inbox independently validates the first sequence (must be 1), session identity and every contiguous sequence before accepting an event. A session change, duplicate, gap, disconnect or overflow permanently faults that inbox/runtime session. Recovery is operator-controlled: stop both `kite_stream` and `run_paper_loop`, preserve the capture journal/logs, start a fresh paper loop, then start a fresh Kite stream so a new publisher session begins at sequence 1. The new hot state is empty and cannot be considered resynchronized until a fresh valid spot event for the configured underlying arrives and passes the existing DecisionLoop freshness gate. The runtime does not replay missed ticks or restore hot state from arbitrary latest rows; durable capture remains the independent investigation/replay source. The immutable Gold context remains the strategy evidence source. This is not yet direct tick-derived feature/strategy evaluation: option hot-state values are not yet used for Gold analytics or position marks. The one-second (configurable) receipt/cache worker remains a supervisory context-delivery mechanism. Transport faults terminate the paper runtime fail-closed.

The owner-managed analytics warmup evaluator, audited checkpoint store and family adapters are implemented. The checked-in YAML now keeps the owner scheduler disabled while retaining four candidate MTF policies (1m/15m/60m/4h). Empirical Silver coverage review and explicit threshold approval remain pending under `docs/MTF_4H_POLICY_REVIEW.md`. Do not enable the scheduler or treat a READY checkpoint as policy approval before that review is accepted.

To enable the optional event-triggered paper runtime, set `DECISION_EVENT_TRANSPORT__ENABLED=true` and configure the same 43-character URL-safe `DECISION_EVENT_TRANSPORT__TOKEN` in both processes. The listener binds only to `127.0.0.1` on the configured port (default `8767`). Start `run_paper_loop` first and wait for its authenticated receiver startup message; then start `kite_stream`. On any receiver, publisher or sequence fault, stop both processes and restart them in that order. Do not attempt to reconnect a new publisher session to an old receiver or clear a latched fault. Verify the new `session_id`, first sequence 1, queue diagnostics and a fresh valid spot event before treating the stream as resynchronized. The durable capture journal is not replayed into hot state by this procedure. This switch does not enable strategy eligibility or live trading.

## 2. Locked migration decisions

1. No `market_data.duckdb` in the target topology.
2. The target has exactly three primary DuckDB databases: Medallion, decisions and paper orders.
3. Bronze, Silver and Gold are governed schemas in `medallion.duckdb`; they retain separate dataset contracts, write policies and lifecycle boundaries.
4. A single Medallion store owner serializes all writes to the Medallion file. The live capture process hands off identified observations through a durable append-only intake journal.
5. The intake journal is a transport/recovery boundary, not a fourth database, analytical store or independent source of market-data truth.
6. `kite_stream` is the only live capture owner. No independent process may subscribe to Kite to duplicate capture.
7. Bronze preserves original provider observations or the earliest retained decoded representation. It must not contain calculated IV, Greeks, IV30, PCR, RV/VRP, spot features or regime labels.
8. Legacy mixed/enriched records are not reclassified as pristine raw observations. Their original provenance limitations remain explicit.
9. Captured live-stream RV may be retained as a provenance-bearing historical observation only when its source/calculation identity, units, window and clocks are preserved. It must not be silently relabelled as a newly calculated Gold feature.
10. Silver normalizes and validates exact Bronze inputs; Gold rebuilds versioned analytics from eligible Silver revisions and approved reference evidence.
11. The decision loop consumes validated, published Gold context. It never queries arbitrary latest rows or synchronously waits for Medallion work.
12. The dashboard reads the same published context and decision records as the decision loop.
13. Migration does not grant decision eligibility. Existing false eligibility assertions remain false; any future eligibility contract requires a separate versioned approval.
14. The source stores remain unchanged and available for rollback/audit until retention is separately approved.
15. Paper-only execution remains in force.

## 3. Target data flow and ownership

```text
Kite
 |
 v
kite_stream — sole capture owner
 |
 v
durable append-only intake journal
 |
 v
Medallion store owner — sole writer of medallion.duckdb
 |
 +--> bronze schema: immutable source observations
 |
 +--> silver schema: normalized, validated, source-linked revisions
 |
 +--> gold schema: versioned analytics and live feature builds
          |
          v
     published decision-context bundle
          |
     +----+------------------+
     |                       |
     v                       v
 paper_loop               dashboard
     |
 +---+-----------------+
 |                     |
 v                     v
decisions.duckdb   paper_orders.duckdb
```

The first MD-01 capture-side integration now runs inside the existing `kite_stream`
owner. Its decoded `on_ticks` callback enqueues provider tick objects to a bounded
asynchronous journal worker; no second Kite subscriber is introduced. The worker
writes ordered JSONL batches (maximum 256 events) to the configured Bronze journal
root, fsyncs each touched segment, and writes a durable acknowledgement checkpoint
with contiguous record IDs, payload hashes, touched segments and a durability clock.
The callback queue is bounded at 8,192 observations. Envelopes retain the local
capture sequence, receipt clock, optional exchange clock, provider instrument token,
payload format and SHA-256 payload hash. This is the earliest retained decoded
representation, not a byte-exact WebSocket frame.

A queue overflow, serialization/persistence failure or bounded shutdown timeout
marks the session non-clean and prevents automatic Bronze ingestion. Previously
accepted records are drained when possible. Submitted/durable/pending/rejected
counts and failure state are exposed in operational status. Tick JSON serialization,
disk writes and fsync run only on the journal worker, not on the WebSocket callback.

The continuous owner is implemented in
`nse_quant.data_platform.medallion_capture_consumer` and launched by
`scripts/run_medallion_store_owner.py`. It polls the configured journal root,
ignores active sessions, verifies closed-session seals and acknowledgement
coverage, and requires a SUCCEEDED capture audit job before ingestion. It writes
append-only Bronze events and exact segment artifacts into
`medallion.root_path/medallion.duckdb`, with parent/child audit jobs and
content-addressed manifests. Exact acknowledgement checkpoint files are also
preserved by hash, including contiguous record ranges and `data_durable_at`
clocks; the session receipt pins the ingestion manifest. A cross-platform OS
advisory lock enforces one
owner process. Segment batch keys include session identity, segment name and
SHA-256; committed segments are exact-retry idempotent and partially completed
sessions resume after process restart. Invalid, failed, empty and unaudited
sessions are not ingested. Conflicting observations remain preserved and
reported, never promoted automatically.

This is the initial live-capture-to-unified-Bronze path, not the full historical
migration or the complete Bronze source-family inventory. The operator-driven
`drain_capture` remains a transitional dedicated-Bronze utility and is not the
unified store owner. The continuous-owner focused Windows QA and repository
quality gates were user-confirmed as passed on 2026-11-30. Sustained Windows
crash/restart, multi-day operation and filesystem/backup restoration remain
separate operational acceptance gates. Bronze acknowledgement, Silver
normalization and Gold publication retain distinct lifecycle states; a
Silver/Gold failure must not block capture and must be visible as pipeline lag
or publication unavailability.

## 4. Source inventory and classification

Inventory all current stores before migration, including:

- `market_data.duckdb` and any legacy monolithic DuckDB source.
- Existing option-stream Bronze/Silver/Gold databases.
- Native IV30 option-chain Bronze and Silver recording stores.
- Existing Gold research artifacts and publication manifests.
- Existing immutable market-state JSON/Parquet snapshots, history manifests and the MD-01 capture journal.
- Legacy `daily_rv_observations` and `underlying_iv_observations` source tables, inventoried as excluded legacy-derived outputs only; do not create target Bronze families from them.
- Existing decision and paper-order stores, which remain separate target databases.

For each source, record exact path, database identity, schema, tables, row counts, date ranges, current owner, writer lock state, source contract version and checksums.

### 4.0 Operator-reported legacy market-data state — 2026-11-30

The operator reports that `market_data.duckdb` currently contains no data.
Treat this as a no-backfill indication, not as a completed migration inventory:

- The read-only preflight must verify the resolved file path, whether the file
  exists, its schema/catalog objects and row counts before any migration action.
- If the database is absent or every governed table is empty, record
  `NO_SOURCE_ROWS` and do not create a historical import job or fabricate a
  zero-row Bronze batch for it.
- Still inspect active code references, configured paths, open/read/write
  consumers and legacy monolithic-store paths. An empty database may remain an
  active runtime dependency or be recreated by a writer.
- This report does not imply that the standalone option-stream Bronze/Silver/
  Gold stores, native IV30 Bronze/Silver stores, capture journal, immutable
  snapshots or historical imports are empty. Inventory each source family
  independently and preserve its original provenance contract.
- Do not delete or redirect the legacy path until the consumer and rollback
  acceptance gates are met.

### 4.0.1 Code-inspected retirement blockers — 2026-12-02

The current source tree still has live consumers and writers for both the
transitional operational `market_data.duckdb` and the older default
`DuckDBStore()` database path. These are distinct stores and must not be
collapsed into one retirement target.

| Store/path | Active code dependency | Required cutover before retirement |
|---|---|---|
| `operational/market_data.duckdb` | `src/nse_quant/market_data/kite_stream.py` opens `open_market_data_store()` and persists option-chain snapshots, spot candles/features and related capture state while also submitting durable journal observations | Move every required provider observation to the durable journal/Medallion intake path; verify exact source clocks, quote/chain completeness and capture durability without the DuckDB writer |
| Published market-state snapshot facade | The supported non-replay `scripts/run_paper_loop.py` path now uses the receipt-confirmed Medallion context cache and does not open the snapshot facade; `SnapshotMarketDataStore` / `PersistedChainSnapshotProvider` remain in isolated replay and legacy compatibility paths. `kite_stream` still publishes market-state Parquet/JSON/Quack artifacts. | Keep replay isolated; migrate or quarantine remaining consumers of published snapshot history and remove its writer/publication only after inventory, parity and rollback acceptance |
| `operational/market_data.duckdb` | `kite_stream` is the sole writer and uses it for spot candles/features, option-stream rows, chain summaries and feature snapshots; it also reads these tables to build the immutable market-state Parquet/JSON/Quack publication | Move all required live observations and historical candle capture to the durable Medallion intake, rebuild state/history from Medallion, and remove the writer only after capture parity and downstream reader cutover |
| Legacy-compatible `DecisionLoop` mode | The supported non-replay `scripts/run_paper_loop.py` path uses `context_only_mode=True`, passes no market-data store and supplies the receipt-confirmed context cache. Its `--replay-file` path is now rejected before settings/store initialization; legacy replay modules remain in the tree but are not reachable through the supported PaperLoop entry point. | Keep live PaperLoop on the context-only contract. A replacement replay consumer must reconstruct exact receipt-confirmed Gold context at each replay clock; do not re-enable persisted-chain replay or legacy analytics |
| Default `DuckDBStore()` path | `src/nse_quant/core/loop.py` and `scripts/run_platform.py` are now explicit fail-closed quarantine stubs; they no longer import or instantiate `DuckDBStore` or construct a legacy `DecisionLoop` | Keep both entry points quarantined; inventory remaining direct `DuckDBStore()` callers and dashboard/operational readers before any store retirement |

### 4.0.3 PaperLoop legacy replay quarantine — 2026-12-12

The supported PaperLoop runtime now rejects `--replay-file` before settings,
store initialization or worker startup. The former isolated replay branch
reconstructed option chains from legacy `market_data.duckdb` /
`option_stream` tables, persisted replay snapshots back into a temporary
legacy store, and invoked the non-context-only `DecisionLoop` analytics path.
Temporary-copy isolation protected operational databases but did not make
those derived analytics Medallion-canonical.

This is a runtime quarantine, not deletion of the historical replay utilities
or source artifacts. Do not re-enable the PaperLoop replay flag as a workaround.
A replacement replay consumer must reconstruct the exact historical
receipt-confirmed Medallion Gold decision-context bundle at each replay clock,
preserve market-as-of and knowledge-cutoff semantics, and remain non-eligible
unless a separate eligibility contract is approved. Until then, the live
PaperLoop remains on the receipt-confirmed Medallion context path and replay
is unavailable through this entry point.

### 4.0.2 Context-only paper consumer boundary — 2026-12-04

The supported non-replay `scripts/run_paper_loop.py` path now constructs
`DecisionLoop` with `store=None`, independent `decisions.duckdb` and
`paper_orders.duckdb` stores, a receipt-confirmed
`MedallionDecisionContextCache` provider and `context_only_mode=True`.
The constructor rejects a market-data store, a missing context provider,
missing operational stores or aliased operational connections in this mode.

In context-only mode, `DecisionLoop` does not construct the legacy
`FeatureStore`, `SpotFeatureService`, `FeatureAvailabilityChecker` or
store-backed evidence plugins. With no open positions it requires a fresh
receipt-confirmed context before proceeding; the current context contract
asserts `decision_eligibility_asserted=false`, so the loop records
`decision_context_not_eligible` and submits no order. With open positions it
uses only complete, fresh Gold leg-quote coverage. Missing, stale or incomplete
context records a monitoring-blocked event; it does not fall back to legacy
snapshot-history analytics. The context audit persists the bundle ID,
payload hash, publication sequence, Gold member build/payload pins, policy
snapshot identity and evidence evaluation pins, with explicit
`decision_eligibility_asserted=false` and `execution_authorized=false`. The
paper runner uses `PaperBroker`; this path does not authorize live execution.

Focused regression coverage in `tests/strategy/test_decision_loop.py`
exercises receipt-cache-to-consumer flow, all six family/evaluation pin
projections, no legacy feature-reader construction, ineligible-context entry
blocking, no order submission and open-position fail-closed behavior when Gold
context is unavailable. The user confirmed target-Windows QA and tests passed
on 2026-12-04 for the focused paper-loop consumer, relay and cache suite. This
is code-level consumer-boundary evidence, not a substitute for operational
acceptance with the real Medallion owner, relay, runner and dashboard. The
relay-to-consumer regression uses a contract-valid test publication with
pinned family/evaluation metadata; it does not claim that a real Medallion
owner produced the fixture or that a multi-day operational run has passed.

| Final-acceptance item | Current status |
|---|---|
| Demonstrate the migrated decision path has no legacy `FeatureStore` consumers | Context-only construction and no-fallback behavior are covered by focused regression tests; target-Windows focused QA/tests user-confirmed passed 2026-12-04 |
| Validate consumer acceptance before retiring legacy storage | Partial — relay/receipt/cache/consumer boundary is tested; real-process, dashboard, replay, recovery and multi-day operational acceptance remain open |
| Retire legacy storage | Not authorized — active `kite_stream` writer and compatibility consumers remain |
| Complete end-to-end paper-loop acceptance using published Gold and pinned evidence | Partial — receipt transport and exact pin audit projection are tested with a contract fixture; real source-produced Gold publication, all-position quote parity and sustained paper-loop acceptance remain open |
| Confirm decision eligibility and execution authorization remain governed and fail-closed | Explicit `decision_eligibility_asserted=false` and `execution_authorized=false` are persisted in the decision-context audit; paper runner remains `PaperBroker` and no order is submitted by the acceptance path |

This boundary does **not** establish global retirement readiness:
`kite_stream` still opens `operational/market_data.duckdb`, writes legacy
spot/option/feature state and builds the market-state history/Quack publication.
The older `core.loop.py` / `run_platform.py` compatibility entry points
are now explicitly quarantined and fail before opening stores or starting a
loop. Their legacy construction paths have been removed from those modules.
Other direct legacy-store consumers, including capture and reporting paths,
remain subject to the existing inventory and migration gates.

**Retirement remains unauthorized.** Do not unlink, truncate, rename, redirect,
or stop initializing either store until every reader/writer is inventoried,
source-family reconciliation is clean, capture parity is accepted, the
supported consumer and dashboard pass exact replay/freshness/position-mark
acceptance, a verified backup/restore and rollback rehearsal is accepted, and
a read-only final preflight confirms no active writer/reader dependency. The
operator-reported empty state for `market_data.duckdb` is not sufficient:
current code can recreate the file and write to it.

### 4.0.3 Operator-confirmed local file absence — 2026-12-04

The operator now clarifies that `operational/market_data.duckdb` has not been
created in the local working environment; this is stronger than the earlier
report that the database existed but contained no rows. This is an
operator-reported local filesystem fact, not an independent inspection by
this documentation update.

Treat this source as `NO_SOURCE_FILE` for the local migration inventory:
- Do not open, initialize, create, copy, backfill or emit a zero-row migration
  batch for this absent file.
- The preflight must resolve the configured path and check filesystem
  existence before attempting any DuckDB connection. Distinguish
  `NO_SOURCE_FILE` from an existing database with no governed rows
  (`NO_SOURCE_ROWS`).
- Do not infer that other source families are absent. The option-stream
  Bronze/Silver/Gold stores, native IV30 sidecars, durable capture journals,
  immutable market-state artifacts, legacy RV recordings, decisions and
  paper-order stores each require their own exact-path inventory.

This absence does **not** remove the active code dependency. At the current
branch head, `kite_stream.py` still resolves the operational path for its
process lock and unconditionally calls `open_market_data_store()`. The store
factory delegates to `DuckDBStore`, whose writable constructor creates the
parent directory and opens/initializes the database. Therefore a subsequent
`kite_stream` startup can create the file and begin writing legacy spot,
option-stream and feature state. The same runner also reads those tables to
build market-state history and JSON/Parquet/Quack publications.

The supported non-replay `run_paper_loop.py` path does not open this store;
its remaining market-data database use is isolated replay from an explicit,
operator-supplied source copy. The supported `src/nse_quant/ui/dash_app.py`
dashboard reads the paper-loop `live_snapshot.json` status artifact and the
receipt-confirmed decision-context relay; it does not open this database or
the legacy market-state history facade. This does not neutralize the
`kite_stream` writer.

**Implementation consequence:** the next code tranche is to remove
`kite_stream`'s operational market-data database dependency only after every
required provider observation and captured-RV observation is confirmed on the
durable intake/Medallion path, and after remaining market-state publication
consumers are inventoried. Do not simply delete the store open or its writes:
that would also remove the current legacy market-state publication inputs.
No writer cutover, path redirection, source deletion or execution-authority
change is authorized by this inventory update.

### 4.0.4 Prevent implicit recreation during the incomplete cutover — 2026-12-04

The compatibility writer now uses
`open_market_data_store(require_existing=True)`. The store factory checks
the resolved operational path before constructing `DuckDBStore`; when the
file is absent, it raises `FileNotFoundError` rather than initializing the
database or creating its parent directory. The default factory behavior is
unchanged for explicitly named migration/test callers.

A regression test asserts that this fail-closed open leaves both the absent
database and its parent directory absent. This is an interim safety guard,
not the capture-only migration: because the current `kite_stream` still
depends on the legacy tables for enriched option-stream/RV persistence and
market-state history publication, its legacy-backed startup now stops when
the file is absent. Do not interpret this as a working live-capture path or
start the runner expecting it to proceed without the transitional database.

The following remain required before removing the guard and completing
capture-only operation:
- preserve the exact option-stream-time RV observations, units, windows,
  event/as-of and receipt/recording clocks, calculation identity and payload
  lineage without importing derived spot/option features;
- verify decoded ticks, native option-chain snapshots and provider 1m candle
  sessions are durably journaled and owner-ingested with exact receipts;
- replace or retire the legacy market-state history/JSON/Quack publication
  only after confirming the supported paper-loop and dashboard consumers use
  the approved Medallion context boundary;
- add end-to-end tests proving capture remains live without creating or
  opening the transitional database.

No source data is deleted or redirected by this guard. It does not grant
decision eligibility, authorize paper/live order execution, or complete
operational acceptance. Target-Windows QA for this change is pending.

### 4.0.5 Original monolithic source database and captured-RV lineage — 2026-12-04

The operator has clarified that the original local source database is
`data/nse_quant.duckdb`, configured by the legacy
`storage.db_path`. It is distinct from the transitional
`data/operational/market_data.duckdb` discussed in sections 4.0.3–4.0.4.
The absence of the latter does not imply that the original monolithic source
database or its historical option-stream data is absent.

The current legacy schema/code identifies these separate records:

- `option_stream`: enriched option quote rows keyed by run/time/instrument.
  It contains provider quote fields together with calculated IV/Greeks.
  These rows are not equivalent to the native raw option-chain capture
  contract. Preserve their existing schema, origin and hashes as legacy
  derived evidence where needed; do not relabel calculated fields as raw
  provider observations.
- `feature_snapshots`: per-underlying/expiry feature rows including
  `realized_vol` and `iv_rv_spread`, with `ts` and `run_id`. The
  current live feature builder calculates RV from the latest 1-minute spot
  close history; it is not a field in the `option_stream` table.
- `spot_candles`: the legacy store's spot history used by
  `latest_spot_closes` to supply the close series for that feature
  calculation.

The current calculation implementation uses the configured
`analytics.rv_window` (default 20): sample standard deviation of the last
20 percentage returns from 21 closes, multiplied by
`sqrt(TRADING_DAYS_PER_YEAR)` (252 in the canonical kernel). This is an
annualized decimal/fractional value, not a percentage-point value. The
configured window may be overridden, so a migrated row must not assume the
default without the source configuration that governed its run.

The existing `live_option_stream_bronze.py` capture copies the enriched
`option_stream` rows into its dedicated Bronze event. It does not capture
the corresponding `feature_snapshots.realized_vol` row or the exact close
series/revisions used to calculate it. The current feature-snapshot schema
does not itself persist the resolved RV window, input close revision IDs,
calculation version, or a separate durable-recording clock. Therefore the
stored `ts` and `run_id` alone are insufficient to establish complete
point-in-time RV lineage.

**Migration treatment:** inventory `nse_quant.duckdb` read-only as a
separate source. Do not open it through a writable constructor, alter its
schema, or infer its local row coverage from repository schema definitions.
Preserve historical `feature_snapshots.realized_vol` as provenance-limited
legacy-derived evidence unless the exact source configuration and 21-close
input lineage can be reconstructed and verified. Do not merge it into the
native RV/HAR-RV Gold dataset, overwrite it with recomputed RV, or make it
decision-eligible merely because the scalar value is present. A new live RV
capture contract must explicitly record the value, units, resolved window,
input observation/revision pins, event/as-of time, received/durable clocks,
calculation identity and source run lineage before it can be accepted.

The operator-provided local directory listing confirms the presence of
`data/medallion/medallion.duckdb`, the separate
`medallion_bronze.duckdb`, `medallion_silver.duckdb` and
`medallion_gold.duckdb` files, plus market-state history/snapshot artifacts
and `data/market_data/latest_stream.json`. This is recorded as operator
evidence only; no independent local filesystem or database inspection has
been performed here. These paths must be inventoried independently and must
not be treated as interchangeable databases.

### 4.0.6 Operator-locked migration scope for the original monolith — 2026-12-04

The operator has explicitly narrowed the source-data migration from
`data/nse_quant.duckdb` to provider source observations and the separately
approved RV observations captured at option-stream time. Legacy calculated
daily-RV and underlying-IV table outputs are excluded from target migration.

No other table in the original monolithic database is in scope for migration
as a historical source dataset. The operator-provided inventory is the
planning baseline below; it has not been independently queried in this
environment.

| Source table / family | Operator-reported rows | Migration treatment |
|---|---:|---|
| `option_stream` | 1,984,250 | Preserve provider-captured option-stream records in Bronze with exact source identity, run/time/contract keys, quote fields, payload and hashes. Keep any calculated IV/Greeks explicitly marked as legacy-derived fields; do not promote them as raw provider observations. |
| Option-stream-time captured RV | To be reconciled from immutable capture evidence | Preserve only the approved capture-time RV observations with original value, units, window, method/version, as-of/event clocks, receipt/recording clocks, capture identity and exact source payload lineage. Do not substitute daily-RV table outputs or recomputed HAR-RV. |
| `daily_rv_observations` | 81 | Exclude from target migration. This is a legacy-calculated output with incomplete method/input provenance, not the approved option-stream-time captured-RV lineage. Leave the source table unchanged for audit/rollback. |
| `spot_candles` | 55,630 | Do not migrate historical rows from this table. Acquire required daily candles from explicitly supported providers through the governed provider-candle Bronze ingestion path. |
| `feature_snapshots` | 11,410 | Exclude from historical migration. Rebuild features from eligible Silver inputs. |
| `spot_features` | 30,148 | Exclude from historical migration. Rebuild Gold spot features from provider candles and governed inputs. |
| `underlying_iv_observations` | 26,817 | Exclude from target migration. Rebuild IV analytics from retained provider option-stream/native option-chain source observations and approved inputs. Leave the source table unchanged for audit/rollback. |
| `daily_iv_regime` | 0 | No rows reported; no migration job. |
| `market_regimes` | 517 | Exclude; rebuild canonical regimes from approved Gold features. |
| Decisions, decision evidence, gate results, orders, positions, reviews, policies and other legacy tables | Various | Exclude from this market-data source migration. They are not source market observations and are not to be copied into Medallion. Decisions and paper-order records remain governed by their separate operational-store contracts. |
| Other empty or legacy analytical/event tables | 0 or various | Exclude unless a separately approved, versioned migration contract is raised. |
The reported option-stream coverage is NIFTY, 1,984,250 rows across 30
calendar days from 2026-10-18 through 2026-11-30. The reported 81 daily-RV
rows are retained only in the untouched legacy source database for audit; they
are excluded from target migration and do not stand in for capture-time RV.
The reported candle inventory includes NIFTY daily bars from 2023-10-19
through 2026-11-27; these rows are deliberately not copied. Provider
acquisition must independently validate supported interval coverage,
calendar/session completeness, source authority, timestamp semantics and
gap status. Do not silently combine vendors or fill gaps.

The reported 78 IV/RV aligned days and the 26,817
`underlying_iv_observations` rows do not expand the migration scope. They
are inventory facts only; underlying-IV observations are not an additional
retained historical source family under this decision.

#### Legacy daily RV exclusion constraints

The inspected legacy schema for `daily_rv_observations` contains only
`symbol`, `trading_date`, `rv` and `observation_count`, with
(symbol, trading_date) as its key. It does not itself persist the calculation
window, return sampling convention, annualization factor, source candle
revision IDs, source clock, calculation version or a separate durable clock.
Consequently:

- Do not copy these 81 legacy-calculated rows into target Bronze, Silver or Gold.
- Do not infer the RV units, annualization or calculation method from the
  column name or observation count.
- Do not relabel these historical values as provider-captured RV, native RV or
  HAR-RV, and do not use them as the captured-RV migration input.
- Keep the original source database and its rows unchanged for audit/rollback
  until migration acceptance and retention approval.
- New daily RV/HAR-RV Gold calculations are separate versioned derived outputs
  from eligible Silver candle revisions with exact source pins and calculation
  metadata. Option-stream-time captured RV remains a distinct source lineage.
#### Provider candle acquisition

Historical daily candles are acquired from an explicitly selected provider
using the provider registry and governed historical-candle ingestion
contract. The resulting Bronze records must preserve provider identity,
instrument identity, interval, original timestamp convention, event time,
receipt/durable clocks, payload hash and acquisition audit identity. Silver
validates trading sessions, duplicate/conflicting bars, gaps, OHLCV
semantics and source consistency. Gold derives daily and intraday features
from eligible Silver candle revisions. A provider's advertised capability
must be checked before acquisition; unsupported history is unavailable,
not silently substituted or synthesized.

This scope decision does not authorize immediate bulk extraction or
provider backfill. The read-only preflight, closed-source snapshot, extraction
manifest, row-level reconciliation, Bronze exact-retry checks, Silver
normalization and Gold rebuild remain separate gated steps. The original
`nse_quant.duckdb` remains unchanged and available for rollback/audit until
migration acceptance and retention approval.

### 4.1 Preserve as source observations

| Source | Treatment | Required provenance |
|---|---|---|
| Provider-captured spot ticks/quotes | Bronze source observation | Provider, instrument identifiers, event/source time when supplied, receipt/durable time, payload hash |
| Provider-captured option quote marks | Bronze source observation | Contract identifiers, expiry, strike, option side, bid/ask/LTP, source clocks and capture identity |
| Native option-chain snapshots | Bronze source observation | Exact snapshot identity, expiry scope, quote rows, source clocks, completeness and envelope pins |
| Provider-captured OHLCV candles | Bronze source observation | Provider, interval, session/date, timestamp convention, volume semantics and source identity |
| Instrument/reference-data payloads | Bronze source observation | Source record identity, original payload, availability/receipt time and source authority state |
| Live-stream captured RV observations | Preserve as provenance-bearing observation | Original value, units, window, as-of/capture clocks, calculation/source identity and lineage |

Captured RV is not to be overwritten by recomputed RV. If units, window, calculation identity or as-of semantics are missing, retain it only as provenance-limited evidence and do not make it decision-eligible. Retained legacy daily-RV and underlying-IV table snapshots are separate `legacy_snapshot` evidence contracts; do not relabel them as provider-captured RV, native RV, or native IV30.

### 4.2 Do not migrate as Bronze source observations

| Legacy data | Treatment |
|---|---|
| Calculated IV/Greeks embedded in enriched `option_stream` rows | Do not classify as raw provider observations; retain only as explicitly labelled legacy derived evidence if a consumer requires it |
| Legacy spot/technical/option feature values | Exclude from current Gold outputs; rebuild from eligible Silver inputs |
| Legacy feature snapshots and caches | Exclude as current outputs; rebuild |
| Legacy daily spot labels such as `BULL|NORMAL` | Preserve only as legacy context if needed; do not promote as canonical options regime |
| Legacy daily IV regime labels | Exclude from canonical regime output |
| Legacy partial/noncanonical options-regime labels | Exclude; rebuild with the approved classifier |
| Legacy regime-policy outputs | Do not promote as current policy; rebuild from approved versioned policy |
| Cached/derived market-state payloads | Do not treat as source observations or Gold decision bundles |
| Interpolated, synthesized or gap-filled values | Exclude from source capture; any permitted estimate is a separately versioned derived dataset |
| Ambiguous mixed records | Quarantine with exact source identity and reason |

A table name does not prove that all its columns are raw. Every mixed table requires a reviewed field-level mapping. Unknown source/derived semantics remain unknown.

### 4.3 Legacy option-stream handling

The existing enriched option-stream snapshot contract contains calculated IV/Greeks and is not equivalent to the native raw option-chain snapshot contract. Do not merge or relabel these contracts.

- Native raw option-chain snapshots are the preferred Bronze source for quote marks and exact native IV30 replay.
- Existing enriched option-stream artifacts may be retained as legacy derived evidence with their existing schema/version, origin and hashes.
- The existing option-stream Silver/Gold calculations must be rebuilt or reconciled from source-linked Silver inputs before they can feed a decision context.
- No legacy artifact receives a provenance upgrade, decision eligibility or publication status by migration.

- The decision-context option-chain member is source-gated to the native
  `kite_live_option_chain:` lineage. The enriched
  `kite_live_option_stream:` compatibility projection is rejected even when
  its internal audit and hashes are valid. The owner-managed Research Gold
  Black-76 artifact carries native-source IV30/IV90 surface metrics and
  versioned per-contract IV/Greeks calculated from exact native quote marks
  and pinned calendar/forward/frozen-rate evidence. The decision-context
  reader now accepts that artifact through a separate exact-ID/hash path,
  verifying its publication audit, source Silver snapshot/quote lineage,
  capture-session receipt, reference pins and point-in-time cutoffs. It
  rejects incomplete quote coverage and remains non-eligible. Do not use the
  enriched compatibility Gold as a fallback.

## 5. Target Medallion datasets

### Bronze

At minimum, cover:

- Spot source observations.
- Option quote source observations.
- Native option-chain snapshots.
- Provider-captured candle batches.
- Instrument/reference-data source payloads.
- Approved external evidence observations.

Bronze writes are append-only. Exact retries are idempotent; conflicting duplicates are preserved/quarantined. Corrected observations append and reference prior observations when identifiable.

### Silver

At minimum, cover:

- Normalized spot observations.
- Normalized option quotes and option-chain snapshots.
- Acquired/provider candles.
- Stable instrument and contract identity versions.
- Reference-data assessments.
- Observation quality, quarantine, corrections and supersession.

Every Silver revision must retain source observation IDs, Bronze pins, revision ID, normalizer/schema version, validation status/reasons and availability/recorded clocks.

### Gold

At minimum, cover:

- Spot features and multi-timeframe features.
- Completed/aggregated candles.
- Black-76 contract analytics and Greeks.
- Native IV30 and volatility surface.
- Skew and term structure.
- Realized volatility/HAR-RV and VRP.
- Canonical institutional options regimes and required spot/market context.
- Approved breadth/sector/cross-asset features.
- Live evidence evaluations.
- Atomic published decision-context bundles.

All calculations must reuse canonical kernels. Each Gold build pins exact Silver revisions, formula/classifier/config versions, parameters, quality rules and availability requirements.

## 6. Point-in-time and publication requirements

Preserve separate clocks:

- `event_ts`: source event time or defined bar/window end.
- `received_at`: time the platform received the observation.
- `durable_at`: time the intake/Bronze owner durably preserved it.
- `published_at`: time a validated Silver/Gold revision became visible.
- `publication_seq`: committed publication order.
- `market_as_of`: permitted market-event boundary for a decision.
- `knowledge_cutoff`: frozen publication/knowledge boundary for a decision.

A decision may use only inputs whose event/input cutoff is no later than market_as_of and whose publication visibility is no later than the knowledge cutoff. Freshness, completeness, quality and coherent-input requirements must also pass.

A 10:00–10:15 bar published at 10:15:02 is unavailable to a 10:15:01 decision. Late data must not be backdated. Daily features cannot be published before their required session completion.

Every published decision context pins:

- Bundle ID and contract version.
- Underlying/instrument and market context.
- Market-as-of and knowledge-cutoff boundaries.
- Exact Gold build/revision IDs.
- Regime classifier/version and result.
- Evidence evaluation IDs and definition versions.
- Strategy version and resolved evidence-policy version.
- Quality, freshness, completeness and unavailable reasons.
- Source lineage and content hashes.

Publication is atomic for the consumer-defined bundle. Failed publication must not replace the last valid bundle. Retrospective recomputation is explicitly labelled retrospective and is never represented as an operationally published historical artifact.

## 7. Migration execution protocol

Migration is performed from closed, verified source snapshots into a new/staged Medallion target. It must not run against a file actively held by a writer.

### Phase 0 — Read-only preflight

1. Record Git commit, configuration identity, `TRADING_DATA_ROOT`, migration-tool version and data-root resolution.
2. Inventory every relevant DuckDB file, schema, table, row count, date range, owner and writer.
3. Confirm source files are quiescent; take consistent backups under the current ownership contract.
4. Verify backups by reopening read-only and reconciling schemas/counts.
5. Classify source fields as provider observations, captured RV evidence, derived analytics, or unknown/mixed.
6. Produce field allowlists, exclusions, quarantine report and source-to-target mappings.
7. Resolve canonical instrument/contract identities and timestamp/unit semantics.
8. Abort on unresolved critical schema drift or ambiguous source/derived fields.

### Phase 1 — Build staged Medallion target

1. Create a new `medallion.duckdb` staging target with versioned Bronze/Silver/Gold schemas and contracts.
2. Initialize the Medallion audit and migration ledgers.
3. Establish one Medallion store owner; no other process opens the target for writes.
4. Verify intake journal identity, ordering, durability, retry and recovery semantics.
5. Keep the staged target unavailable to paper-loop and dashboard consumers.

### 2.1 Canonical Kite candle lineage

The canonical historical candle source is Kite REST, with two separate
interval-specific Bronze capture sessions and Silver datasets:

- 1m observations normalize to `silver.market_candles_1m` and are the only
  canonical intraday candle input.
- 15m, 60m (1h) and 4h bars are derived from validated 1m observations using
  the governed NSE-session-anchored resampler. These intervals are not fetched
  independently as canonical source data.
- Daily observations are fetched independently from Kite and normalize to
  `silver.market_candles_1d`. They are not replaced by 1m aggregation for
  institutional-regime daily price-action history.

The capture runner chunks the requested 1m range into Kite's maximum
60-calendar-day request windows (this is a per-request limit, not the total
historical retention period) and fetches daily history independently in
requests of up to 2,000 calendar days (900 calendar days by default when a 1m
warm-up range is supplied). Historical requests are paced below three per
second. Only completed bars are journaled.
The Medallion owner is the sole Bronze/Silver writer; the Kite capture process
writes sealed journals, not the owner database. Source sessions, payloads,
instrument references, clocks and hashes remain independently auditable.

The institutional-regime daily manifest pins the exact daily Silver revisions.
Missing consecutive daily sessions block the regime build; the assembler does
not fall back to resampling 1m history. Capture completion is not Silver
completion, Gold publication, warm-up readiness or decision eligibility.

### Phase 2 — Import historical source observations

1. Read source snapshots read-only.
2. Import only reviewed provider-observation fields and the captured-RV exception.
3. Preserve original source identity, values, units and independent clocks.
4. Record source DB/table/row or batch identity and original schema/version.
5. Use deterministic observation IDs and idempotent retries.
6. Record migrated, rejected, quarantined, duplicate and conflicting outcomes.
7. Do not synthesize missing bars, quotes, RV values, clocks or contract identity.

### Phase 3 — Consolidate existing Medallion artifacts

1. Inventory existing option-stream Bronze/Silver/Gold and native IV30 Bronze/Silver stores.
2. Verify every artifact against its original contract, hash, audit record and source pins.
3. Import only through versioned schema mappings that preserve original IDs, hashes, origin and eligibility assertions.
4. Keep legacy enriched option-stream evidence separate from native raw-chain observations.
5. Reject conflicting identities, missing pins, broken lineage or unverifiable audit state.
6. Retain the original stores unchanged until migration and replay acceptance.

MD-02 implementation utilities are documented in
`docs/MD02_COMPLETION_TRANCHE.md`: explicit read-only source-family inventory,
owner-locked native IV30 Bronze/Silver sidecar migration, and combined
option-stream/native IV30 source reconciliation. The inventory's required
families explicitly include the capture journal, immutable market-state
snapshots and captured-RV lineage. Legacy daily-RV and underlying-IV SQL tables
remain visible as `EXCLUDED_LEGACY_DERIVED_OUTPUT` source evidence, not required
Bronze stores. Their historical rows are not copied into the target. These tools implement the known migration contracts
but do not authorize production cutover. Execute them only against reviewed,
operator-supplied source paths and retain their reports.

### Phase 4 — Build Silver and Gold

1. Normalize migrated Bronze observations through the approved versioned Silver builders.
2. Preserve invalid and ambiguous rows in quarantine.
3. Build spot features, candles, option analytics, IV30, RV/VRP and regimes from exact eligible inputs.
4. Use canonical Black-76, surface, candle-resampling and regime calculation implementations.
5. Enforce warm-up, completed-session, source-availability and point-in-time rules.
6. Keep missing inputs unavailable; do not use legacy feature/regime fallbacks.
7. Preserve captured RV evidence separately from recomputed RV features.

### Phase 5 — Validate and stage publication

1. Reconcile source/target counts and hashes by dataset, instrument, expiry, interval and trading date.
2. Reconcile captured RV observations independently.
3. Verify Bronze-to-Silver-to-Gold lineage and exact replay.
4. Validate all required clocks, identity, schema, quality, completeness and freshness.
5. Validate native IV30 source pins and Black-76 replay.
6. Validate regime labels against the canonical registry.
7. Verify immutable publication manifests and atomic pointer advancement.
8. Verify failed builds leave the last valid publication intact.
9. Keep all outputs non-eligible unless a separately approved eligibility contract says otherwise.

### Phase 6 — Consumer migration and cutover

Cutover is a separate, explicitly approved operation:

1. Freeze and back up the current source stores; record exact watermarks.
2. Stop legacy writers cleanly and verify all connections are closed.
3. Start the durable capture intake and Medallion store owner.
4. Start `kite_stream` as the sole capture owner, handing observations to the intake journal.
5. Verify Bronze durability, ingestion lag, retry and restart recovery.
6. Verify Silver and Gold continuously process the captured observations.
7. Publish a validated point-in-time decision context.
8. Migrate `paper_loop` to consume the exact published Gold context through the approved read-only interface/Quack transport.
9. Migrate the dashboard to the same published context and decision records.
10. Verify decision replay and parity against frozen as-of inputs.
11. Confirm no active consumer reads `market_data.duckdb`.
12. Retire the legacy market-data database only after all acceptance gates pass and rollback is rehearsed.

Do not run multiple capture owners. Do not allow multiple processes to write to `medallion.duckdb`. Do not cut over the paper loop to an unvalidated Gold artifact.

## 8. Reconciliation and quality rules

Migration acceptance must prove:

- Every accepted Bronze observation maps to a source record or explicitly identified capture batch.
- No source record is silently dropped.
- Source/receipt/durable/publication clocks are not conflated.
- Legacy calculated features and regime labels are not promoted as current Gold outputs.
- Exact retry and conflict semantics are deterministic.
- Canonical instrument, expiry, strike, side and provider identity are valid.
- Captured RV units, window, calculation identity, as-of semantics and hashes reconcile.
- Missing historical coverage remains missing.
- Silver revisions are source-linked and replayable.
- Gold outputs reproduce from exact input revisions and code/config versions.
- Published bundles are internally coherent and point-in-time valid.
- The paper loop fails closed on stale, missing, incomplete or inconsistent required context.
- The dashboard and decision loop resolve the same published bundle.
- The three primary DuckDB databases have exactly one designated writer each.
- Redis and Quack remain optional and do not become authoritative data stores.

Any failed reconciliation gate blocks cutover.

## 9. Rollback and recovery

- Original source stores remain unchanged and backed up until retention approval.
- The staged Medallion target is isolated from live consumers until accepted.
- Before cutover, rollback means discard/quarantine the failed staging target and continue the existing transitional path.
- After cutover, rollback requires stopping the capture handoff and Medallion owner, closing all target connections, restoring the previously verified consumer configuration and immutable snapshot generation, and restarting only after validation.
- Do not merge post-cutover writes into legacy stores with ad hoc SQL.
- Retain capture watermarks and intake-journal segments needed for deterministic recovery/replay.
- Failed builds or publications must not replace the last valid bundle.
- A migration or replay failure must not invent successful audit events or upgrade eligibility.

## 10. Acceptance gates

### Migration acceptance

- [ ] Source inventory and field-level mappings reviewed.
- [ ] Backups and restore verified.
- [ ] Staged Medallion schema/contracts validated.
- [ ] Intake journal durability, idempotency, conflict and restart recovery validated.
- [ ] Provider observations reconciled by source/dataset.
- [ ] Captured RV reconciled independently.
- [ ] Legacy calculated features/regimes excluded from current Gold outputs.
- [ ] Existing Medallion/native-IV30 artifacts consolidated with exact pins and audit provenance.
- [ ] Silver normalization and quarantine replay validated.
- [ ] Gold feature, IV30, RV/VRP and regime builds replay deterministically.
- [ ] Published decision bundles pass point-in-time, freshness and completeness checks.
- [ ] Paper-loop and dashboard consumer parity demonstrated.
- [ ] Rollback rehearsed against staged data.

### Operational acceptance — separate gate

- [ ] Actual `kite_stream`, Medallion owner, `paper_loop` and dashboard run as independent processes.
- [ ] Capture continues during Silver/Gold processing and failure.
- [ ] The Medallion writer serializes writes without lock conflicts or lost acknowledgements.
- [ ] Paper-loop cycles continue without synchronously waiting for Medallion builds.
- [ ] Stale/missing/partial publications are detected and handled according to policy.
- [ ] Process crash/restart and journal replay recover without loss or duplicate mutation.
- [ ] Quack-enabled and non-Quack modes are validated separately; Quack remains disabled by default until approved.
- [ ] Redis unavailable does not affect capture or decision processing.
- [ ] Multi-day paper operation and exact decision replay pass.
- [ ] `market_data.duckdb` has no remaining production consumer before retirement.

Passing unit, integration, replay or synthetic multi-process tests alone does not establish operational acceptance.

## 11. Prohibited migration shortcuts

- Do not migrate derived feature or regime values as original Bronze observations.
- Do not relabel enriched `option_stream` rows as raw provider ticks.
- Do not merge native raw-chain and enriched option-stream artifacts into one contract.
- Do not copy stores blindly or rename tables without versioned mappings.
- Do not mutate source databases during migration.
- Do not synthesize missing history, clocks, identity or RV.
- Do not use a latest-row lookup as a substitute for exact artifact pins.
- Do not allow the dashboard or paper loop to read mutable Bronze/Silver data.
- Do not allow multiple writers to `medallion.duckdb`.
- Do not delete `market_data.duckdb` before consumer migration, reconciliation and rollback acceptance.
- Do not authorize live trading or production cutover through this migration plan.

## 12. Related contracts

- `docs/IMPLEMENTATION_CHARTER.md` — authoritative target architecture and evidence/decision contracts.
- `docs/P0_IMPLEMENTATION_CLOSURE.md` — implemented OP/QK code baseline and deferred operational acceptance.
- `docs/OPERATIONAL_STORE_OWNERSHIP.md` — transitional operational store ownership and current consumer inventory.
- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` — option-stream-specific live/historical artifact migration; must remain consistent with this plan.
- `docs/architecture/medallion-conceptual.md` — Bronze/Silver/Gold point-in-time principles.
- `docs/architecture/medallion-implementation.md` — implementation packages, replay and migration controls.


## Enriched option-stream producer retirement — 2026-12-12

The legacy enriched option-stream producer and its automatic sidecar import into the unified Medallion owner have been disconnected. Historical enriched option-stream sidecar contents will not be reconciled or backfilled into unified Medallion; they remain archival and are not a prerequisite for native option-chain operation. The active Kite source path is the native option-chain capture, while raw decoded-tick journal durability and captured RV lineage remain preserved. Legacy derived IV/Greeks, features and regimes are not migration inputs. Operator-local sidecar files are not deleted by repository changes.


## Option-stream enriched lineage retirement — 2026-12-12

The enriched `kite_live_option_stream:` producer and its dedicated Bronze
writer have been removed from the active Kite runtime. The unified owner no
longer imports enriched live/historical sidecars, and its dormant enriched
import methods are removed. Legacy option-stream history migration, Silver/Gold
builders, derived-feature completeness/retrieval utilities and enriched
reconciliation scripts/tests are retired. Historical enriched-sidecar
reconciliation/backfill was explicitly waived; no old enriched data is
required to enter unified Medallion.

The historical sections above that describe `live_option_stream_bronze.py`,
legacy option-stream Bronze-to-Silver/Gold projection, or enriched quote
reconciliation remain as dated implementation history, not current migration
instructions. Existing sidecar databases and legacy Silver/Gold files remain
archival operator data and are not deleted by repository changes.

The separate provider-only migration adapter from
`nse_quant.main.option_stream` remains under its own source-preservation
contract: it selects provider-candidate rows, rejects derived IV/Greeks in the
provider payload, and preserves exact source payload identity. Native Kite
option-chain capture, raw capture journals, captured RV, native IV30 and
reference-data lineages remain governed independently. All features, regimes
and option analytics are calculated through the native Medallion architecture.
No live order execution or positive decision eligibility is authorized.

The operator reported QA passed on the preceding retirement head. The
additional deletions recorded after that QA report require local Ruff, mypy,
full pytest and `git diff --check`; no such execution is claimed here.


## Historical market observation acquisition — Tranche 1 architecture assessment (2026-12-12)

The provider-neutral historical acquisition scope is documented separately in [Historical Market Observation Acquisition Architecture](HISTORICAL_MARKET_OBSERVATION_ACQUISITION_ARCHITECTURE.md). It inventories underlying candles, option quotes and chains, provider IV, native IV30 inputs, India VIX, captured RV/state and reference assessments; distinguishes provider-supplied observations from immutable capture-time values and platform-calculated Gold features; and maps each family to the existing Bronze/Silver/Gold owner boundary.

This is an architecture assessment, not an implementation tranche. The existing candle acquisition path remains Kite-specific at the Bronze codec, and checkpoint recovery does not yet discover sealed journals before repeating provider calls. Historical option-chain ingestion has a provider protocol but no current provider capability. Historical VIX CSV ingestion and the RBI/NSE/Kite reference paths are distinct family-specific contracts, not a universal historical provider. Do not infer historical bid/ask, option-chain or provider-IV coverage from OHLCV support.

The proposed next step is review and approval of the Tranche 1 envelope, family contracts, provider capability extension, journal-first recovery and live-capacity reservation policy. Tranche 2 must not begin until that review is complete. No code, configuration, schema, database or operational behavior changes are implied here.


## Historical option-stream provider observations and captured-RV migration completion — 2026-12-12

The operator confirms that the historical provider-observation option-stream
records and the separately governed captured-RV market-state records have
been migrated into the unified Medallion database, and the corresponding
migration documentation has been updated.

For the historical provider-only option-stream import, the recorded NIFTY
scope is 1,394,014 source rows with matching target provider-observation
projections, Bronze event variants and migration receipts; the operator
reported zero missing projection/receipt rows, source-payload hash mismatches,
capture-event ID mismatches, envelope-hash mismatches or Bronze conflicts.
This is Bronze source preservation only. It does not promote enriched legacy
IV/Greeks, features or regimes and does not create legacy Silver/Gold outputs.

The captured-RV market-state migration is separately closed at the Bronze
source-preservation boundary. Immutable source snapshots, source-file
lineage, typed capture-time RV measurements and explicit missing-value
dispositions remain in the unified owner. This captured local measurement
lineage is not provider-supplied RV and does not replace canonical candle-based
RV calculation in Gold.

The one-off provider option-stream and captured-RV migration adapters, their
CLIs and migration-only tests, and their owner-side import entrypoints have
been retired after migration completion. The target Bronze rows, event
variants, input-artifact manifests and audit receipts are retained. Read-only
source/replay audit utilities remain available where useful. Existing source
stores and archival sidecars are not deleted by this code retirement.

This closes the historical source migration work only. MD2-03..MD2-06 source
inventory, native IV30 reconciliation, backup/restore, rollback and operational
acceptance remain distinct gates where not already operator-accepted. Native
Silver/Gold analytical calculations, decision-context freshness, PaperLoop
consumption and strategy eligibility must be validated separately. No live
order execution or positive decision eligibility is authorized.

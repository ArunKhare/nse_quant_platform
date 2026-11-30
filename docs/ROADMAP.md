# Roadmap

## Current architecture programme — status and sequence (2026-11-30)

### Target persistence topology

The target has three primary DuckDB databases:

| Database | Owner | Responsibility |
|---|---|---|
| `medallion.duckdb` | Single Medallion store owner | Bronze, Silver, Gold, evidence evaluations and published decision-context bundles |
| `decisions.duckdb` | `paper_loop` | Decisions, consumed evidence, policy snapshots and decision audit |
| `paper_orders.duckdb` | `paper_loop` | Paper orders and lifecycle |

`market_data.duckdb` is transitional and is not part of the target. Existing
standalone Bronze/Silver/Gold and native-IV30 files must be consolidated
without losing their original contracts, pins, audit records or replay
semantics. Quack remains optional snapshot transport. Redis remains optional,
non-authoritative operational telemetry/cache infrastructure.

### Completed P0 code baseline

| ID | Requirement | Status |
|---|---|---|
| OP-01–OP-03 | Operational store ownership, single-writer process boundaries and immutable market-state handoff | Implemented; user-confirmed code QA |
| QK-01–QK-03 | Optional Quack publication, authenticated consumption and authorization/lifecycle | Implemented; user-confirmed code QA |
| VR-01 | Exact-pinned native Black-76 30-calendar-day IV30 evidence for VRP | Code baseline implemented; real-data migration and sustained operational acceptance remain separate |

P0 implementation is not operational migration or acceptance. Cross-process
acceptance, source/native evidence migration, sustained live capture,
consumer migration and Quack activation remain separate gates. See
`docs/P0_IMPLEMENTATION_CLOSURE.md`.

### Next approved P1 sequence

| Order | ID | Workstream | Current state |
|---:|---|---|---|
| 1 | RD-01 | Redis process heartbeat | Implemented; target-environment QA/tests confirmed 2026-11-29. Opt-in real-Redis acceptance remains separate |
| 2 | RD-02 | Redis runtime dependency and lifecycle isolation | Background process-owned worker implemented; target-environment QA/tests confirmed 2026-11-29; opt-in real-Redis acceptance remains separate |
| 3 | RD-03 | Read-only Redis process-health visibility | Implemented; target-environment QA/tests confirmed 2026-11-30 |
| 4 | RD-04 | Redis recovery visibility | Background-only reconnect, bounded backoff and worker diagnostics implemented; target-environment QA/tests confirmed 2026-11-30 |
| 5 | MD-01 | Durable direct-capture handoff | Capture-side and continuous single-writer consumer code QA accepted (user-confirmed 2026-11-30); sustained operational acceptance remains separate |
| 6 | MD-02 | Bronze preservation and unified store ingestion | Generic append-only journal ingestion is implemented; native option-chain end-to-end owner-ingestion test added on 2026-11-30 (focused/full QA pending); broader source-family preservation, native replay integration and migration remain pending |
| 7 | MD-03 | Silver/Gold processing and publication | Versioned normalization, continuous analytics and point-in-time publication; pending |
| 8 | PT-01 | Data-root portability | Audit all paths and subprocess inheritance |
| 9 | TF-01 | Canonical candle policy | Enforce provider 1m source and completed-bar resampling everywhere |
| 10 | EV-01 | Evidence-path safety | Audit writers and enforce isolated destinations |

Work is sequential, one bounded tranche at a time. No parallel
implementation. The P1 scope and acceptance rules are maintained in
`docs/P1_IMPLEMENTATION_PLAN.md`.

### Reconciliation to the requested implementation sequence

The requested priority sequence remains the planning reference, but current
branch status must be read from the implementation evidence above:

- OP-01–03 and QK-01–03 are implemented; operational recovery and cutover
  acceptance remain pending and are tracked separately in the P0 closure plan.
- RD-01–04 are already implemented on this branch. Their real-Redis
  environment acceptance is still opt-in and pending; they are not the next
  unimplemented code tranche.
- MD-01 durable direct-capture handoff and the continuous single-writer
  consumer are implemented; sustained operational acceptance remains pending.
- MD-02 is in progress. Native option-chain exact-envelope validation exists,
  and an end-to-end journal-to-owner-to-Bronze integration test has been added.
  That test is not QA-accepted until focused and full repository gates pass.
- MD-03 and all downstream evidence, decision-context, dashboard and
  market_data.duckdb retirement work remain gated on MD-02 source contracts
  and Silver/Gold publication.

Thus the sequence is not being reset or silently reordered: completed RD/MD-01
code is retained, P0 operational acceptance remains open, and the next code
tranche continues MD-02 before MD-03.

### Separate P0 migration and operational acceptance

The completed OP/QK code baseline does not authorize cutover. The separate
migration/acceptance track must:

1. Inventory and back up the current operational and analytical stores.
2. Preserve provider observations and approved captured RV evidence.
3. Consolidate existing layer/native-IV30 stores into the Medallion target.
4. Build Silver and continuous Gold outputs from exact eligible inputs.
5. Publish point-in-time feature/regime/evidence bundles.
6. Migrate `paper_loop` and dashboard to the same published context.
7. Validate real multi-process operation, freshness, recovery, rollback and
   exact replay.
8. Retire `market_data.duckdb` only after all consumers migrate and acceptance
   is signed off.

See `docs/MARKET_DATA_MIGRATION_PLAN.md` and
`docs/OPTION_STREAM_MEDALLION_MIGRATION.md`. This work does not authorize
live trading or production cutover.

### Evidence-aware decision and dashboard target

Evidence is evaluated independently of strategy policy. Strategy-versioned
policy resolution determines whether each item is a hard gate, soft score,
confirmation, contradiction, observation, veto or risk-sizing input.
Observational evidence cannot influence eligibility, scoring, sizing or veto.

A published decision context pins Gold features, regimes, evidence evaluation
IDs, strategy/policy versions, quality, freshness, market-as-of and knowledge
cutoff. The paper loop and dashboard consume the same context. The dashboard
is read-only and displays the actual evaluation and policy impact; it does not
recalculate evidence.

After the Medallion and decision contracts are accepted, the remaining
product work is the Evidence Registry/Policy Framework, Decision Evidence
Bundle integration, Decision Intelligence Dashboard and evidence calibration
research. Correlated evidence and incremental predictive value must be
evaluated before observational items are promoted to active decision roles.


## Milestone 1 — Paper decision loop

**Status: Core live decision loop complete; FS4 complete; FS5 reliability evidence active.**

### Completed

- Dynamic NIFTY chain discovery.
- Unified option-stream schema.
- IV/Greeks, IV rank, RV, OI/PCR, liquidity, and regime research.
- Live 1m spot-candle capture and live spot-feature refresh.
- Real rolling 1m close history for realized volatility and intraday regime.
- Invalid realized-volatility guard: missing or zero RV is treated as unavailable.
- Live snapshot and status observability without querying DuckDB during loop operation.
- Pre-trade gates.
- Iron-condor monitor.
- Policy-gated paper decisioning; `BEAR|HIGH` correctly blocks iron condors.
- Paper orders, positions, P&L, and review.
- Dash console.
- Tests.
- MFT evidence persistence and daily evidence health reporting.
- IV analytics diagnostics: current IV, history bounds, valid observation count,
  IV rank, percentile, and calculation version.
- Per-leg iron-condor entry-premium persistence.
- Net-credit strategy marking and leg-level unrealized P&L reconciliation.
- Stale option-mark persistence, cycle-level reporting, and stale-mark alert events.
- Replay/live decision parity checks.
- Removed the redundant post-proposal regime-policy gate.
- End-to-end paper-order proposal, fill, position, marking, exit, and
  post-trade-review validation.
- Kill-switch order-block validation.
- FS4 availability-aware Gold feature retrieval.
- FS4 lineage-pinned decision bundles.
- FS4 exact replay.
- FS4 QA and tests passed.

## Medallion input-contract alignment — Active

The provider-acquired source contract remains:

- 1-minute candles for intraday source data.
- Daily candles as the separate canonical EOD series.
- Daily India VIX as a separate external volatility observation.
- Higher intraday intervals derived from 1-minute data through the shared,
  versioned completed-bar resampler.

This input contract does not imply that direct capture, Bronze durability,
Silver normalization, continuous Gold publication or paper-loop consumer
migration is complete.

The target live data path is:

```text
kite_stream
  -> durable capture intake journal
  -> Medallion store owner
  -> Bronze -> Silver -> Gold
  -> published point-in-time decision context
  -> paper_loop and dashboard
```

The target contains `medallion.duckdb`, `decisions.duckdb` and
`paper_orders.duckdb`. `market_data.duckdb` and the current standalone
layer/native-IV30 files are transitional. One Medallion store owner serializes
all writes to the Medallion database; `kite_stream` does not open it as a
competing writer.

### Remaining Medallion work

1. Establish durable direct live capture for spot and raw option observations.
2. Preserve original option quote marks through the native option-chain Bronze
   contract; do not treat enriched legacy option-stream rows as raw provider
   observations.
3. Consolidate existing option-stream and native-IV30 Bronze/Silver/Gold
   artifacts while retaining exact pins and audit provenance.
4. Complete Silver normalization, source revision, quality and quarantine
   contracts.
5. Continuously calculate spot features, option analytics, native Black-76
   IV30, RV/HAR-RV, VRP and canonical regimes in Gold.
6. Publish atomic, versioned, point-in-time feature/evidence bundles.
7. Migrate decision-loop and dashboard consumers to the same published bundle.
8. Retire the legacy market-data database only after consumer migration,
   reconciliation, replay, recovery and operational acceptance.

The current legacy live feature and daily-regime artifacts are not promoted
to canonical Gold status by configuration alignment alone.

## Provider-neutral reference-data Medallion path — Foundation implemented

The reference-data foundation now includes explicit provider capability
selection, immutable raw Bronze ingestion, exact-pinned Bronze verification,
and audited Silver assessments with dataset-specific normalizer plugins.
Silver replay revalidates the original Bronze batch, recomputes the exact
normalizer version, and resolves supersession before returning records.

Remaining before any reference dataset can feed native analytics:

- Implement and review dataset-specific normalizers for expiry calendars,
  risk-free rates, forward observations and corporate actions.
- Select and approve provider/source authority, licensing, precedence,
  revision semantics and coverage for each use case.
- Define dataset-specific quality, effective-time and point-in-time availability
  policies.
- Build Gold artifacts only from approved, exact-pinned Silver inputs.
- Keep research/decision eligibility and operational consumption as separate
  reviewed gates. No provider or source authority is selected by the current
  foundation; all assessments remain non-eligible.

## FS5 — Multi-day paper-loop reliability evidence

**Status: Active.**

### Objective

Run the existing NIFTY iron-condor paper decision loop reliably across multiple
complete NSE trading days and retain auditable evidence for every stage.

### Scope

- Run the paper loop across multiple complete trading days.
- Persist daily snapshots, feature availability, proposals, gates, paper orders,
  fills, positions, marks, exits, and post-trade reviews.
- Validate Gold retrieval and exact replay during live-loop operation.
- Treat unavailable or stale inputs as unavailable or blocked; do not fill gaps.
- Track failures by capture, Silver, Gold, retrieval, feature, gate, order,
  persistence, and review category.
- Produce daily reliability reports and a final multi-day closure report.
- Preserve `decision_eligibility_asserted=false`; do not assert trading authority.

### Acceptance criteria

- Multiple complete trading days run without unrecovered loop failure.
- Gold retrieval and replay remain stable during operation.
- Missing or invalid data blocks or marks features unavailable.
- Paper-order lifecycle remains stable.
- Persistent kill switch continues to halt the loop.
- Daily evidence health is reportable and persisted.
- Decision eligibility remains false and live trading remains disabled.

### Deliverable

- `output/fs5-paper-loop-reliability.zip`

### Remaining for full Milestone 1 closure

- Complete FS5 multi-day paper-loop reliability evidence.

## Milestone 2 — Research depth

### Completed

- Historical Parquet warehouse.
- Warehouse validation and research-grade day selection.
- IV surface, daily IV, IV regime, and RV regime research.
- Replay-based iron-condor backtest harness.
- Deterministic exit-lifecycle coverage.
- QuantStats equity-curve reporting and performance summaries.
- Paper-only strategy parameter experiments.
- Walk-forward experiment validation.
- Experiment ranking, exit-reason analysis, and promotion gating.
- Cash-stock swing strategy signal generator.
- Corporate-actions and earnings calendar.
- Stock-option liquidity, event-risk, defined-risk, execution-quality, and
  launch-readiness evaluators.
- Native authority-evidence completeness-report audit-trail lifecycle governance.
- Native authoritative availability and economic-validity evidence.
- Vectorbt research-only backtest adapter.
- Deterministic vectorbt backtesting.
- Real-price completed-trade vectorbt replay.
- Vectorbt backtest tests.
- Iron-condor historical backtester.
- Backtest CLI.
- Backtest readiness checks.
- Walk-forward reporting.
- Integrate iron-condor trade output with vectorbt backtesting.
- Add multi-leg vectorbt portfolio modeling.
- Connect walk-forward experiments to vectorbt evaluation.
- Add vectorbt CLI integration.
- Add regime-level vectorbt reporting.
- Add deterministic vectorbt run manifests.

### Remaining

- Independent governance/namespace authority and real lifecycle evidence.
- Complete required native strategy/analytics inputs and operational acceptance.

## Milestone 3 — Controlled execution

- Kite order placement behind an explicit, separately enabled configuration.
- Order reconciliation.
- Margin checks.
- Partial-fill handling.
- Rule-based exits and post-trade thesis monitoring.

## Milestone 4 — Expansion

- BANKNIFTY.
- Stock options.
- Stocks.
- Directional defined-risk debit/credit spreads.
- Multi-leg strategy library.

## References

- `docs/PLATFORM_DISCUSSION_DECISION_RECORD.md`
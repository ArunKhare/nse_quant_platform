# Roadmap

> **Current-state reconciliation — 2026-12-11**  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`  
> Inspected HEAD: `d19f71d9421ccc52778dc1cf1fc8b4008bf8b691`  
> This addendum supersedes older "current status" statements below; dated implementation checkpoints remain historical evidence.  
>  
> The checked-in `config/settings.yaml` currently sets `medallion.warmup.enabled: true`, with four versioned `multi_timeframe_trend` policies (1m, 15m, 60m and 4h), a 60-second evaluation interval and a five-instrument cycle limit. The MTF policy review still identifies those thresholds as candidates pending empirical coverage review. This is a configuration/governance mismatch, not evidence of policy approval or strategy readiness. No configuration change is made by this documentation correction. Warmup evaluation/checkpointing is distinct from Gold feature construction and paper-loop context-cache warmup; no realized-volatility warmup policy is configured.  
>  
> The legacy enriched option-stream Bronze-to-Silver/Gold path remains present in the owner, and the decision-context option-chain resolver still has a legacy cohort fallback. Native Research Black-76 Gold scheduling is implemented, but `medallion_audit.option_chain_gold_schedule` remains shared with the legacy cohort path. Native-only resolution and legacy producer retirement are not yet complete.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized.

## Current architecture programme — status and sequence (2026-12-02)

### Target persistence topology

The target has three primary DuckDB databases:

| Database | Owner | Responsibility |
|---|---|---|
| `medallion.duckdb` | Single Medallion store owner | Bronze, Silver, Gold, evidence evaluations and published decision-context bundles |
| `decisions.duckdb` | `paper_loop` | Decisions, consumed evidence, policy snapshots and decision audit |
| `paper_orders.duckdb` | execution runtime | Paper and live order intents, broker acknowledgements, fills, positions, exits and order lifecycle |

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
| 6 | MD-02 | Bronze preservation and unified store ingestion | Implementation and local QA user-confirmed complete (2026-12-01); MD2-03..MD2-06 acceptance runner added for full source inventory, Silver/Gold and native IV30 parity, audit lineage, and isolated backup/restore rehearsal; actual configured-source acceptance remains operator-run; no sidecar retirement or writer cutover authorized |
| 7 | MD-03 | Silver/Gold processing and publication | Substantial implementation present; not complete against the full continuous Gold/publication contract. See the MD-03 reconciliation below. |
| 8 | PT-01 | Data-root portability | Audit all paths and subprocess inheritance |
| 9 | TF-01 | Canonical candle policy | Enforce provider 1m source and completed-bar resampling everywhere |
| 10 | EV-01 | Evidence-path safety | Audit writers and enforce isolated destinations |

Work is sequential, one bounded tranche at a time. No parallel
implementation. The P1 scope and acceptance rules are maintained in
`docs/P1_IMPLEMENTATION_PLAN.md`.

## Historical requirement matrix to evolved roadmap crosswalk

The initial discrepancy matrix is retained as the historical baseline. The
17-step sequence dated 2026-11-30 is the current execution order. Requirement
IDs were refined as implementation scope became clearer; this is a scope
crosswalk, not a claim that the original definitions were identical.

| Historical ID / definition | Evolved roadmap mapping | Reconciliation rule |
|---|---|---|
| OP-01 — three independent operational databases | OP-01–03 operational ownership | Baseline code is implemented; runtime migration and recovery acceptance remain a separate P0 gate. |
| OP-02 — one writer per database | OP-01–03 operational ownership | Enforce process ownership at actual entry points; retain operational concurrency/restart acceptance. |
| OP-03 — separate decisions and paper orders | OP-01–03 operational ownership | Preserve the independent `decisions.duckdb` and `paper_orders.duckdb` owners; do not collapse this into market-state handoff alone. |
| QK-01–03 — publisher, reader, authorization | QK-01–03 | Code implemented; real multi-process/OS/service acceptance remains separate. |
| RD-01–04 — Redis configuration, lifecycle, health, recovery | RD-01–04 | Now implemented; optional real-Redis acceptance remains. |
| MD-01 — Medallion contracts | MD-01 foundation plus MD-02/MD-03 detailed pipeline stages | Contract foundation is not equivalent to a complete production pipeline. |
| MD-02 — Bronze/Silver/Gold integration | Evolved MD-02 Bronze preservation; evolved MD-03 Silver/Gold processing and publication | Track Bronze and Silver/Gold acceptance separately; the newer MD numbering is a decomposition of the earlier broad scope. |
| MD-03 — decision-ready Gold artifacts | Evolved MD-03 publication plus Evidence Registry/Policy, Decision Evidence Bundle and decision-loop migration | Gold artifact persistence/publication is not the same as a complete decision-ready context or consumer migration. |
| PT-01 — `TRADING_DATA_ROOT` | PT-01 | Original requirement retained; complete path-resolution audit remains. |
| TF-01 — canonical 1m candle policy | TF-01 | Original provider-source and completed-bar policy retained; reconcile all producers/consumers. |
| VR-01 — valid 30D IV input | P0 native IV30 evidence/migration acceptance; also related to analytics consolidation | This requirement is not removed because it is absent from the 17-row sequence. Preserve strict exact-pinned Black-76 evidence and fail-closed behavior. |
| EV-01 — evidence builder path protection | EV-01 | Original collision-protection requirement retained. |
| DOC-01/02 — project status/roadmap and canonical playbook governance | P2 documentation and governance controls | Reconcile canonical locations and registries; do not infer missing project YAML files are requirements to invent. |

The evolved sequence is authoritative for scheduling. The original matrix remains
a traceability source for acceptance criteria and must not be silently rewritten.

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
- MD-02 implementation and local QA are complete; user-confirmed on
  2026-12-01. The implementation includes exact-pinned native option-chain
  ingestion/replay, S2 surface persistence, source-family migration, native
  IV30 migration, and unified option-stream Bronze/Silver/Gold processing.
  MD2-03..MD2-06 are the separate acceptance gates: complete source inventory,
  Silver/Gold and native IV30 replay parity, migration/audit lineage, and
  isolated backup/restore recovery. The acceptance runner is implemented;
  execution against the actual configured source files and retained reports
  remains an operator action. Sidecar retirement, writer cutover, decision
  eligibility and live execution remain disabled.
- MD-03 is substantially implemented. The Medallion owner now resolves
  exact native option-chain Bronze recordings, constructs the source-pinned
  Research Gold observation artifact, combines it with the exact calendar,
  matched-forward and frozen-rate evidence already resolved by the owner, and
  publishes/replays Black-76 Gold through the same writer connection. A
  durable per-underlying/source-snapshot schedule records publication,
  idempotent retries and fail-closed blocks across restarts. The option-stream
  Gold feature builder still does not publish a decision bundle, native S2
  surface recordings remain Silver evidence, and complete Gold coverage for
  spot/candles, multi-timeframe features, RV/HAR-RV, VRP and regimes is not
  yet demonstrated. An atomic decision-context v1 publisher now exists: it
  requires exact IDs for six Gold/feature families, validates common market and
  knowledge cutoffs, and commits the immutable bundle, active head and outbox
  intent in one Medallion-owner transaction. Its API is not yet automatically
  scheduled or consumed by paper_loop/dashboard; VRP scheduling and continuous
  family coverage remain open. MD-03 must not be marked complete until those
  existing contract requirements are covered.
- MD2-03..MD2-06 remain separate MD-02 source/replay/lineage/recovery
  acceptance gates. Their acceptance runner exists, but operator execution
  against actual configured sources is not evidenced here. These gates do not
  erase the MD-03 code already implemented and do not by themselves authorize
  consumer cutover.

Thus the sequence is not being reset or silently reordered: completed
RD/MD-01 and MD-02 implementation are retained, P0 operational acceptance
remains separate, and the MD-03 implementation already present is recognized
without claiming the remaining publication and consumer contracts complete.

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

Implementation exists across several of these areas; the remaining work is
integration and acceptance rather than starting each area from zero. The
item-level reconciliation below distinguishes implemented foundations from
end-to-end decision-context completion. Correlated evidence and incremental
predictive value must be evaluated before observational items are promoted to
active decision roles.


### Roadmap items 9–17 — implementation reconciliation (2026-12-03)

The numbers and names below retain the existing roadmap labels. Status is
based on the current branch implementation, not on whether an earlier plan
called the item planned or open.

| Item | Existing roadmap work | Reconciled status | Implementation evidence and remaining boundary |
|---:|---|---|---|
| 9 | Evidence Registry and Policy Framework | Partial — immutable registry plus bounded policy-impact assessment implemented; QA pending | Six stable family identities, content-addressed strategy/policy snapshots and immutable source-build evaluations are persisted and verified by context read/replay. A deterministic, content-addressed impact assessment now evaluates the published VRP hard gate against the pinned strategy threshold and the institutional-regime hard gate only when the classifier is complete, canonical, non-provisional and carries explicit `research_only=false` and `eligibility_approved=true` decision-use approval flags. Unresolved confirmation/active-role semantics fail closed. Calibration, correlation/double-counting and predictive-value acceptance remain open. |
| 10 | Decision Evidence Bundle | Partial — exact source, policy, evaluation and policy-impact pins embedded in the immutable context; latest impact tranche QA pending | Context pins the policy snapshot and six exact evidence evaluation IDs alongside Gold member pins and freshness. The policy-impact assessment is content-addressed within the context and verified on read/replay. The freshness/provenance dashboard tranche and published Gold family-result summaries have user-confirmed target-Windows QA passed on 2026-12-03. The new policy-impact projection is pending its own QA. The context remains decision-ineligible. |
| 11 | Decision-loop migration to published Gold | Partial — context-only consumer boundary QA passed (user-confirmed 2026-12-04); legacy `core.loop.py` and `run_platform.py` compatibility entry points are now explicitly quarantined with regression coverage; sustained operational acceptance pending | The non-replay runner passes no market-data store and consumes a bounded in-memory cache populated by the dedicated background relay worker. The decision cycle performs in-memory lookup/freshness validation only. Context-only `DecisionLoop` does not instantiate legacy `FeatureStore`, `SpotFeatureService`, `FeatureAvailabilityChecker` or store-backed evidence readers, and has no legacy analytics fallback. The new regression tests exercise receipt-cache-to-consumer flow, six Gold family/evaluation pin audit projection, false-eligibility entry blocking, no order submission and open-position blocking when Gold quote context is unavailable. This is code-level evidence only; actual process recovery, latency/memory, multi-day operation, all-position quote/mark parity, strategy adapter approval and full Gold/evidence acceptance remain open. The current published context remains decision-ineligible and the runner uses `PaperBroker`. |

| 12 | Legacy `market_data.duckdb` retirement | Not authorized; blocked by active legacy writers/readers and migration/operational acceptance | `kite_stream` still opens and writes `operational/market_data.duckdb` and publishes legacy market-state history/Quack artifacts. The old `core.loop.py` and `run_platform.py` entry points are now quarantined and cannot instantiate the default `DuckDBStore()`; other legacy readers/writers and the capture owner remain to be inventoried and migrated or quarantined. Do not delete, rename, redirect or disable either store until all writers/readers are migrated or quarantined, source reconciliation and capture parity pass, published-Gold consumer/dashboard acceptance and exact replay pass, and backup/restore plus rollback are rehearsed. |
| 13 | Data-root and candle policy | Partial | `TRADING_DATA_ROOT` rebases Parquet and Medallion roots; provider 1m intake and session-aware completed-bar resampling exist. Full path/subprocess audit, durable restart cursor, common live/offline resampling and governed official-calendar update process remain. |
| 14 | Remaining MD-01–03, PT-01/TF-01 and EV-01 | Reconcile by existing labels; not a new workstream | MD-01 implementation and local QA are user-confirmed; operational recovery/multi-day acceptance remains. MD-02 implementation and local QA are user-confirmed; MD2-03..MD2-06 source/replay/lineage/recovery acceptance remains operator-run. MD-03 has atomic six-family context publication, durable relay/inbox, read-only dashboard receipt visibility, continuous coverage verification and configurable family freshness assessment. The context-only consumer, active instrument processing registry, bounded SQL scheduling and background relay/cache worker are implemented; local tests and QA were user-confirmed passed on 2026-12-03. A deterministic, immutable policy-impact assessment is now generated and verified with context read/replay; target-Windows QA is pending. Sustained runtime acceptance, complete Gold coverage, evidence calibration/correlation and final strategy/policy decision eligibility remain open. PT-01 and TF-01 remain partial; EV-01 remains open for full writer/destination audit and collision protection. |
| 15 | Decision Intelligence Dashboard | Partial — freshness/provenance and published Gold result summaries passed user-confirmed QA on 2026-12-03; policy-impact panel QA pending | The Dash console reads receipt-confirmed immutable context from the same relay event delivered to `paper_loop`, without opening either DuckDB or deriving decisions. It renders per-family freshness, policy identity, evaluation IDs and exact published Gold family outputs. It now also renders the immutable policy-impact assessment produced by the Medallion publisher, including each family's role/status/effect/reason and the aggregate blocking status. No result is recalculated in the dashboard; the dashboard is a read-only projection. Decision eligibility remains FALSE. The new policy-impact panel requires target-Windows QA and full quality gates; evidence calibration, correlation analysis and broader role semantics remain open. |
| 16 | Documentation and governance | Ongoing | Charter, migration contracts, implementation plans and roadmap exist. Their status statements and acceptance distinctions are being reconciled; keep the requirement crosswalk and source-of-truth hierarchy current. |
| 17 | Evidence calibration and research | Partial | Evidence plugins, experiments, walk-forward validation, robustness and regime-review foundations exist. Formal evidence-family calibration, correlation/double-counting analysis and incremental predictive-value acceptance remain. |

**MD-03 completion test:** the native option-chain-to-Black-76 Gold path now
has owner-managed exact source/reference resolution, continuous owner-cycle
invocation, durable publication receipts, idempotent replay and restart-safe
status. The atomic six-family point-in-time context, durable paper-loop relay,
read-only receipt-confirmed dashboard visibility and configurable family
freshness assessment are implemented and user-QA accepted (2026-12-02).
Freshness policy is configurable and currently starts in `observe` mode;
`enforce` blocks publication for any non-fresh required family. Freshness is a
publication-quality control, not decision or execution eligibility. The
remaining MD-03 closure criteria are sustained complete Gold coverage for
all approved analytics families, evidence calibration and
correlation/double-counting analysis, target-Windows QA and acceptance of the
new immutable policy-impact assessment, and explicit strategy/policy decision
eligibility approval. The paper-loop context-only consumer cutover is
implemented; sustained latency, memory, recovery and fail-closed operational
acceptance remain operator-run gates.
The option-chain feature Gold and native S2 Silver records are not substitutes
for the common context. No eligibility or live-trading authority is implied.

The durable relay now has a versioned, opt-in retention policy. The Medallion
owner archives delivered event/receipt pairs only after both event creation
and receipt clocks exceed the configured hot-retention window, verifies the
original bytes and a content-addressed monthly manifest, and only then removes
hot copies. Unacknowledged events, malformed/conflicting files, paper-loop
inbox rows, Medallion outbox audit rows and immutable context bundles are
never compacted. Archive retention is indefinite. The policy defaults
disabled pending operator review of archive storage and recovery.

## Low-latency decision and dual-mode execution — first event-transport tranche implemented; hot path incomplete

The execution target supports both paper trading and live Kite broker execution
through one shared event-driven decision and pre-trade risk path. Paper remains
the default mode. Live mode remains disabled until the actual broker adapter,
risk/authorization controls, reconciliation, recovery and operational
acceptance are complete and separately authorized.

The target design is documented in
`docs/LOW_LATENCY_DECISION_AND_DUAL_EXECUTION_ARCHITECTURE.md` and charter
1.3.0. Its core requirements are:

- Event-driven market-event evaluation; the 15-second decision cadence is
  supervisory/slow-cycle only, not the hot path.
- A single Kite feed owner fans normalized, sequenced events to a bounded
  low-latency decision transport and the durable Medallion capture handoff.
- The decision runtime updates hot in-memory market state incrementally and
  consumes the latest atomically published, immutable Gold context. It never
  waits for Bronze/Silver/Gold work or performs historical scans/analytics
  rebuilds during decision evaluation.
- Mandatory warmup is scoped by instrument, analytics family and timeframe.
  Restart reconstructs from durable Bronze/Silver; READY does not grant
  strategy eligibility or execution authorization.
- Paper and live modes share strategy evaluation, risk checks, immutable
  order intents, position semantics and audit identity. Exactly one execution
  adapter is selected per process/session.
- Live execution requires actual authenticated Kite API integration,
  idempotent order submission, partial-fill and cancellation lifecycle,
  funds/margin controls, broker order/trade/position reconciliation, kill
  switch, restart recovery and explicit session authorization.
- Feed gaps, stale data/context/risk state, warmup failures, broker ambiguity
  or reconciliation mismatches fail closed for new risk-increasing orders.
- Tick-to-decision and tick-to-broker-ack latency are separately instrumented;
  numeric P50/P95/P99 SLOs are set only after representative target-environment
  measurements.

Current implementation status (verified in code on `feat/md03-evidence-calibration`, 2026-12-05): the paper runner remains paper-only; KiteBroker is a non-executing placeholder; and the native controlled-execution gateway returns a placeholder order identity rather than placing an order. `kite_stream` publishes bounded, normalized, session-sequenced events through the authenticated IPv4-loopback publisher. When `decision_event_transport.enabled` is true, `scripts/run_paper_loop.py` starts `DecisionEventServer`, feeds a bounded `DecisionEventInbox`, and maintains latest-event state per instrument. The paper-loop thread drains ordered event batches and invokes a context-only `DecisionLoop` cycle on market events, rather than waiting for the next context poll. Event sequence/freshness, batch identity and hot-state cardinality are audited. Authentication, disconnect, sequence, inbox-overflow and hot-state-capacity faults fail the paper runtime closed. This is an event-triggered context decision path, not yet direct incremental tick-derived strategy evaluation: the context-only gate requires a fresh valid spot tick from hot state, but the strategy/evidence adapter still consumes immutable Gold context, and option hot-state values are not substituted for Gold features or position marks. New-entry eligibility remains false. Transport is disabled by default and requires the same 43-character URL-safe token in both processes. Durable capture remains independent of paper-runtime evaluation. The checked-in YAML currently enables analytics warmup (`medallion.warmup.enabled: true`) with candidate MTF policies for 1m, 15m, 60m and 4h. Empirical Silver coverage review and threshold approval remain open (`docs/MTF_4H_POLICY_REVIEW.md`), so this is a configuration/governance mismatch rather than approved policy activation. Operator-controlled restart/resynchronization is implemented with inbox session/sequence enforcement and a fresh-spot readiness requirement; target-Windows QA of this recovery tranche, multi-process soak, automated durable replay-based hot-state reconstruction and measured latency remain open. Existing P4 governance/completion envelopes do not prove working broker integration or operational acceptance.

Delivery order is sequential: complete streaming ingress and recovery
(including operator resynchronization acceptance); hot-state and immutable
context serving; warmup-gated incremental decision runtime; shared order-intent
and paper lifecycle; actual Kite live adapter and broker event
lifecycle; risk/authorization/reconciliation/recovery acceptance; shadow and
paper soak; then separately authorized limited live pilot. No live enablement
is implied by documentation, code completion, or unit tests alone.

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


## Native IV30 surface on unified Medallion — owner-side S2 recording QA accepted; paper-loop serving transport in progress

The native surface recorder now supports the single Medallion owner connection.
It verifies exact journal-imported Bronze event, session receipt, segment
receipt, retained artifact and audit pins through the unified Bronze verifier,
then persists immutable silver.s2_surface_variants and its audit job in the
same medallion.duckdb connection. The owner-only Bronze verifier does not
manage transaction boundaries.

The Medallion consumer initializes the native surface Silver table during its
existing single-writer startup. The read-only provider can use one read-only
Medallion connection for exact Bronze replay and Silver recording verification.

**Focused QA for the unified native surface integration (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_capture_consumer.py -q
uv run ruff check src/nse_quant/data_platform/native_surface_recording.py tests/data_platform/test_native_surface_recording.py
uv run mypy src/nse_quant/data_platform/native_surface_recording.py tests/data_platform/test_native_surface_recording.py
```

Then run the repository-wide gates in Section 11. This regression uses synthetic
reviewed calendar/forward/rate artifacts and verifies software equivalence; it
does not approve provider authority, real-data acceptance, paper-loop cutover,
or sidecar retirement.

The dedicated sidecar provider remains available for rollback. A focused
integration regression now drives four expiry snapshots through the existing
capture journal and Medallion owner, builds the same surface from sidecar and
unified Bronze, persists/retries the unified recording through the owner's
single connection, and verifies read-only replay/provider equivalence. The
test also asserts that decision eligibility remains false. The user confirmed
focused and full QA passed for this integration tranche on 2026-11-30. No
configured provider cutover, historical backfill, surface rebuild, or sidecar
retirement is implied.

## Provider-neutral reference-data Medallion path — generic foundation and three native surface normalizers implemented; QA pending

The reference-data foundation now includes explicit provider capability
selection, immutable raw Bronze ingestion, exact-pinned Bronze verification,
and audited Silver assessments with dataset-specific normalizer plugins.
Silver replay revalidates the original Bronze batch, recomputes the exact
normalizer version, and resolves supersession before returning records.

Remaining before any reference dataset can feed native analytics:

- Implement and review the remaining dataset-specific normalizers, including
  corporate actions; native expiry-calendar, risk-free-rate and matched-forward
  normalizers now exist, with focused/full QA pending.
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

## Milestone 3 — Controlled execution (paper and live)

**Target:** one shared decision/risk/order-intent path with separately selected
paper and live broker adapters. Paper remains default; live remains disabled
until all operational gates and explicit session authorization pass.

- Event-driven, low-latency market-event decision runtime and measured
  tick-to-decision/tick-to-broker-ack latency.
- Shared immutable order-intent contract and execution-mode router.
- Paper lifecycle parity: idempotency, acknowledgements, partial fills,
  cancellations, fees/slippage, positions, exits and reconciliation.
- Actual authenticated Kite order placement, modification and cancellation;
  broker order/trade/position/funds/margin updates and recovery.
- Stable client idempotency identity and safe handling of ambiguous submit
  outcomes; no blind resubmission.
- Pre-trade risk, margin, exposure, liquidity, price collars and session-level
  authorization; persistent kill switch and emergency risk-reduction policy.
- Startup/reconnect/continuous broker reconciliation; mismatch blocks new
  risk-increasing orders.
- Shadow evaluation and representative paper soak before a separately
  authorized, tightly limited live pilot.

**Current status (2026-12-05):** authenticated TCP publisher/receiver, bounded paper-runtime inbox, per-instrument latest-event state and event-triggered context-only decision wake-up are implemented in code. Direct tick-derived strategy/feature evaluation, use of tick hot state for position marks, automated durable replay-based hot-state reconstruction, target-Windows QA of operator recovery, representative multi-process soak and measured latency remain incomplete. Operator-controlled process restart, new-session sequence reset and fresh-spot resynchronization are implemented. Actual live Kite order API
integration is not implemented. The current KiteBroker and controlled-execution
gateway are not production broker integration. Governance P4 envelopes are
not operational proof.

## Milestone 4 — Expansion

- BANKNIFTY.
- Stock options.
- Stocks.
- Directional defined-risk debit/credit spreads.
- Multi-leg strategy library.

## References

- `docs/PLATFORM_DISCUSSION_DECISION_RECORD.md`

The three native surface normalizers are implemented in
`native_surface_reference_normalizers.py`: timestamped expiry-calendar
snapshots, expiry-specific continuously compounded risk-free rates, and
independently observed matched forwards. Focused tests exercise exact Bronze
ingestion, Silver normalization, exact replay and quarantine. This tranche
does not select a provider, establish source authority, build active artifact
pins, schedule owner-loop processing, publish Gold or grant eligibility.
See `docs/NATIVE_SURFACE_REFERENCE_NORMALIZERS.md`. Focused/full QA is pending.

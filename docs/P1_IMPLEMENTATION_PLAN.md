# P1 Architecture Implementation Plan

> **Retirement update (2026-12-26):** The legacy Parquet warehouse and warehouse-backed backtest CLIs have been removed. This plan is historical where it describes those paths; backtest and experiment callers now provide snapshots explicitly.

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

**Status:** In progress  
**Last reconciled:** 2026-12-11  
**Working branch:** `chore/legacy-analytics-retirement-20261210`  
**Historical PR base:** `feat/md02-native-surface-integration`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` v1.3.0, approved P1 priority matrix, and migration contracts  
**Prerequisite:** OP-01–03 and QK-01–03 code-level P0 implementation QA confirmed by user on 2026-11-29. P0 operational acceptance and data migration remain separate gates.

## 1. Target architecture

The target has three primary DuckDB databases:

| Database | Owner | Responsibility |
|---|---|---|
| `medallion.duckdb` | Single Medallion store owner | Bronze, Silver, Gold, evidence evaluations and published decision-context bundles |
| `decisions.duckdb` | `paper_loop` | Decisions, consumed evidence, policy snapshots and decision audit |
| `paper_orders.duckdb` | `paper_loop` | Paper orders and lifecycle |

`market_data.duckdb` and the existing standalone Bronze/Silver/Gold/native-IV30 files are transitional. They must not be treated as target stores. Their migration and retirement are governed by `docs/MARKET_DATA_MIGRATION_PLAN.md`.

The target live flow is:

```text
Kite -> kite_stream -> durable capture intake journal
     -> Medallion store owner
     -> Bronze -> Silver -> Gold
     -> published point-in-time decision context
     -> paper_loop -> decisions.duckdb / paper_orders.duckdb
                       dashboard (read-only)
```

The capture process remains the sole source capture owner. One Medallion
store-owner process serializes all writes to `medallion.duckdb`. The durable
intake journal is a transport/recovery boundary, not another database or
source of truth.

## 2. P0 implementation baseline — completed code scope

| ID | Requirement | Status |
|---|---|---|
| OP-01–OP-03 | Operational store ownership, single-writer process boundaries and immutable market-state handoff | Code-level implementation and user-confirmed QA complete |
| QK-01–QK-03 | Optional Quack publication, authenticated consumption and authorization/lifecycle | Code-level implementation and user-confirmed QA complete |
| VR-01 | Exact-pinned native Black-76 30-calendar-day IV30 evidence for VRP | Code baseline implemented; real-data migration and sustained operational acceptance remain separate |

P0 implementation does not mean that operational data has been migrated,
the target Medallion architecture has been cut over, Quack is activated,
or production/live trading is authorized. The P0 closure document remains
authoritative for the distinction between implementation and operational
acceptance.

## 3. Approved P1 scope

| ID | Workstream | Scope boundary |
|---|---|---|
| RD-01–RD-04 | Redis operational capabilities | Optional telemetry/health and only explicitly approved cache capabilities. Redis is never authoritative for market data, decisions, orders, positions, risk or eligibility. |
| MD-01–MD-03 | Medallion | Durable direct-capture handoff, Bronze preservation, Silver normalization/quality, continuous Gold computation, publication and point-in-time retrieval. |
| PT-01 | Data-root portability | Consistent `TRADING_DATA_ROOT` resolution across the three target databases, intake journal, immutable artifacts, scripts and subprocesses. |
| TF-01 | Candle policy | One canonical provider-captured 1-minute source; higher intraday intervals derived through the approved completed-bar resampler. |
| EV-01 | Evidence-path safety | Governed, isolated destinations for evidence/research outputs; prevent collisions with source evidence, primary databases and published artifacts. |

The requirement IDs remain the approved priority labels. Detailed acceptance
criteria must be reconciled with the existing module contracts and approved
requirement matrix before each implementation. This plan does not invent
missing RD/MD acceptance requirements or widen their authority.

## 3.1 Live analytics warmup

Warmup is evaluated from validated Silver/source observations and does not
depend on Gold. The deterministic evaluator is implemented in
`analytics_warmup.py`; durable checkpoint persistence/reconstruction is
implemented in `analytics_warmup_store.py`.

- The existing Medallion store owner initializes the checkpoint schema inside
  `medallion.duckdb`; it remains the only writer.
- Immutable checkpoint records are SHA-256 addressed. Per-scope heads use
  expected-prior compare-and-swap; audit attempts use the existing
  `medallion_audit` ledger.
- Restart restoration verifies the checkpoint hash, successful audit lineage,
  expected policy hash and exact source pins. Invalid or mismatched state fails
  closed.
- Warmup remains separate from Gold publication and decision eligibility.
- **RV/HAR-RV adapter implemented; user-confirmed QA passed 2026-11-30:**
  `medallion_har_rv_warmup.py` reads point-in-time provider-captured
  `silver.market_candles_1m` revisions, requires 275 complete regular NSE
  sessions (274 daily RV observations), and binds each session to a SHA-256
  manifest of its 1m observation/revision/payload identities. It evaluates
  the existing warmup policy and can persist the immutable checkpoint through
  the existing Medallion audit/CAS store. The HAR-RV forecast remains
  diagnostic-only and never grants gate or decision eligibility.
- **Multi-timeframe adapter implemented; focused QA user-confirmed passed 2026-12-03:**
  `medallion_multi_timeframe_warmup.py` evaluates only explicitly requested
  `1m`, `15m` and `60m` scopes using the existing NSE-session-anchored
  resampler and exact as-of Silver revisions. It checks source-minute quality,
  requires the requested history depth (60, 16 and 61 completed buckets by
  timeframe), pins selected sessions with SHA-256 source manifests and can
  persist each timeframe checkpoint through the existing audited CAS store.
  It does not add intervals, calculate/publish Gold, or grant decision
  eligibility. The Medallion owner now invokes bounded warmup evaluation from
  its scheduled owner cycle using the governed policy registry and active
  instrument registry. The checked-in YAML enables four MTF policies; the
  empirical policy review remains pending, so this configuration conflicts
  with the documented approval gate. No realized-volatility warmup policy is
  configured.

Focused acceptance:
`uv run pytest tests/data_platform/test_analytics_warmup.py tests/data_platform/test_analytics_warmup_store.py tests/data_platform/test_medallion_har_rv_warmup.py tests/data_platform/test_medallion_multi_timeframe_warmup.py -q`
plus owner integration, Ruff, mypy and full pytest.

## 3.2 Native analytics storage reconciliation

The code-inspected storage inventory, current writer/reader boundaries, unified Gold contract requirements and sequential migration gates are maintained in [`docs/NATIVE_ANALYTICS_CONSOLIDATION.md`](NATIVE_ANALYTICS_CONSOLIDATION.md). This is the implementation reference for consolidating native IV30, Black-76 research artifacts and option-stream analytics. The inventory is not a cutover authorization; exact-pinned replay, single-writer ownership and rollback gates remain mandatory.

### 3.2.1 TF-01 — provider-captured 1-minute intake foundation

The capture journal now supports an explicit `kite_rest_historical` source
identity while preserving the existing `kite_websocket` default. Source identity
is sealed in session metadata and every event envelope; the Medallion consumer
validates that identity and ingests the historical source into Bronze without
passing it through the decoded-tick Silver normalizer.

This was the journal-only milestone. It is superseded by section 3.2.2, which
adds provider 1-minute polling and the canonical Silver candle dataset.
Session-aware resampling and the RV/HAR-RV family adapter are implemented and user-QA accepted; multi-timeframe warmup implementation is in focused QA.
Tick-aggregated live bars remain transitional and must not be relabelled as
canonical candles.

### 3.2.2 TF-01 — provider 1-minute Bronze/Silver path

The `kite_stream` owner now polls Kite REST for completed 1-minute candles and
writes provider-returned candle records through a dedicated source-aware,
audited capture journal. Historical payloads use `historical_import` provenance
and are ingested by the existing Medallion store owner. The consumer normalizes
validated records into immutable `silver.market_candles_1m` revisions keyed by
provider instrument and candle timestamp; exact revisions are idempotent.

The REST response is a decoded SDK record, so the journal stores its
canonicalized JSON representation rather than claiming raw HTTP bytes. The
poller keeps its high-water timestamp and recent revision fingerprints in
process memory; restart cursor recovery remains open. Session-aware validation
and resampling are implemented in
`market_data/session_candle_resampler.py`. The Medallion adapter selects exact
latest-as-of Silver revisions and returns their observation/revision/payload
pins. It validates the NSE session minute grid, reports gaps/duplicates/
conflicting revisions/out-of-session bars, excludes affected higher-timeframe
buckets and never emits a truncated final bucket. Configured special sessions
now resolve to their declared bounds; multiple special sessions on one date
require explicit selection. Holiday closures and special sessions still come
from governed `trading_calendar` configuration; this implementation does not
fetch or certify the official NSE calendar. No derived candle persistence, Gold publication or decision eligibility is
granted by this tranche. RV/HAR-RV warmup reads the canonical 1m Silver revisions
and records only its separate warmup checkpoint.

Focused acceptance:
`uv run pytest tests/market_data/test_session_candle_resampler.py tests/core/test_trading_calendar.py -q`
plus Ruff, mypy and full pytest.

## 3.3 Historical requirement-ID reconciliation

The initial discrepancy matrix is the historical baseline; the evolved
17-step roadmap dated 2026-11-30 governs scheduling. In particular, the
original MD-01 (Medallion contracts), MD-02 (Bronze/Silver/Gold integration)
and MD-03 (decision-ready Gold artifacts) were broad scopes that have since
been decomposed: current MD-02 is Bronze preservation/unified ingestion, and
current MD-03 is Silver/Gold processing/publication. Original MD-03's
end-to-end decision-ready outcome additionally depends on the Evidence
Registry/Policy Framework, Decision Evidence Bundle and decision-loop migration.
Do not use the evolved IDs to erase original acceptance criteria.

The original OP-03 separate decisions/paper-orders ownership, VR-01 strict
30-day native IV30 evidence, PT-01, TF-01, EV-01 and DOC-01/02 governance
requirements remain traceable even where the evolved sequence groups them or
does not repeat their IDs. See the crosswalk in `docs/ROADMAP.md`.

### 3.4 MD-03 — configurable decision-context freshness policy

The Medallion owner now accepts a typed, versioned
`medallion.decision_context_freshness` policy. The policy is configurable
without code changes and records a canonical SHA-256 identity, per-family
market age, knowledge age and publication-lag limits, timeframe-specific MTF
limits, and NSE-session limits for daily HAR-RV and institutional-regime
families.

The initial configuration uses `observe` mode. It persists exact member pins,
policy identity/hash, per-family measured ages, limits, status and reasons in
`medallion_audit.decision_context_freshness_audit`, and embeds the assessment
in newly published immutable context payloads. `enforce` mode blocks context
publication when any required family is stale, missing, invalid or deferred.
The unchanged-pin shortcut now runs only after freshness is reevaluated; a
policy hash change forces a new assessment/publication. Freshness remains a
publication-quality control only and never asserts decision or execution
eligibility.

The daily family age clock uses the governed NSE calendar, including
configured holidays and special sessions. MTF thresholds are resolved for
every timeframe in the exact configured Gold artifact; an unconfigured
timeframe is invalid. The MTF Gold builder remains responsible for selecting
completed bars only; freshness does not relax or replace its completed-bar
contract.

Focused tests cover policy validation, canonical policy identity, family
freshness, timeframe-specific limits, session-aware daily age and fail-closed
future/invalid clocks. User-confirmed Windows QA and full repository quality
gates passed on 2026-12-02. This accepts the implementation/test tranche; it
does not constitute sustained live-session freshness calibration or authorize
switching the configured mode from `observe` to `enforce`.


### 3.5 MD-03 — verified decision-context relay archive and compaction

The retention policy identity is `decision-context-relay-retention@1`.
Configuration is opt-in (`enabled: false`), with a 30-day hot-retention
window, a bounded maximum of 100 event pairs per owner cycle, and a
60-minute compaction cadence. Both event
creation and receipt clocks must be at or before the retention cutoff, and
the exact Medallion outbox row must be `DELIVERED` with a delivery clock equal
to the durable receipt clock.

Each eligible pair is archived byte-for-byte under content-addressed paths.
The monthly manifest is itself content-addressed and records event identity,
source payload digest, archive paths, byte counts and SHA-256 hashes. The
owner verifies both archive files and the manifest by reading them back.
Only after successful verification are hot files removed. A restart after
manifest creation but during the two-file cleanup verifies the manifest and
archive objects before removing any remaining hot copy. Existing archive
objects must match exact bytes; conflicts fail closed.

Unacknowledged events remain hot indefinitely until receipt reconciliation.
Malformed, conflicting, rejected and not-yet-expired files are never
compacted. Archive retention is indefinite. No deletion is performed against
Medallion context bundles, Medallion outbox audit rows, paper-loop inbox
records or paper-order records. This is transport archival only and does not
alter decision eligibility or paper-only execution controls.

Operator enablement requires confirming the archive directory is on the
intended durable/backup-managed volume and testing restore access. Unit tests
do not constitute archive-volume or recovery acceptance.

Focused acceptance:
`uv run pytest tests/data_platform/test_medallion_decision_context_relay.py tests/data_platform/test_medallion_runtime_settings.py -q`
plus focused Ruff/mypy, full repository quality gates and archive restore
inspection in the target environment.


### 3.6 MD-03 — versioned evidence registry and policy-bound evaluations

The six exact context families now have stable registry identities. The
Medallion owner persists immutable, content-addressed strategy configuration
and evidence-policy snapshots, then creates one immutable evaluation record per
family/build/policy-role tuple. Each evaluation pins the exact source build and
payload hash and records the assigned role. The context payload references all
six evaluation IDs and the policy snapshot; read and exact replay verify those
references against the persisted records.

The initial iron-condor policy assigns spot features and multi-timeframe
features as confirmations, HAR-RV and option-chain as observations, and VRP
and institutional regime as hard-gate roles. These are policy classifications,
not independent execution of gates: the registry records provenance and role
only. It does not calculate scores, apply vetoes, size positions or grant
eligibility. The context continues to assert decision_eligibility_asserted=false.

Strategy identity is content-addressed from the exact configured strategy
profile; policy identity includes the explicit policy ID/version and complete
family-role map. A role or strategy configuration change creates a new policy
snapshot and new evaluation IDs. Legacy context bundles without registry
references remain readable and exactly replayable.

Focused acceptance:
uv run pytest tests/data_platform/test_medallion_evidence_registry.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_medallion_decision_context_owner_schedule.py tests/data_platform/test_medallion_runtime_settings.py -q
plus Ruff, mypy and full repository gates.

**Read/replay isolation correction:** `verify_bundle_evidence` now validates the
already-initialized registry schema through catalog reads and performs only
SELECT/metadata reads. It no longer calls the registry initializer from
context verification, so reading or replaying a bundle cannot create schemas
or tables. A read-only DuckDB regression test verifies both successful
verification against an initialized store and fail-closed behavior when the
registry schema is absent. Target-Windows QA for this correction is pending.

### 3.7 MD-03 — receipt-confirmed dashboard freshness and evidence provenance

The read-only Dash decision-context panel renders the freshness assessment and
evidence-registry references already embedded in the exact receipt-confirmed
context payload. For each of the six context families it displays the immutable
Gold build ID, freshness status and reason, measured market/knowledge age,
publication lag, configured limits where present, assigned policy role and
immutable evaluation ID. It also displays the freshness policy identity/mode
and evidence policy snapshot identity.

This is a presentation-only change. The dashboard reads the paper-loop
receipt-confirmed relay payload and does not open DuckDB, independently assess
freshness or recalculate evidence. The registry role field remains
provenance/classification metadata; it does not itself execute hard gates,
scores, vetoes or risk sizing. Missing optional freshness/evidence metadata is
shown as `NOT PINNED`, not inferred. The decision-eligibility assertion
remains FALSE.

Focused acceptance:
`uv run pytest tests/ui/test_dashboard_regime_vocabulary.py -q`
plus Ruff, mypy for the changed module, full repository pytest and
`git diff --check`. User-confirmed target-Windows QA and tests passed on 2026-12-03.

### 3.8 MD-03 — published Gold family-result visibility

The dashboard now renders compact, family-specific summaries from the exact
published Gold member payloads already carried by the receipt-confirmed
decision-context bundle. It displays the spot-feature values and quality,
multi-timeframe alignment/trends and completed-bucket counts, HAR-RV forecast
and diagnostic-only status, the already-published VRP gate result and its
inputs/thresholds/reasons, institutional-regime label and research-only
qualification, and option-chain quality/selected market measures.

This is a read-only projection of immutable source payloads. It does not
recompute any feature, forecast, regime, VRP result or policy impact. In
particular, the published VRP gate result remains distinct from the evidence
registry's family-role classification. HAR-RV and institutional-regime
research-only/provisional constraints remain visible; this change does not
promote them. No strategy-level hard-gate/score/veto/sizing policy is executed,
and decision eligibility remains FALSE.

Focused acceptance:
`uv run pytest tests/ui/test_dashboard_regime_vocabulary.py -q`
plus Ruff, mypy for the changed module, full repository pytest and
`git diff --check`. Target-Windows focused tests, Ruff, mypy, full `pytest -q` and
`git diff --check` were user-confirmed passed on 2026-12-03.

### 3.9 MD-03 — immutable strategy evidence-policy impact assessment

The Medallion context publisher now derives a deterministic policy-impact
assessment from the exact six published Gold member payloads and the
content-addressed strategy configuration already pinned by the evidence
policy. The assessment is embedded in the immutable decision-context evidence
document and is recomputed/verified on context read and exact replay. It is
versioned and content-addressed; it adds no mutable store, database reader or
decision-loop work to the hot path.

Only existing source-contract and strategy-configuration semantics are applied:
- VRP hard-gate impact uses the existing published Gold `gate.available` and
  `gate.passed` values. Its configured minimum must exactly match the
  strategy-version-pinned `vrp_gate.minimum_vrp`; missing or mismatched
  configuration fails closed.
- Institutional-regime hard-gate impact requires a complete, canonical,
  non-provisional result with explicit `research_only=false` and
  `eligibility_approved=true` flags, then checks the exact strategy-version-
  pinned canonical allowed/blocked regime lists. The current classifier
  publishes observation-mode/provisional output without explicit decision-use
  approval, so it remains unresolved and is assessed as blocking new entries.
- Observation roles have no decision effect. Confirmation criteria and any
  unsupported active role semantics remain unresolved and fail closed; no
  numeric score, inferred threshold, veto rule or sizing rule is invented.

The assessment reports per-family status/effect/reason, blocking and unresolved
families, and a summary. A non-blocking assessment is not trade eligibility:
`decision_eligibility_asserted=false` and `execution_authorized=false` are
hard invariants. The paper loop does not consume this assessment as execution
authority. The dashboard renders the exact pinned assessment read-only.

Focused acceptance:
`uv run pytest tests/data_platform/test_medallion_evidence_registry.py tests/data_platform/test_medallion_decision_context.py tests/ui/test_dashboard_regime_vocabulary.py -q`
plus Ruff, mypy, full repository pytest and `git diff --check`. Target-Windows
QA is pending for this tranche.

### 3.11 MD-03 — research-readiness preflight audit (2026-12-03)

The current implementation was inspected against the requirement to establish
research readiness before any empirical backtest or strategy evaluation.
There is currently insufficient historical data and the strategy definitions
are not ready; no backtest, parameter experiment, OOS cohort or performance
claim is authorized by this audit.

**Existing mechanisms and their actual scope**

- `medallion_instrument_registry.py` maintains the active processing scope
  from successfully audited historical 1-minute candles in the latest
  completed regular NSE session. It is an operational scheduling projection,
  not a historical research-coverage registry.
- `medallion_freshness.py` assesses the six exact published context families
  against a versioned policy using market age, knowledge age, publication lag,
  session age and configured MTF limits. This is point-in-time freshness, not
  historical continuity or sufficient sample depth.
- The six-family Gold coverage verifier checks exact scheduled build/revision
  identities, integrity and audit lineage. A valid current build does not
  establish a continuous historical window for research.
- `medallion_decision_context.py` atomically publishes and retrieves the
  exact six-family point-in-time bundle. It is a coherent publication/read
  boundary, not a historical dataset-readiness assessment.
- `medallion_evidence_registry.py` pins the configured strategy profile by
  content hash, snapshots the six-family evidence policy and persists
  immutable per-family/build evaluations. It does not provide a governed
  strategy-library lifecycle, strategy approval state, experiment-family
  lifecycle or experiment-version approval.
- `BacktestConfig` retains optional strategy-version, experiment-family and
  experiment-version identifiers. Backtest and experiment APIs require
  caller-supplied snapshots; identifiers alone do not prove readiness.
- The legacy `research.backtest_readiness` implementation scans Parquet
  warehouse globs and counts distinct dates with option, IV and regime rows.
  It does not verify a governed NSE session calendar, complete per-session
  observations, continuous history, exact Silver/Gold revisions, the six
  feature-family dependencies, or strategy/experiment completeness. Its
  `ready` result is therefore not an authoritative MD-03 readiness decision.
  The legacy walk-forward runner also exposes an explicit unready diagnostic
  override; that path is not to be used to bypass the current research hold.

**Audit findings**

| Readiness dimension | Existing capability | Finding |
|---|---|---|
| Current instrument scope | Audited latest-session 1m admission | Operational scope only; not research history coverage |
| Current Gold context | Exact six-family build verification and atomic context | Point-in-time integrity is implemented; historical continuity remains unproven |
| Freshness | Versioned six-family policy and measured clocks | Current-context quality only; does not prove a long historical sample |
| Strategy identity | Content-addressed configured strategy profile | Identity is available; strategy-library approval/completeness is not established |
| Evidence policy | Immutable six-family role snapshot and evaluations | Policy provenance exists; unsupported role semantics remain unresolved by design |
| Experiment identity | IDs captured in backtest configuration/run lineage | IDs are not a substitute for an approved experiment definition |
| Historical readiness | Legacy Parquet date-count utility | Insufficient for current Medallion research-readiness decisions |
| OOS feasibility | Governed session-calendar and actual-decision coverage checks in the OOS exporter | Applies only after a completed backtest; it is not a pre-backtest readiness check |
| Cost schedule | Source-attributed, effective-dated fail-closed cost model | Cost methodology is implemented; instrument/rate applicability is unproven until real fills exist |

**Implementation direction — no new readiness vocabulary or parallel registry**

The next code tranche must remain within the existing MD-03 contracts and
must not create a second evidence, instrument or experiment registry. Before
any research run can be considered, a read-only preflight should report:

1. Historical source coverage by admitted instrument, required dataset and
   timeframe, using governed NSE sessions and exact source/revision lineage.
   It must distinguish missing sessions, incomplete sessions, invalid
   observations, unavailable source families and failed ingestion.
2. Strategy-definition completeness from the actual versioned strategy
   artifact: immutable identity, explicit entry/exit logic, risk constraints,
   applicable instruments/timeframes, required evidence dependencies and
   governance/approval state. A configured profile or hash alone is not
   approval.
3. Experiment-definition completeness: exact strategy version, experiment
   family/version identity, declared data dependencies, evaluation window,
   timeframe scope and risk/evaluation configuration.
4. Feasibility of the requested research window from actual historical
   session coverage—not calendar date span or trade-row counts.
5. Cost-input availability and applicability as a separate diagnostic;
   missing source rates or instrument classification must remain unavailable,
   never assumed to be zero.

The preflight must reuse existing Medallion audit, source-pin, session-calendar,
Gold-coverage, evidence-policy and strategy configuration contracts wherever
they apply. Any new query must be read-only, bounded, deterministic and
diagnostic-only. It must not create a backtest, synthesize observations,
promote evidence, alter policy roles, change decision eligibility or grant
paper/live execution authority.

No new status enum or numeric threshold is introduced by this audit. The
existing contract vocabulary and configured requirements must be inspected
before defining any additional state or acceptance threshold. Research
execution and OOS validation remain blocked until real historical coverage and
a governed strategy/experiment definition independently pass their respective
preflight checks.

### 3.12 MD-03 — read-only Medallion research preflight

Added `src/nse_quant/research/medallion_research_readiness.py` and the
operator-invoked `scripts/inspect/medallion_research_preflight.py` CLI.
The CLI opens the existing unified Medallion database in DuckDB read-only mode;
the report builder issues SELECT-only queries and does not initialize schemas,
write audit rows, publish Gold, launch a backtest or alter configuration.

**Historical canonical 1m coverage**

- Uses the configured NSE calendar and the same regular-session-only scope as
  the current canonical spot/HAR builders; special sessions are excluded.
- Inspects only provider-captured historical Silver 1m candles with the
  existing `kite_rest_historical` / `historical_import` source contract,
  both publication and decision-eligibility assertions FALSE.
- Requires the existing successful ingestion-job → successful
  normalization-job relationship from `medallion_audit.jobs` and
  `job_events`. It selects the latest recorded revision per source
  observation at the report's knowledge cutoff.
- Compares observed timestamps with the exact expected minute grid for every
  governed session in the requested date range. It reports expected/observed
  counts, missing timestamps, duplicate timestamps, first/last observations,
  and sessions that are incomplete. It does not infer readiness from date
  counts or from the latest active-instrument registry.
- If a symbol maps to multiple instrument tokens in the requested window, the
  CLI requires an explicit token rather than guessing. The query is bounded
  to 1,000 sessions and 2,000,000 selected candle rows.

This is a bounded session-grid and job-lineage assessment, not a replacement
for exact source-payload replay. The report explicitly records that OHLCV
payload hash/replay and semantic candle-value validation are not repeated by
this preflight. Existing Silver normalization remains responsible for those
source-integrity checks.

**Gold family observations and governance**

- Reports the presence and requested-window build counts for the existing
  spot-feature, multi-timeframe, HAR-RV, VRP, institutional-regime and
  option-chain Gold tables.
- Scope-filters build tables where their schema carries the requested
  underlying. The option-chain feature-set table has no underlying key in its
  serving projection, so its count is explicitly marked unscoped.
- Build counts are diagnostic observations only; they are not interpreted as
  per-session family completeness or source-revision replay.
- Includes the latest existing six-family point-in-time Gold coverage audit
  when available, while explicitly marking it as non-historical evidence.

**Strategy and experiment readiness**

- Loads the selected strategy through the existing validated Settings model.
  Reports profile type, enabled state, underlying applicability, required
  timing-filter intervals, explicit versus defaulted profile fields, and a
  deterministic profile fingerprint.
- The fingerprint is not represented as strategy approval. The existing
  evidence-policy snapshot/content-addressed strategy identity does not itself
  prove an approved immutable strategy-library lifecycle.
- The existing experiment registry records completed walk-forward run results;
  it is not an approved immutable experiment-definition lifecycle. The report
  therefore leaves experiment-definition verification false.
- Research execution, backtest execution, decision eligibility and execution
  authorization are hard-coded FALSE in every report. No new readiness enum,
  minimum sample threshold, evidence role or promotion rule is introduced.

**Native IV30 historical coverage (preflight v3)**

The report now includes `historical_native_iv30_coverage`, using the existing
`silver.s2_surface_variants` owner-recording contract. It does not read a
legacy feature table or substitute India VIX/ATM IV for the native surface.

- Inspects audited Silver S2 surface records within the requested underlying,
  governed regular-session dates and report knowledge cutoff.
- Verifies each exact surface body digest and successful persistence audit,
  then recomputes the complete surface from its pinned unified Bronze option
  snapshots. Each snapshot's source recording fingerprint and native payload
  are checked through the existing owner-only Bronze reader.
- The existing Bronze reader validates the native sidecar migration receipt
  when a source event was migrated from the former native-IV30 sidecar. The
  preflight checks the exact surface migration receipt when one exists;
  owner-created unified surfaces do not require a sidecar receipt.
- For surfaces whose rate artifact uses the RBI 91-day primary-auction proxy,
  independently replays `silver.rbi_session_rate_freezes` and compares the
  freeze identity, immutable record digest, rate-artifact hash, methodology,
  quality status, freeze clock and RBI source record/release pins with the
  surface's embedded provenance. Missing or inconsistent freezes fail
  provenance verification.
- Reports sessions without a surface as diagnostic observations only. No
  universal surface-capture cadence or per-session completeness assertion is
  inferred. The query is bounded to 20,000 surface records.
- Remains read-only: it creates no freeze, persists no surface, publishes no
  Gold artifact and changes no decision or execution authority.

A replay-verified surface proves that its own pinned inputs reproduce its
result. It does not prove adequate quote depth, expiry coverage, sample size,
continuous daily capture or research readiness.

**Operator command (PowerShell)**

Use the actual unified Medallion database path and exact requested research
window. The strategy ID must be present in the active settings file.

```powershell
uv run python scripts/inspect/medallion_research_preflight.py `
  --medallion-db "<existing unified Medallion database path>" `
  --strategy-id iron_condor_monitor `
  --underlying NIFTY `
  --start-date 2026-01-01 `
  --end-date 2026-12-02 `
  --output data/research/medallion_research_preflight.json
```

Omit `--output` to print the complete JSON report. Supply
`--instrument-token` when the requested symbol has multiple tokens in the
selected period. The CLI returns a diagnostic report even when blockers are
present; a successful process exit means the report was produced, not that
research is ready.

**Focused tests added**

`tests/research/test_medallion_research_readiness.py` covers complete and
incomplete session grids, ambiguous token mappings, explicit-token mismatch,
failed normalization lineage, native IV30 source absence and Bronze/audit
schema mismatch, exact unified native-surface replay through the existing
capture fixture, read-only behavior, and the invariant that a complete candle
grid does not grant strategy/experiment approval or execution authority.

**Acceptance still pending**

The implementation and tests are committed, but target-Windows execution of
the focused tests, Ruff, mypy, full `pytest -q` and `git diff --check` has
not yet been performed for the current extension. No independent CI result
is available. The preflight measures canonical 1m history, exact native
option-chain Bronze/Silver replay, and exact native IV30 surface/RBI freeze
provenance, and reports Gold family build observations. Institutional-regime
input coverage and full strategy dependency/experiment approval remain
explicit follow-on gaps. This report
must not be used to authorize a backtest or strategy optimization.

## 4. Sequential implementation order

One tranche at a time; no parallel implementation.

1. RD-01 through RD-04 — Redis operational capabilities.
2. MD-01 through MD-03 — Medallion direct capture, transformation and publication.
3. PT-01 — data-root portability.
4. TF-01 — canonical candle source and derivation policy.
5. EV-01 — evidence-path isolation and collision prevention.

Every tranche requires source inspection, a bounded change, focused tests,
documentation updates and all mandatory quality gates before proceeding.

## 5. Redis — RD-01 through RD-04

### 5.1 Shared invariants

- Redis is optional and configured through `REDIS_URL`.
- Missing configuration, connection failure, timeout or telemetry publish
  failure must not block or stop market capture or paper decision processing.
- Redis is not a DuckDB writer lock, lease, leader-election mechanism,
  authorization token, trading-state store or decision authority.
- Redis clients are process-owned, closed on shutdown and never shared across
  process/fork boundaries.
- Redis key/value payloads must not contain credentials or unrestricted
  strategy/market payloads.
- Real-Redis acceptance is opt-in and uses an explicitly configured service.

### 5.2 RD-01 — process heartbeat lifecycle

**Current implementation observed:**

- `RedisProcessHeartbeat` publishes role/run-scoped expiring records with
  owner identity, host/PID, UTC update time, status and TTL.
- `scripts/run_paper_loop.py` publishes starting/running/terminal lifecycle
  states when Redis is configured.
- `kite_stream` publishes the same lifecycle for role `kite_stream`, using
  a 90-second TTL and one-second refresh cadence.
- Startup, publish and shutdown telemetry failures are isolated from the
  capture/decision workload.
- Replay mode does not publish a production paper-loop heartbeat.

**Remaining acceptance:**

- [x] Focused heartbeat tests pass on the target Windows environment (user-confirmed 2026-11-29).
- [x] Ruff, mypy and repository QA/tests pass for the RD-01 implementation and cleanup (user-confirmed 2026-11-29).
- [ ] Opt-in real-Redis test validates status and TTL.
- [ ] Capture and paper-loop operation continue normally with Redis absent,
      unavailable or disconnected.
- [ ] Distinct process/run keys expire and terminal states are observable.

### 5.3 RD-02 — runtime dependency and lifecycle isolation

**Implementation boundary:**

- Redis connection creation, PING, heartbeat SET and client close run on a
  dedicated process-owned background worker, never on the Kite capture loop
  or paper decision loop.
- Application loops submit heartbeat statuses through a bounded, non-blocking
  latest-status queue. Stale pending updates are coalesced rather than allowed
  to build an unbounded backlog.
- The worker creates, uses and closes its Redis client on the same thread.
  Startup and network failures disable only telemetry.
- Shutdown queues the final lifecycle status and performs a bounded worker
  join. Redis remains optional and non-authoritative; this does not introduce
  a reconnect policy, cache consumer, lock, lease or coordination mechanism.

**Acceptance:**

- [x] Worker connection setup can be blocked while capture/decision status
      submission remains non-blocking.
- [x] Queue depth remains bounded and latest status wins under backpressure.
- [x] Client creation/use/close remain on the worker thread.
- [x] Connection and write failures do not block capture or decision work.
- [x] Terminal status is delivered when Redis is healthy and shutdown completes
      within the documented bound (unit-tested with a controlled client).
- [ ] Opt-in real-Redis integration validates the asynchronous worker, TTL and
      terminal status.
- [x] Focused Windows QA, full Ruff, mypy and pytest gates pass (user-confirmed 2026-11-29).

The opt-in real-Redis integration test remains separate and unaccepted because
Redis was not running at `localhost:6379` during this QA run. This does not
invalidate the standard test-suite acceptance.

Real-service command (PowerShell; Redis must be explicitly available):

```powershell
$env:NSE_RUN_REDIS_INTEGRATION = "1"
$env:REDIS_URL = "redis://localhost:6379/0"
uv run --extra redis pytest tests/ops/test_redis_heartbeat_integration.py -q
```

### 5.4 RD-03 — read-only process-health visibility

**Observed boundary:** the current heartbeat producer writes only
`process_heartbeat_v1` records under `nse_quant:runtime:{role}:{host}:{pid}:{run_id}`.
Each record includes role/run/owner identity, PID, hostname, status and UTC
update time, with a producer-defined Redis TTL. No health reader or consumer
was present at inspection.

**Approved RD-03 scope:** provide an operator-invoked, read-only snapshot of
those existing records. Do not change the producer schema or heartbeat cadence.

- Classify each discovered process as HEALTHY, STARTING, STALE, STOPPED or
  FAILED; malformed records are counted and reported as degraded.
- A running heartbeat is healthy only when its timestamp is aware/not in the
  future, its age is within the configured observation threshold, and Redis
  reports a positive TTL.
- Aggregate discovered processes by role. Only roles explicitly supplied by
  the operator may be classified MISSING; do not infer an expected process
  inventory.
- Distinguish REDIS_UNAVAILABLE from a missing process. If Redis cannot be
  read, do not report every role as missing.
- Inspection is read-only: SCAN, GET and TTL only. No key refresh, deletion,
  write, restart, retry loop, or trading/decision-loop dependency.
- Redis remains optional. Without REDIS_URL, the CLI reports DISABLED.
- SCAN is bounded to at most 1,000 observed keys; exceeding the cap is
  explicitly reported as degraded. An empty namespace with no expected roles
  reports NO_EXPECTATIONS rather than HEALTHY.
- The health snapshot is operational observability only and must never grant
  or revoke strategy, evidence, paper-order or execution eligibility.

**Acceptance:**

- Fresh, stale, starting, stopped, failed, missing-role and Redis-unavailable
  cases are covered.
- Malformed JSON, unsupported schema, key/payload identity mismatch, naive
  and future timestamps are handled as degraded observations.
- Multiple processes for one role aggregate without hiding an unhealthy
  process record; process-level detail remains available.
- Tests prove the observer issues no Redis writes/deletes.
- CLI output is JSON, uses bounded Redis socket timeouts and closes its client.
- Focused Windows QA plus full Ruff, mypy and pytest gates pass.

**Operator command (PowerShell):**

```powershell
$env:REDIS_URL = "redis://localhost:6379/0"
uv run python scripts/inspect/redis_process_health.py --expected-role kite_stream --expected-role paper_loop
```

With no `REDIS_URL`, the command reports `DISABLED` and exits successfully.
A non-healthy observation exits with code 2; inspect the JSON status and
process-level details before taking any separate operational action.

**Focused QA:**

```powershell
uv run pytest tests/ops/test_redis_health.py tests/ops/test_redis_heartbeat.py -q
uv run ruff check src/nse_quant/ops/redis_health.py scripts/inspect/redis_process_health.py tests/ops/test_redis_health.py
uv run mypy src/nse_quant/ops/redis_health.py scripts/inspect/redis_process_health.py tests/ops/test_redis_health.py
```

### 5.5 RD-04 — non-blocking telemetry recovery and visibility

**Live-trading safety objective:** loss of optional Redis telemetry must never
block market capture, a paper/live decision loop, risk evaluation or broker
order handling. Redis is not on the trading critical path.

**Implementation contract:**

- The process-owned heartbeat worker retries Redis connection and heartbeat
  publication failures on its background thread only. Application threads
  continue to submit status through the existing bounded, non-blocking queue.
- Retry delay uses interruptible exponential backoff: 1, 2, 4, 8, 16 and then
  30 seconds maximum. The consecutive-failure backoff resets after a successful
  reconnect; the lifetime reconnect-attempt counter remains observable.
- The worker retains only the latest process status. After reconnect it
  republishes that current status; it does not replay an unbounded stale queue.
- Expose local worker state, last error type and reconnect-attempt count for
  diagnostics. State values are CONNECTING, CONNECTED, RECONNECTING and
  STOPPED. Failure and recovery transitions are logged. RECONNECTING means
  telemetry is degraded, not that trading is blocked.
- Client creation, PING, SET and close remain on the worker thread. Each
  connection operation retains bounded socket timeouts. Shutdown remains
  bounded; terminal heartbeat delivery is best-effort when Redis is unavailable.
- Redis remains optional. No configured URL means no worker.
- This work does not restart or fail over application processes, repair orders,
  change process locks, coordinate writers, or determine trading eligibility.

**Acceptance:**

- Simulated initial connection failure followed by Redis recovery reconnects
  and publishes the latest current process status.
- Simulated write failure closes the failed client and recovers on the worker
  thread without blocking the caller.
- Status submission remains non-blocking during connection and retry backoff;
  queue capacity remains one and latest status wins.
- Retry delay is bounded, interruptible on shutdown and resets after recovery.
- Worker exposes state/error/attempt diagnostics; recovery is logged.
- Shutdown remains bounded and terminal status is best-effort.
- No Redis outage changes decision, risk, order, lock or broker behaviour.
- Focused Windows tests plus full Ruff, mypy and pytest gates pass.
- Real-Redis outage/recovery testing is opt-in and separately recorded; it is
  not a prerequisite for deterministic unit acceptance.

**Focused QA:**

```powershell
uv run pytest tests/ops/test_redis_heartbeat.py tests/ops/test_redis_health.py -q
uv run ruff check src/nse_quant/ops/redis_heartbeat.py src/nse_quant/ops/redis_health.py scripts/inspect/redis_process_health.py tests/ops/test_redis_heartbeat.py tests/ops/test_redis_health.py
uv run mypy src/nse_quant/ops/redis_heartbeat.py src/nse_quant/ops/redis_health.py scripts/inspect/redis_process_health.py tests/ops/test_redis_heartbeat.py tests/ops/test_redis_health.py
```

**Acceptance:** target-environment focused QA and full Ruff, mypy and pytest
gates were user-confirmed on 2026-11-30. Optional real-Redis outage/recovery
testing remains a separate environment-level check.

## 6. Medallion — MD-01 through MD-03

Implementation must follow the target contracts in the charter and
`docs/MARKET_DATA_MIGRATION_PLAN.md`.

### Capture and Bronze

- Keep `kite_stream` as the sole live capture owner.
- Preserve original source observations before analytical enrichment.
- Use the durable intake journal for handoff, acknowledgement, retry,
  deduplication, conflict retention and restart recovery.
- Bronze is append-only and source/provenance preserving.
- Do not treat enriched legacy option-stream rows as raw observations.
- Do not place calculated IV/Greeks, IV30, RV/VRP, spot features or regimes
  in Bronze.

### 6.1 MD-01 — direct capture intake handoff

**Capture-side implementation observed:**

- The existing `kite_stream` WebSocket remains the sole live capture owner;
  no second Kite subscription or independent raw-capture process is started.
- Its existing decoded `on_ticks` callback enqueues each provider tick object to a
  process-local bounded queue. Serialization, journal file writes and `fsync`
  all run on the worker thread, not on the callback thread.
- A dedicated journal worker batches up to 256 queued observations per write.
  It appends ordered JSONL envelopes and fsyncs the touched segment before
  writing an acknowledgement checkpoint.
- The queue capacity is 8,192 observations. The worker exposes submitted,
  durable, pending and rejected counts plus its last error.
- The envelope retains the session-local source record sequence, receipt
  timestamp, optional exchange timestamp, provider instrument token, exact
  decoded tick JSON and SHA-256 payload hash. The representation is explicitly
  `kite_decoded_tick_json@1`; this is not a byte-for-byte raw WebSocket frame.
- A durable acknowledgement records the contiguous record range, payload
  hashes, touched segments and data-durability timestamp. Session verification
  checks the acknowledgement sequence and hashes against the sealed records.
- Queue overflow, serialization failure, persistence failure or shutdown
  timeout marks the capture session failed. Previously accepted queue entries
  are drained when possible, but the session is not eligible for automatic
  Bronze ingestion. The operational market-data writer continues independently;
  intake failure is surfaced as degraded status, not silently treated as durable.
- The journal is rooted under the configured Medallion Bronze root at
  `journals/{capture_session_id}`. Its session-scoped audit ledger is separate
  from the three primary operational/Medallion databases.
- `kite_stream` does not open or write `medallion.duckdb`. Existing
  `market_data.duckdb` operational writes and legacy option-stream/native-chain
  snapshot paths remain transitional until separately migrated.

**MD-01 capture-side acceptance:**

- [x] The existing capture owner produces the intake; no duplicate Kite
      subscriber is introduced.
- [x] Tick callbacks enqueue without journal disk I/O or waiting on the writer.
- [x] Queue and batch sizes are bounded; accepted records are durably
      acknowledged only after segment fsync and checkpoint persistence.
- [x] Receipt/source clocks, provider token, local ordering and payload hashes
      are retained and verified.
- [x] Queue overflow and persistence failures produce an explicitly failed
      session; already accepted records are drained when possible.
- [x] Status exposes submitted/durable/pending/rejected counts and failure state.
- [x] Capture-side focused Windows tests and full Ruff, mypy and pytest
      gates pass (user-confirmed 2026-11-30).
- [x] A separate Medallion owner process now continuously discovers completed
      capture sessions and imports verified segments into the unified
      `medallion.duckdb` Bronze schema. Capture and Medallion remain separate
      processes; `kite_stream` never opens the target database.
- [x] An OS advisory lock prevents a second owner process from opening the
      target for writes. The lock is released by the operating system after
      process termination; no stale PID-file cleanup is required.
- [x] Only CLOSED sessions with valid seals/acknowledgements and a SUCCEEDED
      capture audit job are eligible. Active, failed, empty, malformed and
      unaudited sessions are skipped or reported without being ingested.
- [x] Segment batch keys pin session ID, segment name and SHA-256. Committed
      segments are exact-retry idempotent; a partially committed session resumes
      after restart without duplicating earlier segments.
- [x] Parent/child ingestion audit jobs, content-addressed manifests and
      conflict reporting are written in the unified Medallion database/root.
- [x] Exact acknowledgement checkpoint bytes are preserved as content-addressed
      artifacts; manifest references retain each acknowledgement's record range,
      segment list and `data_durable_at` clock. A session receipt avoids repeated
      historical reprocessing during continuous polling.
- [x] Focused Windows QA for the new continuous owner, full Ruff, mypy and
      pytest gates (user-confirmed 2026-11-30).
- [ ] Sustained-volume, disk-full, forced process termination, actual Windows
      restart and operational recovery acceptance pass.
- [ ] Multi-day owner/capture operation and filesystem/backup restoration are
      accepted separately from deterministic tests.

The operator-driven `drain_capture` remains a transitional dedicated-Bronze
utility. It is not the continuous target owner and must not be run as a second
writer against `medallion.duckdb`.

**Continuous owner operation (PowerShell):**

```powershell
$revision = (git rev-parse HEAD).Trim()
uv run python scripts/run_medallion_store_owner.py --code-revision $revision
```

Use `--once` for a bounded discovery/import pass. The long-running command
holds the exclusive owner lock and the sole writable DuckDB connection until
shutdown. The default paths are `medallion.bronze.root_path/journals`,
`medallion.root_path/medallion.duckdb`, and
`medallion.root_path/manifests/capture_ingestion`.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_native_capture_bronze_integration.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_bronze.py -q
uv run ruff check src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/data_platform/native_kite_capture.py src/nse_quant/data_platform/bronze.py scripts/run_medallion_store_owner.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_bronze.py
uv run mypy src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/data_platform/native_kite_capture.py src/nse_quant/data_platform/bronze.py scripts/run_medallion_store_owner.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_bronze.py
```

After focused QA, run the repository-wide Ruff, mypy and pytest gates.

### 6.2 MD-02 — native option-chain source handoff

**Current status (2026-12-01):** the MD-02 implementation tranche, including
native option-chain handoff, source-family migration and native IV30
consolidation, is complete with user-confirmed local QA. The detailed bullets
below retain the historical implementation sequence; they are not a statement
that MD-02 remains partial. MD2-03..MD2-06 source inventory, parity, lineage
and recovery acceptance is tracked in
`docs/MD02_COMPLETION_TRANCHE.md`.

**Implemented in this tranche:**

- kite_stream builds one immutable native-option-chain-snapshot@1 payload
  per expiry from its in-memory provider snapshot and same-cycle WebSocket
  quote marks. The canonical codec bytes are not reshaped into the enriched
  option-stream format.
- Native payloads are submitted to the existing bounded capture worker using
  submit_observation. Journal segment writes, fsync and acknowledgement remain
  on the background worker.
- The common journal envelope retains exact native payload bytes, codec
  version, source session/record sequence, receipt clock, payload SHA-256 and
  an underlying/expiry instrument reference.
- The Medallion consumer validates the native codec, source label, aware source
  timestamp and underlying/expiry reference before importing the event into
  unified Bronze. No IV/Greeks, Silver projection, Gold publication or
  decision eligibility is created by this step.
- Queue pressure or persistence failure retains failed-session semantics. A
  partially submitted expiry set is therefore not eligible for ingestion.
- Added `medallion_native_option_chain_bronze.py`, an exact-pinned reader over
  the native snapshot already stored in unified `bronze.event_variants`.
  It verifies the native codec/snapshot ID, capture-event and envelope hashes,
  source/session/record identity, receipt clock and instrument reference.
- The reader also verifies the durable session receipt, the parent ingestion
  job, the segment child job and its scope, the segment batch fingerprint,
  exact retained input artifact hash, and session/segment record counts.
  Its recording fingerprint binds those identities and audit metadata.
  All reads execute through a read-only connection and one transactionally
  consistent database snapshot; it does not discover a latest row or assert
  eligibility.
- Extended the existing owner-ingestion integration test to replay the exact
  unified Bronze snapshot and reject payload tampering. This reuses the
  existing capture consumer and Bronze tables; no new writer, service or
  parallel option-chain Silver implementation was introduced.

**Still transitional / not yet accepted:**

- The standalone native-IV30 Bronze writer remains active in `kite_stream`
  as a duplicate compatibility capture path. The owner-side S2 surface
  recording/replay and Quack publication now use exact unified Bronze pins;
  the sidecar writer is not the source for that route. Its writer/configuration
  cleanup and rollback acceptance remain open.
- The enriched option_stream snapshot path and operational market_data.duckdb
  writer are not migrated. They remain a distinct legacy/derived artifact
  family and must not be normalized as pristine raw quote observations.
- The unified Bronze reader verifies the event/envelope and payload hashes,
  capture-session receipt, parent/child audit history, segment batch
  fingerprint and retained segment artifact. Its owner-side exact replay and
  same-database S2 persistence are implemented; user QA acceptance was
  confirmed 2026-11-30.

**Capture/reader acceptance:**

- [x] End-to-end native observation ingestion through the audited journal,
  continuous Medallion owner, unified Bronze event store and ingestion
  receipt; exact payload/hash, session/record identity, source clock,
  instrument reference and idempotent owner restart replay.
- [x] Unified Bronze exact-pinned reader validates snapshot, envelope,
  payload, session receipt, parent/child audit lineage, segment batch
  fingerprint and retained input artifact.
- [x] Reader rejects tampered payloads and missing/ambiguous session or batch
  receipts; focused and full QA user-confirmed 2026-11-30.

Historical implementation checkpoint: this sub-tranche was partial
when first recorded. It has since been incorporated into the completed MD-02
implementation baseline. The standalone stores remain transitional and are
not approved for retirement.


### Native option-chain Silver projection — implementation; user-QA accepted 2026-12-01

The Medallion owner now projects `native-option-chain-snapshot@1` observations
from committed capture sessions into versioned
`silver.native_option_chain_snapshots` and `silver.native_option_quotes`
tables in the same unified `medallion.duckdb`. The immutable source payload is
stored once per snapshot in the parent snapshot table, not duplicated for each
quote row.
The projection runs only after the parent Bronze ingestion job and immutable
capture-session receipt have committed. A failed Silver projection is retried
from the existing receipt on a later owner pass; it does not re-ingest or
rewrite Bronze.

Before writing any Silver rows, each native snapshot is replayed through the
owner-only exact Bronze reader. That reader verifies the event/envelope and
payload hashes, capture-session receipt, parent/child audit history, segment
batch fingerprint and retained segment artifact. The snapshot table retains
the full source payload, snapshot/event/envelope/payload pins, recording
fingerprint, source record/session identity, source label, snapshot clock,
underlying, expiry, spot and market-open flag. The quote table retains the
snapshot pins, quote ordinal, contract identity, source quote marks, volume/OI
and exchange/trade/receipt clocks. Revisions are immutable and deterministic;
exact retries are idempotent, while conflicting identities fail closed.

This is a source-observation projection only. It does not calculate IV/Greeks,
build Gold, publish a decision context or assert decision eligibility.
`publication_asserted` and `decision_eligibility_asserted` remain false.
The legacy enriched `option_stream` pipeline and native-IV30 compatibility
sidecar are not retired by this tranche.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_medallion_native_option_chain_silver.py tests/data_platform/test_medallion_capture_consumer.py -q
uv run ruff check src/nse_quant/data_platform/medallion_native_option_chain_bronze.py src/nse_quant/data_platform/medallion_native_option_chain_silver.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_medallion_native_option_chain_silver.py
uv run mypy src/nse_quant/data_platform/medallion_native_option_chain_bronze.py src/nse_quant/data_platform/medallion_native_option_chain_silver.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_medallion_native_option_chain_silver.py
```

After focused QA, run the repository-wide gates in Section 11. This tranche
does not grant Gold publication, paper-loop eligibility or live execution
authority.

The capture-side implementation alone does not authorize operational cutover,
decision eligibility or live broker execution.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_native_capture_bronze_integration.py tests/data_platform/test_capture_health.py tests/data_platform/test_capture_health_integration.py tests/data_platform/test_bronze.py tests/market_data/test_kite_stream_market_state.py -q
uv run ruff check src/nse_quant/data_platform/medallion_native_option_chain_bronze.py tests/data_platform/test_medallion_capture_consumer.py src/nse_quant/data_platform/native_kite_capture.py src/nse_quant/data_platform/capture_health.py src/nse_quant/data_platform/bronze_import.py src/nse_quant/data_platform/drain_capture.py src/nse_quant/market_data/kite_stream.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_native_capture_bronze_integration.py tests/data_platform/test_capture_health.py tests/data_platform/test_bronze.py tests/market_data/test_kite_stream_market_state.py
uv run mypy src/nse_quant/data_platform/medallion_native_option_chain_bronze.py tests/data_platform/test_medallion_capture_consumer.py src/nse_quant/data_platform/native_kite_capture.py src/nse_quant/data_platform/capture_health.py src/nse_quant/data_platform/bronze_import.py src/nse_quant/data_platform/drain_capture.py src/nse_quant/market_data/kite_stream.py tests/data_platform/test_native_kite_capture.py tests/data_platform/test_native_capture_bronze_integration.py tests/data_platform/test_capture_health.py tests/data_platform/test_bronze.py tests/market_data/test_kite_stream_market_state.py
```

After focused QA, run the repository-wide Ruff, mypy and pytest gates.

### Medallion-native live market Silver — initial tranche

Implemented `medallion_market_silver.py` and wired it into the existing
single-writer capture consumer after successful Bronze segment ingestion.
Clean, conflict-free capture sessions normalize decoded Kite tick payloads
into `silver.market_observations` in the unified Medallion database. Each row
retains exact Bronze event/envelope/payload identity, source clocks, decoded
market fields and original payload bytes. Deterministic source revisions make
exact retries idempotent; conflicting immutable rows fail closed. Normalization
is audit-child-linked to the session ingestion job. Publication and decision
eligibility flags remain false.

**Boundary:** this table remains source-observation Silver and is not a
canonical candle dataset. Tick observations are intentionally not aggregated
into canonical 1-minute candles. TF-01 canonical intraday bars are captured
from the provider's historical 1-minute endpoint into the separate
`silver.market_candles_1m` dataset, then validated and resampled against
governed NSE sessions. The existing Medallion owner now runs bounded,
policy-driven HAR-RV and multi-timeframe trend warmups over exact Silver
revisions, with persisted cadence and audited optional checkpoints. These
warmups remain diagnostic/initialization evidence only; they do not publish
Gold or grant decision eligibility. In addition, the owner builds option-stream
Silver/Gold outputs from exact source-linked revisions, records native
option-chain Silver, runs governed reference-data normalization and exposes an
exact-pinned Black-76 Gold publish/retrieve/replay path. These are substantive
MD-03 implementation components, but they do not yet constitute the complete
continuous Gold publication contract: the option_stream_gold module explicitly
has no publication/decision-bundle semantics, native IV30 surface recordings
remain Silver artifacts, and the Black-76 publication operation is caller-
invoked rather than continuously scheduled with durable restart/cursor state.

### Silver

- Normalize and validate exact Bronze inputs.
- Preserve canonical instrument identity, source lineage and revisions.
- Handle late/corrected data, quality failures, gaps and quarantine explicitly.
- Support exact point-in-time revision retrieval.

### Gold and publication

- Continuously calculate spot features, multi-timeframe features, candles,
  Black-76/IV30, surface/skew/term structure, RV/HAR-RV, VRP and regimes.
- Reuse canonical calculation kernels.
- Publish immutable, versioned, atomic feature/evidence bundles.
- Pin input revisions, calculation/config versions, market-as-of,
  publication time/sequence, quality and freshness.
- Keep Gold processing asynchronous relative to `kite_stream` and
  `paper_loop`; no hot-path synchronous rebuild.
- Do not grant decision eligibility merely because an artifact is in Gold.

**Current MD-03 implementation assessment (2026-12-02):** option-stream
Silver/Gold feature construction remains wired into the continuous Medallion
owner, with exact Silver and Bronze lineage. The native option-chain projection,
RBI/calendar/forward reference normalization, session-frozen rate provenance
and exact-pinned native surface recording are implemented. The owner now also
constructs the Research Gold source artifact directly from owner-verified native
Bronze pins, resolves exact calendar/forward/frozen-rate artifacts in the same
owner cycle, and publishes Black-76 Gold through the existing audited store. Before building, the owner
requires the exact Bronze payload to match its audited Silver snapshot
projection, verifies every normalized Silver quote row against the retained Bronze payload, the Silver quote count/revision and successful normalization
audit, and pins the Silver revision/job alongside the Bronze recording pins.
A durable schedule keyed by underlying and source snapshot records PUBLISHED,
EXACT_RETRY, BLOCKED or retryable FAILED state; exact retries do not create a
second artifact, and restart re-evaluates incomplete work. The Black-76 builder
now accepts causal source observations before valuation as-of, subject to the
configured freshness bound, while retaining original quote clocks and hashes.
Focused regression tests were added for the Bronze/Silver source chain,
durable/idempotent scheduling and causal quote age. They have not been executed
in the local Windows environment in this session.

MD-03 is not yet closed against the full approved Gold contract: option-stream
feature Gold does not itself publish a decision bundle; native S2 surfaces
remain Silver evidence; and continuous Gold coverage for spot/candles,
multi-timeframe features, RV/HAR-RV, VRP and regimes plus atomic publication of
one common point-in-time context remain outstanding. No decision eligibility
or consumer cutover is implied.

## 7. PT-01 — data-root portability

Audit all path construction and subprocess boundaries before changing them.
The target root must consistently resolve:

- `medallion.duckdb`, `decisions.duckdb`, `paper_orders.duckdb`.
- Durable capture intake journal and recovery checkpoints.
- Immutable publication bundles and manifests.
- Quack runtime artifacts/configuration where applicable.
- Redis-independent logs and operational artifacts.
- Scripts, workers, tests and child processes.

Acceptance requires deterministic root resolution, no hard-coded host paths,
no accidental writes outside the configured root and tests for environment
inheritance/override behavior.

## 8. TF-01 — candle policy

- Provider-captured 1-minute candles are the canonical intraday source.
- Daily candles remain a separate canonical provider EOD series.
- Higher intraday intervals are derived from completed 1-minute bars using
  the session-open-anchored, versioned NSE resampler.
- The multi-timeframe trend, technical-indicator, volume-flow and
  market-structure evidence plugins consume the session-aware multi-session
  adapter and the store's governed trading-calendar settings.
- Each source minute must have completed by the explicit as-of clock;
  incomplete higher-timeframe buckets are omitted.
- Live and historical/rebuild paths must use the same contract.
- Partial bars, session boundaries, missing bars and warm-up must be explicit.
- The offline legacy spot-feature builder still uses the UTC wall-clock
  resampler and remains a migration item.
- No independently acquired higher interval may silently replace the
  canonical derived series.

## 9. EV-01 — evidence-path safety

- Inventory evidence and research writers, output roots and consumers.
- Ensure evidence/research artifacts cannot overwrite Bronze, Silver, Gold,
  primary databases, decision records or immutable published bundles.
- Use explicit versioned output identities and manifests.
- Fail closed on path collisions or ambiguous destinations.
- Preserve exact source lineage and distinguish observational evidence from
  decision-authorized evidence.

## 10. P0 migration and operational acceptance — separate gate

P0 operational migration/acceptance remains distinct from P1 code work:

- Migrate approved source observations and captured RV evidence.
- Consolidate existing standalone Bronze/Silver/Gold and native-IV30 stores.
- Rebuild current Silver/Gold artifacts from eligible source observations.
- Run operational acceptance for the paper-loop published Gold consumer cutover (bounded warmup, receipt delivery, freshness, new-bundle cadence, and fail-closed behavior).
- Move dashboard consumers to the same context.
- Verify restart/recovery, multi-process operation, freshness, replay,
  rollback and failure behavior.
- Retire `market_data.duckdb` only after all consumers have migrated and
  migration/operational acceptance is signed off.

These steps do not grant live-trading or production-cutover authority.

## 11. Quality gates

For every implementation tranche:

```powershell
uv run ruff check .
uv run mypy src scripts tests
uv run pytest -q
git diff --check
```

Run focused tests first. Run the opt-in Redis/Quack real-service integration
tests only when the corresponding service is explicitly configured. Record
user-confirmed local test results separately from code changes; do not claim
operational acceptance from synthetic tests.

## 12. Completion rule

A P1 item is complete only when:

- Its requirement-level acceptance criteria are mapped to the actual code.
- The implementation is bounded to the approved scope.
- Focused and full quality gates pass.
- Relevant documentation is updated.
- Failure/recovery behavior is validated where applicable.
- No existing ownership, eligibility, replay or paper-only safety invariant
  has been weakened.


## Native IV30 same-database owner boundary (implementation; QA accepted 2026-11-30)

- The owner-only unified Bronze verifier validates exact event/session/segment/batch/artifact/audit lineage without managing transaction boundaries.
- native_surface_recording.persist_medallion writes immutable native surface variants and audit lineage through the existing owner's one writable connection. The sidecar persist API and global separate-database invariant remain unchanged.
- native_surface_recording.replay_medallion replays from one read-only connection; exact observation ID and SHA-256 remain mandatory.
- configured_medallion_native_iv30_provider is a read-only provider factory for medallion.duckdb. It does not initialize the database, select a latest row, or grant decision eligibility.
- The existing Medallion owner initializes silver.s2_surface_variants. No second writer or owner is introduced.
- Added an end-to-end regression that captures four native expiry snapshots through the journal and existing Medallion owner, compares analytical result fields from sidecar and unified surfaces using identical payloads and reviewed calendar/forward/rate artifacts. The transport-derived batch identity is expected to differ and remains pinned independently. It then persists and exact-retries the unified surface on the owner connection, and replays through a read-only unified connection/provider.
- Fixed unified replay to reassemble through the owner-only Bronze verifier; without this, replay attempted the legacy sidecar reader against the unified schema.
- The new regression asserts exact replay/result equality, immutable retry behavior, and `decision_eligibility_asserted=false`. Focused and full Ruff, mypy and pytest gates are pending user execution.
- The sidecar remains the operational fallback; no provider switch, paper-loop wiring, historical backfill, or sidecar deletion is authorized by this tranche.


### QA acceptance update — 2026-11-30

The user confirmed focused and full QA/tests passed for the unified native surface persistence/replay tranche on branch `feat/md02-native-surface-integration`. This accepts the software integration regression only. The compatibility sidecar remains the operational fallback. No production provider/source authority, continuous owner orchestration, paper-loop provider cutover, decision eligibility, live execution, historical backfill or sidecar retirement is authorized by this QA result.

The next dependency is source readiness: dataset-specific expiry-calendar, forward and risk-free-rate normalizers are now implemented, but they do not select source authority. Provider licensing, precedence, coverage, revision semantics and point-in-time availability still require explicit review. The owner lifecycle must not synthesize or silently select these inputs. Resolve the provider/source policy and exact-pinned Silver artifact resolver before scheduling native surface recording from the continuous owner.


### Native surface reference normalizers — implementation; QA accepted 2026-11-30

Implemented `nse_quant.data_platform.native_surface_reference_normalizers`
with three versioned dataset-specific contracts:

- expiry calendar snapshot: source/availability clocks, ordered unique expiry
  instants and India-local expiry dates;
- risk-free rate: finite expiry-specific annual rate with explicit
  continuously compounded convention and source availability;
- matched forward observation: positive forward, exact underlying, source
  clock and receipt-clock consistency.

Tests exercise each normalizer through provider-neutral Bronze ingestion,
append-only Silver assessment and exact replay. The shared Silver service now
fully qualifies catalog/schema/table references (including databases named
`silver`) and persists/verifies `source_observation_id` as required Silver
lineage metadata. Regression coverage rejects both a tampered observation ID and
tampered normalized bytes. The Silver reader verifies ordinal and SHA-256 in a separate pass
before parsing stored JSON. Persisted-record JSON/identity validation failures
are also normalized to `REFERENCE_SILVER_RECORD_HASH_OR_ORDER_MISMATCH`,
rather than exposing a lower-level JSON parse error for corrupted stored bytes. The user confirmed focused and full QA passed on 2026-11-30.
Invalid calendar, rate and forward records are quarantined. The implementation deliberately does not
choose provider/source authority, create a provider configuration, infer
forwards from spot, resolve latest Silver rows, build/publish Gold, or schedule
the recorder in the continuous owner.

Focused QA (PowerShell):

```powershell
uv run pytest tests/data_platform/test_native_surface_reference_normalizers.py tests/data_platform/test_reference_data_silver.py tests/market_data/test_reference_data_ingestion.py -q
uv run ruff check src/nse_quant/data_platform/native_surface_reference_normalizers.py tests/data_platform/test_native_surface_reference_normalizers.py
uv run mypy src/nse_quant/data_platform/native_surface_reference_normalizers.py tests/data_platform/test_native_surface_reference_normalizers.py
```

Then run the repository-wide quality gates in Section 11. The user
confirmed focused and full QA passed on 2026-11-30. Provider/source authority
remains a separate review gate. See `docs/NATIVE_SURFACE_REFERENCE_NORMALIZERS.md`.

### Exact-pinned native surface reference artifact resolver — implementation; QA accepted 2026-11-30

Implemented `nse_quant.data_platform.native_surface_reference_resolver`.
The resolver requires exact Silver revision/context SHA-256 pins for calendar,
matched-forward and risk-free-rate assessments. It delegates each assessment
to `read_reference_data_silver`, which verifies the exact Bronze batch,
normalizer version, audit lineage, record hashes and active supersession state.

The caller explicitly supplies the calendar source-record ID and expiry-close
to source-record-ID maps for forward and rate observations. The expiry maps
must match; selected expiries must exist in the pinned calendar. The resolver
rejects quarantined records, subject/expiry mismatches and evidence later than
the explicit aware `as_of` cutoff. It returns canonical `(artifact_bytes,
sha256)` pairs for calendar, forward and rate, matching the existing native
surface recorder's artifact contract. Rate-map values contain only
`annual_rate`, `convention`, `source` and `available_at`.

The resolver is read-only and does not select providers, choose latest rows,
write Gold, schedule owner work or assert decision eligibility. Focused tests
cover exact pin propagation, output shape/hash, mismatched expiry maps,
quarantine rejection, as-of rejection and invalid pins. The user confirmed
focused and full QA passed on 2026-11-30. Owner-loop orchestration and sidecar
cutover remain prohibited until provider/source authority is separately
reviewed. See `docs/NATIVE_SURFACE_REFERENCE_NORMALIZERS.md`.

### Resolver-backed same-database owner persistence/replay — QA accepted 2026-11-30

Extended the unified native surface integration regression. The test now
creates actual provider-neutral Bronze batches for calendar, matched-forward
and risk-free-rate observations, normalizes them into immutable Silver
assessment revisions, and calls the production resolver with exact revision,
context and source-record pins. It passes those resolver-produced artifact
bytes to the existing sidecar comparison and Medallion owner persistence path.

Acceptance assertions cover analytical result equivalence (apart from the
separately pinned transport-derived batch ID), owner-connection immutable
persistence/retry, read-only unified replay and provider envelope equality.
The test does not change the single-writer owner lifecycle, add a writer, or
assert decision eligibility. The user confirmed focused and full QA passed on 2026-11-30. The continuous
Medallion owner now schedules reference acquisition, immutable session freeze
and S2 surface recording; the owner-side orchestration and recording tranche
is also user-QA-accepted on 2026-11-30. Source authority beyond the approved
initial source policy, paper-loop serving and sidecar retirement remain
separate gates.


### Native IV30 Quack snapshot transport — implemented; user-QA accepted 2026-12-01

Implemented the exact receipt codec, owner-connection replay publisher,
single-slot Quack authorization query and paper-side freshness-validating
provider. The owner service startup and paper-loop cutover are now wired in
the following section. The complete integration remains subject to focused
and full local QA plus real cross-process service acceptance. Eligibility
remains false and live execution remains disabled.

### Native IV30 Quack owner lifecycle and paper-loop cutover — implemented; user-QA accepted 2026-12-01

The Medallion continuous owner now initializes the dedicated
`native_surface_iv30_slot` on its existing unified Medallion writer
connection, starts the authenticated loopback-only Quack service on a
dedicated port, and publishes only after the S2 recording has been replayed
and verified again through owner-connection APIs. Slot initialization is
idempotent across owner restarts and validates the persisted schema.

The paper loop now consumes the Quack receipt through
`QuackNativeSurfaceIV30Provider`. It does not open `medallion.duckdb`,
does not use the legacy native-IV30 sidecar provider as a fallback, and
remains fail-closed when the Quack endpoint is disabled, unavailable, stale,
future-dated or mismatched. The receipt remains observation-only with
`decision_eligibility_asserted=false`; live order execution remains disabled.

A separate `native_surface_quack` configuration prevents collision with the
market-state Quack service. Enable the same endpoint configuration for the
owner and paper-loop processes, and provide its secret only through the
environment:

```powershell
$env:NATIVE_SURFACE_QUACK__ENABLED = "true"
$env:NATIVE_SURFACE_QUACK__TOKEN = "<43-character-url-safe-token>"
```

The default endpoint is loopback port 8766; it must differ from the existing
market-state Quack port. The service is started and stopped with the Medallion
owner connection. Do not expose it beyond loopback or commit its token.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/core/test_quack_settings.py tests/data_platform/test_native_surface_quack.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_capture_consumer.py -q
uv run ruff check src/nse_quant/core/settings.py src/nse_quant/data_platform/native_surface_quack.py src/nse_quant/data_platform/medallion_capture_consumer.py scripts/run_paper_loop.py tests/core/test_quack_settings.py tests/data_platform/test_native_surface_quack.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_capture_consumer.py
uv run mypy src/nse_quant/core/settings.py src/nse_quant/data_platform/native_surface_quack.py src/nse_quant/data_platform/medallion_capture_consumer.py scripts/run_paper_loop.py tests/core/test_quack_settings.py tests/data_platform/test_native_surface_quack.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_medallion_capture_consumer.py
```

This is software integration only. Real Quack extension/service startup,
cross-process owner-to-paper consumption, restart/recovery and freshness
acceptance must be exercised in the configured target environment. No
decision eligibility or live execution authority is granted.


### MD-03 — historical India VIX Bronze/Silver source

The Medallion store owner now accepts an optional historical India VIX CSV path
through `NSE_INDIA_VIX_HISTORY_CSV`. The adapter validates the exact NSE
eight-column header, strict unique ascending session dates, finite numeric
values, positive EOD closes and OHLC relationships. The source file is retained
as one exact Bronze input artifact; each source row is separately retained as a
Bronze event and normalized into `silver.india_vix_eod_history` with file hash,
Bronze event/envelope/payload pins, source row number, source date text and
quality state. Exact file retries are idempotent.

Rows with zero Open/High/Low/Prev. Close but a valid positive Close are retained
as `partial_ohlc_close_valid`. Their EOD Close remains usable for the v5
India-VIX IVP/IVR history; the OHLC fields are not repaired or used for price
action. A changed source file that introduces another value for an existing
session is retained as a separate source variant and point-in-time history
retrieval fails closed rather than selecting one silently.

The initial consolidated source contained 1,960 rows through 2026-11-27.
The operator subsequently appended 2026-11-30 (Close 16.16) and 2026-12-01
(Close 15.77), then imported the updated 1,962-row file through the owner on
2026-12-02. The accepted import reported SHA-256
`692e1992226149e532969c28774bdfc883afcb43134be8fb03beefebadb24460`,
first date 2019-01-01, last date 2026-12-01, 1,960 complete-OHLC rows and
two `partial_ohlc_close_valid` rows. The source file itself is an
operator-supplied input and is not committed to the repository.

**Runtime configuration (PowerShell):**

```powershell
$env:NSE_INDIA_VIX_HISTORY_CSV = "C:\Projects\nse_quant_platform\data\indiavix\india_vix_consolidated_2019-2026.csv"
uv run python scripts/run_medallion_store_owner.py --code-revision <40-char-git-sha> --once
```

This implements the historical VIX Bronze/Silver source only. The imported
2026-12-01 close is one calendar day old as of 2026-12-02 and satisfies the
v5 freshness window. The VIX file does not supply the separate 40-observation
native Black-76 RR25 history; that history must be derived only from exact-
replayed S2 surface recordings. No legacy proxy or ATM put/call-skew
substitution is permitted. These source gates remain fail-closed.


### MD-03 — institutional regime v5 Gold persistence contract

A dedicated `medallion_regime_gold.py` contract now persists complete typed
v5 classifier inputs, four independently supplied SHA-256 source pins (native
S2 surface recording, India VIX history file, canonical daily-candle manifest,
and RR25-history manifest), the classifier result, point-in-time clocks,
version identities and audit job in one immutable Gold build. Reads verify
payload and source hashes, build identity and successful audit lineage.
Exact replay reconstructs the typed inputs and reruns the v5 classifier.

Complete and unavailable v5 observations may both be retained. Unavailable
results remain explicitly unavailable. The classifier's provisional thresholds,
minimum history requirements and strict internal-CM/Black-76 source rules are
unchanged; this contract does not substitute ATM skew, live India VIX or a
proxy. Decision eligibility remains false.

The immutable persistence/replay contract is now connected to an owner-cycle source assembler and durable scheduler in
`medallion_regime_assembler.py` and the Medallion single-writer lifecycle. The
assembler exact-replays native S2 recordings, derives 268 complete daily OHLCV
sessions from canonical historical 1-minute Silver candles, reads point-in-time
India VIX EOD history and constructs 40-session Black-76 RR25 history. It pins
the four source manifests and fails closed when any source gate is unavailable.
The scheduler persists per-underlying attempts in `medallion_audit` and runs in
both bounded `run_once` and continuous owner cycles. The user confirmed
focused and full QA passed on 2026-12-02. Continuous regime coverage and atomic
common-context publication were still separate acceptance requirements.


### MD-03 — atomic decision-context publication contract v1

`medallion_decision_context.py` adds the shared point-in-time publication
boundary. The Medallion owner initializes and writes the bundle through its
single-writer connection. A publication requires exact immutable member IDs
for all six current families: spot features, multi-timeframe features, HAR-RV,
VRP, institutional regime and option-chain features. It does not discover
"latest" builds or silently omit a missing family.

Each member is read through its native integrity reader (or the option-chain
feature revision verifier), bound to the requested symbol/instrument, checked
for successful audit lineage and constrained by the common `market_as_of` and
`knowledge_cutoff`. The bundle retains full member payloads, source pins,
revision/build IDs, job IDs, publication clocks and a canonical SHA-256
manifest. It rejects out-of-bound members and attempts to move the active
symbol head backwards.

One owner transaction inserts the immutable bundle, advances the per-symbol
head and writes the transactional outbox intent. Exact retries are idempotent.
The exact reader verifies the bundle, head and outbox; replay revalidates all
six exact member builds. Bundle publication is asserted, but
`decision_eligibility_asserted` remains false.

The owner now persists the latest exact S2 observation ID and digest per
underlying, and runs a durable VRP Gold schedule against that pin plus the
successful HAR-RV schedule build ID. The scheduler records exact input pins,
status, attempt time and immutable build ID; unchanged successful inputs are
not rebuilt, while failed inputs are retried after a bounded interval. The
configured VRP minimum is taken from enabled strategy profiles; conflicting
thresholds for the same underlying fail configuration rather than silently
choosing one. This is still a research/evidence publication path and keeps
decision eligibility false.

The owner now selects exact build IDs from the durable per-family schedules
for all six members. The live option-chain processing path records the exact
feature revision ID and market timestamp; the owner reconciles a bounded set of
retained revisions on startup and advances the head from live batches. Equal-
time distinct revisions are marked ambiguous, and newer non-VALID feature
revisions block the prior head. Context assembly requires one
successful MTF schedule for the currently configured timeframe set, successful
spot/HAR-RV/VRP/regime schedules and one unambiguous valid option-chain pin.
Missing or ambiguous families block publication; partial bundles are never
created. The owner submits the six exact pins through the atomic context
publisher using one owner-cycle market/knowledge cutoff, records the pin set
and outcome for restart-safe retry/idempotency, and runs this path in both
run_once and run_forever. Context publication remains research/evidence
publication only; decision_eligibility_asserted stays false. This tranche
enforces common point-in-time cutoffs and native member/audit integrity, but
does not invent family-specific maximum-age thresholds; explicit freshness
policy remains a separate acceptance gate.

### MD-03 — durable decision-context outbox relay and paper_loop inbox

`medallion_decision_context_relay.py` implements a file-spool transport between
the independently owned Medallion and operational databases. This avoids
cross-process DuckDB access: the Medallion owner remains the sole writer of
`medallion.duckdb`, while `paper_loop` remains the sole writer of
`decisions.duckdb`.

The Medallion owner exports each pending immutable outbox event as canonical
JSON using an atomic temporary-file replacement. The event carries the exact
bundle ID, publication sequence, payload SHA-256 and full published context.
An existing event file is accepted only when its bytes match exactly. Export
does not mark the source event delivered.

`paper_loop` reads the event spool independently of market hours, validates
the envelope and payload digest, and inserts the payload into its
`decision_context_inbox` table in one decisions-store transaction. Only after
that transaction commits does it atomically write a receipt file. A restart
between inbox commit and receipt creation is recovered by exact inbox
idempotency and receipt regeneration. Replay mode is isolated and does not
consume operational relay events.

The Medallion owner reconciles receipts against the exact source outbox
event ID, bundle ID and payload digest, and changes the outbox status from
`PENDING` to `DELIVERED` only after a matching paper_loop receipt is present.
Duplicate delivery and reconciliation are idempotent. Invalid, tampered,
unknown or conflicting files fail closed. The inbox enforces
`decision_eligibility_asserted = FALSE`; received context is retained as
evidence and is not connected to strategy evaluation or order placement.

Dashboard consumption and proof of continuous Gold coverage remain open.
MD-03 is not complete. The relay now has a versioned, opt-in retention policy.
The Medallion owner archives only event/receipt pairs for which the event and
receipt clocks both exceed the configured hot-retention age and the exact
Medallion outbox row is DELIVERED with a matching receipt clock. Original event
and receipt bytes are preserved under content-addressed archive paths. A
content-addressed monthly manifest records both hashes and sizes; the owner
reads back and verifies the manifest and every archive object before deleting
either hot copy. Restart recovery validates manifests and archive objects
before cleaning any hot-file residue left by an interrupted two-file unlink.

Unacknowledged, malformed, conflicting, rejected and not-yet-expired files
remain hot. Archive retention is indefinite. No paper-loop inbox rows,
Medallion outbox audit rows, immutable context bundles or paper-order records
are deleted. The owner invokes compaction after receipt reconciliation and
pending export only when
`medallion.decision_context_relay_retention.enabled` is true. The default is
disabled, with a 30-day hot window and a bounded batch of 100 pairs, pending
operator review of archive storage, backup and restore.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_medallion_decision_context_owner_schedule.py tests/data_platform/test_medallion_decision_context_relay.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_medallion_regime_gold.py tests/data_platform/test_medallion_vrp_owner_schedule.py tests/persistence/test_operational_schema_roles.py -q
uv run ruff check src/nse_quant/data_platform/medallion_decision_context.py src/nse_quant/data_platform/medallion_decision_context_relay.py src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/persistence/operational_schema.py scripts/run_paper_loop.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_medallion_decision_context_owner_schedule.py tests/data_platform/test_medallion_decision_context_relay.py tests/data_platform/test_medallion_vrp_owner_schedule.py tests/persistence/test_operational_schema_roles.py
uv run mypy src/nse_quant/data_platform/medallion_decision_context.py src/nse_quant/data_platform/medallion_decision_context_relay.py src/nse_quant/data_platform/medallion_capture_consumer.py src/nse_quant/persistence/operational_schema.py scripts/run_paper_loop.py
```


### MD-03 — read-only dashboard visibility of published context

The Dash operations console now reads receipt-confirmed event/receipt pairs
from the durable relay spool. It does not open either operational or Medallion
DuckDB, create relay directories, mutate files, or derive evidence/policy
outcomes. A context appears only after the paper_loop inbox transaction has
committed and its matching receipt has been written. The panel displays the
symbol, publication sequence, bundle identity, market/knowledge cutoffs,
receipt time and exact build ID for each of the six context families.

The dashboard explicitly labels decision eligibility as FALSE. This is an
inspection surface only; it does not feed the strategy loop, alter policy,
change orders, or make a freshness/eligibility determination. Invalid event or
receipt material is shown as an unavailable state rather than silently
falling back to the live JSON snapshot. Dashboard consumption is implemented;
continuous Gold coverage and explicit family freshness policy remain open, so
MD-03 remains incomplete.

Focused QA (PowerShell):

    uv run pytest tests/data_platform/test_medallion_decision_context_relay.py tests/ui/test_dashboard_regime_vocabulary.py -q
    uv run ruff check src/nse_quant/data_platform/medallion_decision_context_relay.py src/nse_quant/ui/dash_app.py tests/data_platform/test_medallion_decision_context_relay.py
    uv run mypy src/nse_quant/data_platform/medallion_decision_context_relay.py src/nse_quant/ui/dash_app.py


### MD-03 — continuous six-family Gold coverage verification

The Medallion owner now verifies the exact scheduled build/revision for each
of the six published context families: spot features, multi-timeframe, HAR-RV,
VRP, institutional regime and option chain. It calls the existing immutable
Gold/revision readers and audit-lineage checks; it does not infer an artifact
from timestamps or substitute an older build when the current scheduled pin
is missing, unsuccessful or invalid.

Each evaluation writes a content-addressed record to
medallion_audit.gold_coverage_checks, including per-family status and exact
verified build IDs. A per-symbol schedule bounds checks to one per 60 seconds
and survives owner restart. Coverage is COMPLETE only when all six exact
members verify; otherwise it is INCOMPLETE with missing/invalid families
identified. The owner runs this check in both run_once and run_forever. The
ledger schema enforces decision_eligibility_asserted = FALSE.

This tranche verifies existence, integrity, audit lineage and point-in-time
cutoff compatibility. It deliberately does not define family-specific
freshness thresholds or claim that an old but internally valid Gold build is
fresh enough for a decision. Explicit freshness policy, retention/compaction
and operational acceptance remain open; MD-03 is not yet complete.


Focused coverage QA (PowerShell):

    uv run pytest tests/data_platform/test_medallion_gold_coverage.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_medallion_decision_context_owner_schedule.py tests/data_platform/test_medallion_decision_context_relay.py -q
    uv run ruff check src/nse_quant/data_platform/medallion_decision_context.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_medallion_gold_coverage.py
    uv run mypy src/nse_quant/data_platform/medallion_decision_context.py src/nse_quant/data_platform/medallion_capture_consumer.py

### MD-03 — live paper-loop published-context consumer cutover

The live scripts/run_paper_loop.py path now uses the receipt-confirmed
published Medallion context as its only analytical input. It does not open
market_data.duckdb, published market-state snapshots, or the legacy Quack
market-state reader. Isolated replay remains on its separate copied
market-data database.

At startup, paper_loop performs a bounded decision-context warmup (default
10 seconds, configurable with --context-warmup-seconds). Warmup consumes
pending relay events into the decisions.duckdb inbox and waits for a fresh
context with its durable receipt. A timeout or relay fault does not hold
startup indefinitely; the consumer starts fail-closed and retries through
its normal relay cycle.

medallion_decision_context_cache.py maintains a process-local cache of the
latest receipt-confirmed context per symbol. Cache refresh occurs only after
a new durable receipt is written. The live runner polls the relay at the
configurable --context-poll-seconds cadence (default 1 second), and the
decision loop evaluates only when a new context bundle arrives. Decision-time
reads are in-memory and freshness/point-in-time checked; no synchronous Gold
build, Bronze/Silver read, or Medallion DuckDB access occurs in paper_loop.

Decision-context publication and six-family Gold coverage use the active instrument processing registry intersected with enabled strategy underlyings. The wider analytics warmup scope uses all admitted active pairs. This decision-context scope remains independent of `native_surface.underlyings` and remains available when the owner is started with `--disable-native-surface`; native-surface capture and VRP retain their separately governed native-surface scope. Missing family pins still block atomic context publication.

DecisionLoop(context_only_mode=True) does not construct legacy feature
services, feature availability readers, or store-backed evidence plugins.
It cannot fall through to legacy analytics. The current context contract
continues to assert decision_eligibility_asserted=false, so new entries
remain blocked. Existing positions are monitored and exited only when the
published option-chain Gold family provides fresh, complete leg-level quote
marks. If the marks are missing or incomplete, the loop records
decision_context_position_monitoring_blocked; it does not fabricate marks
or fall back to the transitional market-data store.

Focused validation:

```powershell
uv run pytest tests/data_platform/test_medallion_decision_context_cache.py tests/strategy/test_paper_loop_decision_context.py -q
uv run ruff check src/nse_quant/data_platform/medallion_decision_context_cache.py src/nse_quant/strategy/decision_loop.py scripts/run_paper_loop.py tests/data_platform/test_medallion_decision_context_cache.py tests/strategy/test_paper_loop_decision_context.py
uv run mypy src/nse_quant/data_platform/medallion_decision_context_cache.py src/nse_quant/strategy/decision_loop.py scripts/run_paper_loop.py
```

This cutover does not retire transitional market-data files or redirect any
capture writer. Remaining item-11 acceptance includes sustained six-family
coverage, Gold leg-level quote coverage for position monitoring, calibrated
evidence/policy impact, and an explicitly approved strategy adapter before
any future decision-eligibility change.

## MD-03 active instrument scope and decision-path isolation

Warmup instrument scope is derived from the owner-maintained
`medallion_audit.instrument_processing_registry`, not a manually curated
YAML symbol/token list. The registry is reconciled from successful
`kite_rest_historical` / `historical_import` Silver 1m candle inputs in the
latest completed regular NSE session. Both the candle-normalization audit job
and its sealed-session ingestion parent must have successful terminal states.
Older-only history, failed sessions and unresolved live tick-only tokens are
excluded. The Kite native-reference pipeline is not treated as a canonical
underlying resolver.

Analytics warmup consumes the wider active processing scope. Six-family
decision-context publication and Gold coverage use only the intersection with
enabled strategy underlyings. Native-surface and VRP scope remains separately
governed. Existing explicit, versioned warmup policies remain mandatory.

The paper-loop relay consumer runs in a dedicated background worker with its
own connection to the paper-loop-owned decisions store. It performs relay
file reads, inbox receipt writes and cache refreshes away from the decision
thread. Decision cycles perform only bounded in-memory context lookup and
freshness validation. The cache has a bounded entry capacity and evicts the
least-recently-used receipt context. Receipt confirmation continues not to
assert decision or execution eligibility.


The active registry scheduler now selects due work directly in DuckDB with
oldest-due ordering and a hard per-cycle limit for warmup, Spot Features, MTF
and HAR-RV. It does not load the full active universe and every persisted
schedule row into Python dictionaries on each owner cycle. The decision-context
cache is bounded to 1,000 records, evicts expired records and uses LRU
replacement; relay polling, receipt writes and cache refresh remain in the
background worker.

### MD-03 research validation — NIFTY forward-return benchmark

The institutional-regime walk-forward report accepts an optional
`nifty_close` value on each completed-session calibration observation. When
present, it reports 1-, 5-, 10- and 21-session forward NIFTY close-to-close
returns for each out-of-sample test fold. These values are outcome labels only:
they are not available to the contemporaneous feature set, threshold selection,
or paper-loop decision path.

Each horizon reports available and unavailable label counts, mean and median
return, and positive-return fraction. A return is omitted when either endpoint
close is missing or the requested future observation is outside the available
history. The CSV runner accepts the optional `nifty_close` column; existing
CSV inputs without it remain compatible and produce unavailable benchmark
labels.

This is a report-level calculation, not yet proof of governed source
provenance. The input close series must be populated from complete, point-in-time
NIFTY sessions in canonical Medallion Silver, with the source revision and
candle manifest pinned in the upstream source manifest. The legacy
`spot_candles` / `option_stream` exporter is not accepted as the source for
this benchmark. Source-loader integration, strategy target/stop outcome
classification, P&L validation, evidence-family correlation/ablation, and
operational acceptance remain open. No eligibility, threshold, or execution
authority is changed.



## MD-03 research validation tranche — governed calibration and strategy outcomes

**Implementation status: code committed; user-confirmed QA/test pass (2026-12-03); empirical data-coverage acceptance pending.**

- Added `scripts/export_institutional_regime_calibration_medallion.py` as a separate governed exporter. It reads NIFTY 1-minute candle revisions from unified `medallion.duckdb`, reads option IV/delta observations from the configured reference Silver database, and reads India VIX only from the explicitly supplied, hashed NSE CSV.
- The candle path uses the configured `NSETradingCalendar`, exact latest-as-of Silver revisions, a complete 375-minute regular-session grid, and per-session revision manifests. It requires 688 consecutive complete sessions to produce the 423-session minimum after price-feature initialization. It does not fall back to `spot_candles` or other legacy monolithic tables.
- The option path selects the latest timestamp per IST session from `silver.silver.option_stream_observations`, requires one exact Bronze snapshot identity at that timestamp, preserves Silver revision IDs, uses valid rows only, and does not fall back to an older snapshot or extrapolate constant-maturity IV/skew.
- The exporter writes the feature CSV and a separate full NSE-session NIFTY close CSV. The latter preserves forward-return horizons across sessions where another evidence family is missing. The calibration runner accepts this file through `--benchmark-closes`; old prepared CSV inputs remain supported.
- NIFTY forward returns are now indexed against the complete supplied session series (1/5/10/21 sessions), not the subset of sessions with complete calibration features. Invalid/duplicate benchmark sessions fail closed.
- Added `research/backtest_outcomes.py` and `scripts/export_backtest_outcome_labels.py` to label/export completed backtest trades from the actual sequential portfolio exit lifecycle. The backtest now records the last complete option-mark timestamp and will not trigger target/stop exits on a stale/incomplete spread mark: `TARGET_FIRST`, `STOP_FIRST`, `TIME_EXIT`, `AMBIGUOUS`, or `UNRESOLVED`. It does not infer option-spread exits from NIFTY OHLC. It marks overlapping target/stop contracts ambiguous, labels only the first qualifying exit condition at the BacktestEngine snapshot evaluation cadence (no intrabar path reconstruction), and does not mislabel IV-collapse/expected-move exits.
- The outcome exporter consumes the existing `BacktestEngine` `trades.csv` output (including the exit-mark timestamp) and writes an independently hashed label CSV/manifest. A target/stop label and gross P&L are emitted only when the final option mark is current at the recorded close; otherwise the label/P&L remains unresolved/unavailable. It does not generate trades or alter backtest execution.\n- The current backtest P&L is not a complete net-cost result: entry slippage is modeled, but fees/taxes and exit slippage are not. The outcome summary explicitly reports gross P&L and `net_pnl_available=false`; no net-P&L claim is made.
- These artifacts are diagnostic only. They do not alter policy roles, thresholds, decision eligibility, paper execution, or live trading.

**Remaining MD-03 research acceptance:** empirical real-data source coverage and calendar continuity; execution of the OOS/cost pipeline against actual completed backtests, the governed NSE calendar and source-backed effective-dated rate schedule; reconciliation of partial fills and any missing instrument applicability; evidence-family correlation and ablation from actual pinned decision-context member payloads; and review of the resulting OOS evidence. The user confirmed that QA and tests passed in the original Windows working tree on 2026-12-03; this confirmation is user-reported and was not independently reproduced in this session. No threshold promotion or policy activation is included.

### 3.10 MD-03 — chronological strategy outcome OOS cohorts and modeled transaction costs

The research-only exporter `scripts/export_backtest_oos_cohort.py` builds
expanding-window chronological OOS cohorts from completed backtest outcome
rows. It requires a caller-supplied governed NSE session calendar; it does not
compress missing sessions by counting only dates on which trades happened.
The default fold geometry is 360 prior sessions followed by 63 test sessions,
then a further non-overlapping 63-session test window. Every exported row is
attributed to exactly one test fold. Trades outside complete test windows and
trades whose exit is not observed by the end of their entry fold are excluded
from OOS attribution. Strategy-version, experiment-family, experiment-version
and backtest-run lineage must be present and consistent within the run.
The three strategy/experiment identifiers are pinned in `BacktestConfig`
before replay; the engine carries them, the run ID and the exact configured
backtest date range into each trade row and outcome-label export. The lineage
JSON is a verification manifest, not a post-hoc mechanism for assigning
missing identities. The supplied NSE calendar is clipped to that exact run
date range before fold construction. The OOS exporter also consumes the exact
BacktestEngine `decisions.csv` and requires at least one observed decision
snapshot on every governed session in the clipped run range. The default
minimum is 100 snapshots per session, matching `BacktestConfig.min_snapshots`;
`--minimum-snapshots-per-session` must be aligned if a run used a non-default
minimum. Missing, below-minimum or out-of-calendar decision sessions fail
closed; they cannot silently count toward the 360/63 fold geometry.
Per-session snapshot counts and the decisions CSV hash are recorded in the
cohort manifest. The retired single-run warehouse CLI is not available; the
OOS exporter intentionally rejects runs that do not carry all three immutable
identifiers.

The modeled cost engine consumes leg/order-level fill observations and a
separate effective-dated charge schedule. The schedule must provide explicit
source name, URL, timezone-aware publication timestamp, schedule version,
applicability (exchange, segment, instrument type and side), effective dates,
calculation basis and rate for each required charge code: brokerage, STT,
exchange transaction charges, stamp duty, SEBI fees, GST and exit slippage.
Supported bases are `TURNOVER_PERCENT`, `TURNOVER_PERCENT_CAPPED`, `TURNOVER_BPS`,
`TURNOVER_PER_CRORE`, `FLAT_PER_ORDER` and `TAXABLE_BASE_PERCENT`.
Capped percentage rows require an explicit positive `cap_amount`.
Each source publication timestamp must be no later than the fill timestamp,
preventing retrospective rate publication from leaking into historical costs.
STT and stamp duty require side-specific rows, including an explicit zero
where a charge is not applicable. A zero rate is accepted only when explicitly
supplied with source provenance. Missing or overlapping applicable rates
make that trade's modeled cost unavailable; no rate is assumed to be zero.
Outcome labels remain in the OOS cohort even when cost coverage is incomplete. GST taxable-base codes are explicit
schedule inputs. Entry slippage is already embedded in the existing backtest
entry prices and is not double-counted.

The BacktestEngine now writes `trade_leg_fills.csv` alongside
`trades.csv`: entry rows preserve the slippage-adjusted simulated leg prices,
and exit rows preserve the exact per-leg marks at the current exit-mark
timestamp. The current backtest does not persist broker-executed exit fills.
Accordingly, EXIT observations are explicitly marked `EXIT_MARK_ESTIMATE`;
the schedule-derived exit slippage and resulting `modeled_net_pnl` are
estimates, not actual realized net P&L. Instrument exchange, segment and
instrument type are carried from the source option-stream rows when present;
if any are absent, the cost engine rejects the missing applicability inputs
rather than inferring NSE/NFO or index/stock classification. The OOS exporter
requires each exit-mark timestamp to equal the closed timestamp. Order IDs in this export are synthetic per-leg/per-phase identifiers, not
broker order IDs; flat or capped brokerage is therefore modeled per leg order.
Partial fills are not yet reconciled: one row per leg/order/phase is required
and duplicate partial-fill rows fail closed. The output always sets
`actual_net_pnl_available=false`, `decision_eligibility_asserted=false`
and `execution_authorized=false`.

The exporter requires six input files:
- completed outcome-label CSV produced by `scripts/export_backtest_outcome_labels.py`;
- per-leg fill observations CSV produced by `BacktestEngine.save()` as `trade_leg_fills.csv`;
- `decisions.csv` produced by `BacktestEngine.save()`, used to verify that every governed NSE session in the backtest range has actual observations;
- effective-dated charge schedule CSV with the fields implemented in
  `oos_outcome_cohorts.py`;
- governed NSE sessions CSV with a `session` ISO-date column; and
- lineage JSON containing exact `strategy_version_id`,
  `experiment_family_id`, `experiment_version_id` and `backtest_run_id`.
  All four values are cross-checked against the identities captured by the
  backtest run; missing IDs cannot be filled in after the replay.

Example:
`uv run python scripts/export_backtest_oos_cohort.py --trades <outcome_labels.csv> --fills <trade_leg_fills.csv> --decisions <decisions.csv> --rates <cost_rates.csv> --sessions <nse_sessions.csv> --lineage <run_lineage.json> --output <oos_cohort.csv> --manifest <oos_cohort.manifest.json>`

The uploaded market-data sample archive contains capture/Medallion evidence,
not a prebuilt backtest outcome export or leg-fill file. It therefore does not
by itself establish OOS trade results or permit a real-data cost calculation.
The new exporter and tests are committed to PR #10. User confirmed that target-Windows QA and tests passed in the original working tree on 2026-12-03; the exact command output was not supplied and no independent CI result is asserted. Empirical OOS/cost execution against actual completed backtest outputs and source-attributed rate inputs remains pending.
This is diagnostic research only; it does not promote evidence, change policy
roles, decision eligibility, paper execution or live execution authority.


### 3.13 MD-03 — exact-replay native option-chain research coverage

Extended the existing read-only research preflight to
`medallion-research-preflight@2` with
`historical_option_chain_coverage`. This is source-specific coverage reporting,
not a new registry, capture scheduler, readiness enum or publication path.

**Source and lineage checks**

- Inspects the existing unified Silver tables
  `silver.native_option_chain_snapshots`,
  `silver.native_option_quotes` and
  `silver.native_option_chain_session_receipts`, scoped to the requested
  underlying, requested regular-session date range and report knowledge cutoff.
- Requires the existing Bronze event/batch tables and Medallion audit job
  tables. Missing source/audit tables and incompatible Silver schemas are
  reported explicitly; the preflight does not initialize or repair them.
- Replays each observed snapshot through the existing read-only
  `read_recording_owner` boundary. It verifies the exact Bronze capture event,
  envelope, payload bytes, recording fingerprint and retained ingestion
  lineage against the Silver snapshot pins.
- Re-derives the quote observation identity/revision set from the exact Bronze
  snapshot using the existing native snapshot codec. The derived quote IDs and
  revisions must match the Silver quote rows for that capture event, and quote
  rows must reference the same normalization job as the snapshot.
- Requires the existing Silver capture-session receipt and a successful
  `medallion.normalize_native_option_chain@2` audit job with the recorded
  parent capture job. Orphan Silver quote rows are reported and prevent the
  observed snapshot/quote replay check from passing.
- Reports snapshot and quote counts, verified/failed snapshot counts, sessions
  with and without observations, capture-session identities and bounded-query
  outcomes.

**Interpretation and safety**

- The stream does not have a universal per-session capture cadence in its
  current contract. Sessions without observations are therefore reported as
  missing observations, not asserted to be failed or incomplete captures.
- A verified Bronze/Silver observation proves exact source/revision lineage
  for that observation; it does not prove that the requested research window
  has sufficient option-chain sampling, expiry coverage, quote quality or
  usable Gold features.
- Gold option-chain serving counts remain diagnostic only. The serving
  projection does not provide a reliable underlying-scoped historical
  completeness proof.
- All report fields remain diagnostic. Research execution, backtest execution,
  decision eligibility and execution authorization remain FALSE.

**Tests added**

- The existing native option-chain integration test now exercises the
  preflight against a real committed capture → Bronze → Silver session and
  asserts exact snapshot replay, quote revision-set agreement and
  non-assertion of capture completeness.
- The research-preflight test verifies that missing native option-chain source
  tables are reported explicitly without treating missing schema as a valid
  empty history.

**Validation pending**

The latest branch head has no GitHub status checks or workflow runs. Target
Windows focused tests, Ruff, mypy, full `pytest -q` and
`git diff --check` have not yet been verified for this extension. This
section records implementation scope, not QA acceptance.


### 3.14 MD-03 — exact-replay institutional-regime historical coverage (preflight v4)

The existing read-only preflight now reports `historical_institutional_regime_coverage`. It does not add a regime registry, rebuild/publish Gold, or infer a daily publication cadence.

For each observed `gold.institutional_regime_builds` record in the requested underlying/session window and report knowledge cutoff, the preflight:

- Uses the existing `medallion_regime_gold.read` boundary to verify immutable Gold payload bytes, source-manifest identity and successful publication audit lineage, then calls the existing exact classifier replay.
- Reconstructs the four source pins from the existing regime assembler: `native_surface_recording`, `india_vix_history_file`, `daily_candle_manifest` and `rr25_history_manifest`.
- Replays the current native S2 surface and the exact RR25 history through the existing native-surface Bronze/Silver owner boundary.
- Recomputes the daily 1-minute candle manifest using the configured NSE calendar and the same 268-session assembler contract.
- Verifies the India VIX source-file bytes against the pinned SHA-256 artifact, parses that exact file, checks each selected Silver row against its exact Bronze payload/event identity, and checks successful capture/normalization audit jobs and false decision-eligibility flags.
- Reconstructs the persisted classifier inputs from those source histories and compares the canonical input document and all four source pins with the immutable Gold record.

The query is bounded to 5,000 regime Gold builds. Missing build sessions are reported diagnostically; this extension does not assert a universal build cadence or historical completeness. A replay-verified build proves the integrity of that build's exact inputs and result, not adequate history, continuous source capture, sample sufficiency, regime quality, or research readiness. All research/backtest/decision/execution authority flags remain FALSE. The preflight remains SELECT-only and does not call schema initializers, publish Gold, or alter source data.

Focused tests cover explicit source absence/no schema mutation and a positive source-replay fixture that compares all four pins plus the 40-session RR25, 121-session India VIX and 268-session candle inputs. Target Windows QA and repository tests for this extension were user-confirmed passed on 2026-12-03.


### 3.15 MD-03 — exact-replay spot, multi-timeframe and HAR-RV historical coverage (preflight v5)

The existing read-only preflight now reports `historical_spot_features_coverage`, `historical_multi_timeframe_coverage` and `historical_har_rv_coverage`. This extends the existing family builders and does not add a source registry, Gold writer, schedule, freshness threshold or historical completeness rule.

For each observed build in the requested underlying, regular-session date window and report knowledge cutoff, the preflight:

- Checks the exact Gold family schema, immutable build reader, source-manifest/payload integrity and publication job/event lineage.
- Calls each family's existing exact replay boundary to recompute the build from its original point-in-time Silver 1-minute candle view. The existing builders revalidate the selected source observation/revision pins, raw source-payload hashes, provider payload projections, OHLCV semantics and session-anchored calculations.
- Verifies that every source pin's normalization job and its parent historical-ingestion job have successful audit outcomes.
- Replays MTF with the exact timeframe set stored in that immutable build; it does not infer, add or substitute timeframes from current strategy configuration.
- Preserves the native family contracts: 50 complete sessions for Spot Features, the exact stored requested intervals and their existing bucket requirements for MTF, and the existing governed session/daily-observation and HAR calibration contract for HAR-RV.
- Resolves instrument-token ambiguity explicitly. Each family query is bounded to 5,000 builds and 2,000,000 aggregate pinned source rows.
- Reports missing build sessions diagnostically. A verified build establishes the integrity of that build's exact source and result; it does not prove continuous capture, a universal build cadence, sufficient history, freshness for a live decision, or research readiness.

The existing family replay functions now skip schema initialization when invoked with `_persist=False`; this avoids DDL on the read-only research connection. The preflight is operator-invoked only and is not wired into the Medallion owner cycle, paper_loop, or live decision path, so this diagnostic work adds no synchronous computation or I/O to live capture, paper decisions, or live execution. It remains SELECT-only, creates no audit records, publishes no Gold, and leaves research/backtest/decision/execution authority flags FALSE.

Focused source-absence/no-schema-mutation, replay-without-schema-initialization, positive multi-family audit/replay, and fail-closed Gold/Silver lineage fixtures have been added. The user confirmed target Windows QA and repository tests passed for the MD-03 tranche on 2026-12-03.


### 3.16 MD-03 — explicit research-readiness gate audit (preflight v7)

The existing read-only preflight includes `research_gate_audit`. This is a diagnostic of what historical source replay does not establish; it does not create a second readiness system or authorize research.

- Strategy governance preserves the distinction between a validated/enabled settings profile and an immutable approved strategy version. The current configured profile is not treated as approval.
- Experiment governance preserves the existing completed-run registry as a run index, not an immutable approved experiment definition.
- OOS diagnostics report only ordered segments of complete canonical 1-minute sessions already measured by candle preflight. They do not claim OOS feasibility, derive fold geometry, execute a backtest, or infer a minimum history/sample threshold.
- Transaction-cost assessment still identifies static backtest assumptions and missing effective-dated cost governance. Missing costs are not replaced with zero.
- The new `decision_evidence_audit` inspects the existing `operational_schema.DECISIONS_DDL` contract read-only: decisions, gate_results, risk_decisions, decision_evidence, evidence_snapshots and decision_context_inbox. It validates received decision-context receipt payload canonicalization, SHA-256, recomputed bundle identity, symbol identity, receiver identity, publication sequence and the false decision-eligibility flag. Legacy plugin evidence tables are reported as distinct from atomic decision-context bundle receipts. Missing inputs, absent receipts, schema drift or invalid hashes fail closed.
- The same audit can inspect an existing `BacktestEngine.save` run directory. It verifies the five existing files (summary.json, decisions.csv, equity_curve.csv, trades.csv, trade_leg_fills.csv), hashes files incrementally, streams CSV rows, checks required columns and summary row counts, and reconciles trade run/strategy/experiment lineage. It explicitly records that decisions.csv rows do not carry run lineage and that the summary metadata is the run-level binding. Exit marks remain estimates, not broker fills.
- CLI inputs are optional and explicit: `--decisions-db` and `--backtest-artifact-dir`. The operational DB is opened read-only. The Medallion connection remains read-only. The audit does not initialize schemas, mutate source artifacts, publish Gold, schedule work, execute backtests, or add work to paper/live decision paths.
- The report adds blockers when either audit input is absent or its contract cannot be verified. All authority flags remain false.

Tests cover valid and invalid decision-context receipts, the existing decisions-role schema, complete and inconsistent backtest artifact lineage, artifact count/hash generation, absent inputs, and the no-authority boundary. QA for v7 is pending user execution on the target Windows environment; no independent CI result is asserted.

Still not claimed complete: immutable strategy approval, immutable experiment-definition governance, actual fold feasibility, and effective-dated instrument-applicable cost schedule verification. Those require inspection and replay of their authoritative contracts before implementation. No duplicate registry, invented threshold, or replacement schema is introduced.


### 3.17 MD-03 — immutable research artifact and approval records

The existing `medallion_evidence_registry` now owns the minimal research
governance extension inside `medallion.duckdb` / `gold`. It uses one
append-only `gold.research_governance_records` table; it adds no database,
parallel registry, approval service, policy role or runtime dependency.

The extension keeps three artifacts distinct:

- A strategy version is the exact strategy configuration, identified using
  the same content-addressed `strategy_version_id` already used by evidence
  policy snapshots. The existing Medallion evidence-bundle publisher
  idempotently persists this artifact whenever the full strategy config is
  present; it does not synthesize a payload for hash-only legacy snapshots.
- An experiment definition is a separate immutable definition whose identity
  pins its experiment ID, exact definition hash and parent strategy version.
  It cannot be persisted unless that strategy version is already registered.
- An approval is an explicit append-only research-governance event against the
  exact artifact ID and hash. It records the decision, approver, rationale,
  timezone-aware decision time and the prior approval it supersedes. The
approver value is explicit caller-supplied attribution; this implementation
does not claim to authenticate that identity or provide an IAM/signature layer.

A later approval must explicitly supersede the current latest approval and
must have a strictly later decision timestamp. The read-only verifier checks
artifact and approval payload hashes, exact artifact pins, chronology and the
unbroken supersession chain. Missing schema, missing artifacts, invalid hashes,
forked history or unsupported decisions fail closed.

The preflight now resolves strategy approval against the exact configured
strategy-version hash. An optional `--experiment-definition-json` input lets
the operator supply the exact experiment artifact identity/definition for
read-only approval verification. The preflight never writes governance records.

This is research approval only. Every artifact and approval explicitly retains
`research_execution_permitted=false`, `decision_eligibility_asserted=false`
and `execution_authorized=false`. Approval does not execute a backtest, certify
data sufficiency/OOS feasibility, promote evidence policy roles, or authorize
paper/live trading. No records are bootstrapped: an empty store remains
unapproved until an operator explicitly persists and approves real definitions.

Focused acceptance:
`uv run pytest tests/data_platform/test_medallion_evidence_registry.py tests/research/test_medallion_research_readiness.py -q`
plus Ruff, mypy for the changed research/data-platform modules, full repository
`pytest -q` and `git diff --check`. Target-Windows QA is pending.

### 3.18 MD-03 — OOS fold feasibility and effective-dated cost audit (preflight v9)

The existing OOS cohort builder and cost calculator are now connected to the
read-only research preflight. This closes the diagnostic gap without adding a
second walk-forward engine, cost registry, database or research execution
path.

**OOS fold feasibility**

- The preflight reads fold geometry only from the exact experiment definition
  supplied through `--experiment-definition-json` and whose identity is
  recomputed against the configured strategy version.
- Supported definition fields are `folds: "expanding"` and either
  `fold_configuration` or top-level `train_sessions` /
  `minimum_train_sessions`, `test_sessions` and optional `step_sessions`.
  Missing train/test geometry or an unsupported method remains
  `not_assessed`; no defaults or minimum sample thresholds are inferred.
- Session geometry is computed only from complete canonical 1-minute NSE
  sessions already verified by the historical candle preflight. An
  incomplete session splits the history into separate segments; segments
  are never joined to manufacture a fold.
- The fold-count calculation follows the existing
  `backtest-oos-cohort@1` expanding-window, non-overlapping test-window
  contract. It reports supportable fold geometry only; it does not assign
  trades, select parameters, execute a backtest or claim OOS performance.
- Geometry assessment is separate from immutable experiment approval. A
  correctly identified but unapproved definition may be assessed
  diagnostically; approval remains independently required and no research
  execution is authorized.

**Effective-dated cost schedule audit**

- Optional `--cost-schedule-csv` supplies the effective-dated,
  source-attributed rate schedule to inspect against the existing
  `trade_leg_fills.csv` and `trades.csv` in `--backtest-artifact-dir`.
  For the native BacktestEngine trade schema, mark-current status is derived
  from `last_marked_at == closed_at`; an explicit outcome-label flag, when
  present, is also honored.
- The audit reuses `oos_outcome_cohorts.calculate_modeled_trade_costs` and
  requires the existing charge contract: brokerage, STT, exchange
  transaction charges, stamp duty, SEBI, GST and exit slippage.
- Each matched rate must cover the fill's effective date and exchange,
  segment, instrument type and order side; source attribution and
  publication time must be present and no later than the fill time.
  Missing or ambiguous rates leave that trade's cost unavailable. They are
  never treated as zero.
- Entry slippage remains embedded in the saved simulated entry price and is
  not charged twice. Exit slippage is an estimate applied to exit marks,
  not an executed broker fill. The audit never reports actual net P&L.
- The audit is read-only and writes no schedule, cost, OOS or evidence
  records. A partial trade-cost audit does not count as schedule verification.

**Acceptance**

Focused tests cover fold counts across separated complete-session segments,
missing fold parameters, source/effective-time/instrument matching, missing
rate fail-closed behavior and the non-authority boundary. Run:

```powershell
uv run pytest tests/research/test_oos_outcome_cohorts.py tests/research/test_medallion_research_readiness.py -q
uv run ruff check src/nse_quant/research/oos_outcome_cohorts.py src/nse_quant/research/medallion_research_readiness.py scripts/inspect/medallion_research_preflight.py tests/research/test_oos_outcome_cohorts.py tests/research/test_medallion_research_readiness.py
uv run mypy src/nse_quant/research/oos_outcome_cohorts.py src/nse_quant/research/medallion_research_readiness.py scripts/inspect/medallion_research_preflight.py tests/research/test_oos_outcome_cohorts.py tests/research/test_medallion_research_readiness.py
uv run pytest -q
git diff --check
```

Target-Windows QA remains pending. The preflight remains diagnostic only:
`research_execution_permitted`, `backtest_execution_attempted`,
`decision_eligibility_asserted` and `execution_authorized` remain FALSE.


### 3.19 Compatibility runner quarantine — 2026-12-04

The two identified monolithic compatibility entry points,
`src/nse_quant/core/loop.py` and `scripts/run_platform.py`, are now
fail-closed quarantine stubs. They no longer open `DuckDBStore()`, create a
legacy `DecisionLoop`, authenticate to Kite or start a combined dashboard
thread. They direct operators to the supported split-process paper-loop and
dashboard commands. A focused regression test asserts both entry points
reject invocation and expose no `DuckDBStore` constructor.

Run:

```powershell
uv run pytest tests/scripts/test_legacy_compatibility_entrypoints.py -q
uv run ruff check src/nse_quant/core/loop.py scripts/run_platform.py tests/scripts/test_legacy_compatibility_entrypoints.py
uv run mypy src/nse_quant/core/loop.py scripts/run_platform.py tests/scripts/test_legacy_compatibility_entrypoints.py
uv run pytest -q
git diff --check
```

This quarantines only these two compatibility entry points. It does not
migrate or retire the `kite_stream` writer, other direct legacy-store
consumers, replay readers, dashboards or reports. Global legacy-store
retirement remains unauthorized pending the migration and operational gates.

**QA acceptance — 2026-12-04:** The user confirmed target-Windows QA and
repository tests passed for this quarantine tranche. This is user-reported
validation from the original Windows working tree; no independent CI run is
claimed. The two entry points remain quarantined. The active `kite_stream`
writer and other legacy-store consumers are not retired by this result.

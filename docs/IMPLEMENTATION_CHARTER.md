# NSE Quant Platform — Implementation Charter

**Status:** Authoritative implementation contract  
**Version:** 1.3.0  
**Created:** 2026-11-22  
**Last updated:** 2026-12-03  
**Owner:** Platform owner  

This charter is the single source of truth for implementation decisions. It prevents architectural, regime, data, execution, and UI drift.

Any code, configuration, schema, strategy, or infrastructure change must either comply with this charter or explicitly propose a versioned charter amendment.

## 1. Purpose

Build a modular, auditable NSE quantitative decision platform that supports:

- Live market-data capture.
- Operational decision-making.
- Paper trading.
- Live broker execution under explicit operational authorization.
- Research and backtesting.
- Governed Medallion data pipelines.
- Versioned regime, feature, policy, and strategy artifacts.
- Future expansion to cash stocks, stock options, spreads, and multi-leg strategies.

The platform must remain safe, observable, reproducible, and portable between Windows 11 today and Linux/cloud deployment later.

## 2. Authoritative sources

| Area | Authoritative source |
|---|---|
| Canonical options regime taxonomy and strategy playbook | `INFO/108-regime-strategy-playbook-v2.md` |
| Legacy regime reference | `INFO/108-regime-strategy-playbook.md` |
| Implementation decisions and constraints | `INFO/Drift-free implementation-Part1` through `Part4` |
| Quantitative governance principles | `INFO/framework-foundations-quantitative-measurement.md` |
| Optimization and governance principles | `INFO/quantitative-optimization-governance-operating-principles.md` |
| Strategy structures and controls | `INFO/strategy-structures-execution-risks-controls.md` |
| Iron-condor operational manual | `docs/strategies/iron_condor_master_manual.md` |
| Current platform configuration | `config/settings.yaml` |
| Test configuration | `config/settings.test.yaml` |

INFO documents may contain informational guidance, external research, or proposed performance targets. Such content must be validated before it becomes a binding implementation requirement.

## 3. Locked platform decisions

| Decision | Locked value |
|---|---|
| Trading mode | Paper and live execution supported; paper is the default |
| Live trading | Disabled by default; available only after explicit session authorization and all implementation/operational gates pass |
| Primary tradable underlying | NIFTY |
| Initial strategy | `iron_condor_monitor` |
| Decision-loop interval | Event-driven hot path; 15-second cadence is supervisory/slow-cycle only |
| Option-chain capture interval | Streaming updates for the hot path; 30-second snapshot cadence is refresh/fallback only |
| Cash stocks | Research/context only initially; fully tradeable later |
| Stock options | Disabled |
| Index options beyond NIFTY | Disabled |
| Spreads | Disabled |
| Multi-leg strategies | Disabled |
| Alerts | Telegram |
| Dashboard | High priority |
| Deployment | Single user, multiple terminal processes |
| Current OS | Windows 11 |
| Future OS | Linux / cloud-ready |

## 4. Canonical architecture

### 4.1 Target live data and decision flow

The target architecture removes `market_data.duckdb` as a separate operational
database. Live market observations are captured once and flow into the governed
Medallion pipeline. The decision loop consumes published Gold context; it does
not depend on a mutable market-data database.

```text
Kite provider / streaming session
              |
              v
kite_stream — sole live market-data owner
              |
        normalize + sequence
              |
       +------+-----------------------------+
       |                                    |
       v                                    v
bounded low-latency event path       durable capture handoff
       |                                    |
       v                                    v
decision runtime / hot state         Medallion store owner
       |                              Bronze -> Silver -> Gold
       |                                    |
       |                              immutable Gold context
       |                                    |
       +--------- latest valid context -----+
                     |
             strategy + pre-trade risk
                     |
              execution mode router
                  /        \\
                 v          v
           PaperBroker   KiteBroker
                 |          |
                 +-- order lifecycle --+
                            |
             decisions.duckdb + paper_orders.duckdb
                            |
                        dashboard
```

The capture handoff is a bounded, durable transport/recovery boundary, not a
fourth database or an alternative analytical store. It must preserve event
identity, ordering, source clocks, receipt/durability clocks, payload hashes,
and acknowledgement/recovery state. Its implementation must not introduce a
second market-data capture owner.

### 4.2 Three primary DuckDB databases

The target contains exactly three primary DuckDB databases:

| Database | Owner | Responsibility |
|---|---|---|
| `medallion.duckdb` | Medallion store owner | Bronze, Silver, Gold, evidence evaluations, publication manifests and versioned feature bundles |
| `decisions.duckdb` | execution runtime (`paper_loop` process) | Decisions, consumed evidence, policy snapshots, eligibility, authorization and decision audit |
| `paper_orders.duckdb` | execution runtime (`paper_loop` process) | Paper/live order intents, broker acknowledgements, fills, positions, exits and order lifecycle |

Bronze, Silver and Gold are separate schemas and governed write contracts
inside `medallion.duckdb`; they are not separate primary databases in the
target. A single Medallion store-owner process/service serializes all writes to
that file. Capture processes must use the durable intake boundary and must not
open the Medallion DuckDB file as competing writers.

Existing standalone Bronze/Silver/Gold and native-IV30 files are transitional
stores. Their contents and contracts must be inventoried and consolidated
without changing provenance, evidence identity, replay pins or eligibility.
Quack's in-memory serving slot and Redis telemetry/cache are not primary
databases and do not become authoritative stores.

### 4.3 Live decision and publication boundary

- `kite_stream` is the sole live market-data capture owner. It does not own
  analytical feature calculation or decision evaluation.
- The Medallion store owner consumes the durable capture handoff and owns all
  Bronze/Silver/Gold writes. It continuously normalizes observations, builds
  analytical outputs and publishes validated versions.
- Gold publication is asynchronous relative to capture. The event-driven
  decision runtime never waits synchronously for Bronze ingestion, Silver
  transformation or Gold rebuilding.
- The decision runtime consumes ordered live market events and maintains
  incremental hot state, alongside the latest validated, published,
  point-in-time Gold context snapshot through an approved read-only interface
  or immutable snapshot transport. It does not query arbitrary latest rows or
  read mutable Bronze or Silver data.
- Strategy evaluation and pre-trade risk are shared by paper and live modes.
  An explicit execution router selects exactly one adapter per process/session:
  PaperBroker by default or the authenticated KiteBroker only after live
  authorization and all operational gates pass.
- The fast path is event-driven; it must not be implemented as a fixed
  15-second polling loop. The 15-second cadence may remain for supervisory or
  non-latency-sensitive tasks.
- Missing, stale, incomplete, invalid or incoherent required inputs remain
  unavailable and are handled by explicit decision policy. No legacy fallback
  or synthetic value is permitted.
- The dashboard reads the same published feature/regime/evidence context and
  decision records consumed by `paper_loop`. It does not independently
  calculate evidence or make decisions.
- Quack remains an optional validated snapshot transport. It does not own
  authoritative analytical data or grant decision eligibility.
- Redis is optional operational telemetry/cache infrastructure under RD-01
  through RD-04. It is not a market-data source of truth, database writer
  coordinator, lease, authorization mechanism or decision authority.

### 4.4 Transitional implementation state

The P0 implementation baseline OP-01–03 and QK-01–03 is implemented at the
code level as recorded in `docs/P0_IMPLEMENTATION_CLOSURE.md`. That baseline
established the three role-owned operational stores, immutable market-state
handoff and optional authenticated Quack integration. It is not the final
target database topology and does not authorize operational cutover.

Until the Medallion intake, publication and consumer migration are accepted,
the existing `market_data.duckdb` path remains a transitional compatibility
path only. Do not delete it, redirect writers, or cut over consumers until the
approved migration and rollback gates pass. OP/QK implementation completion
must not be conflated with data migration, cross-process operational
acceptance, Quack activation or production authorization.

### 4.5 DuckDB concurrency and published-reader rules

- Every mutable DuckDB file has exactly one designated writer process/service.
- Connections are process-local. Never share, inherit or serialize a DuckDB
  connection across process boundaries.
- The Medallion store owner is the sole writer of `medallion.duckdb`.
  `kite_stream` writes only to the durable capture-intake handoff; it must
  not open the Medallion database as a competing writer.
- No independent process may directly open a mutable DuckDB file while its
  owner holds the writer connection. A `read_only=True` flag does not bypass
  DuckDB's native file lock.
- Paper-loop, dashboard and research consumers use immutable published
  snapshots/Parquet or an explicitly validated storage-service boundary.
  They do not query arbitrary live tables from the active Medallion writer.
- Quack, when enabled, serves only its exact authorized snapshot contracts;
  its service owns its own serving files/slots and does not become the
  authoritative Medallion store.
- The execution runtime (`paper_loop` process) is the sole writer of
  `decisions.duckdb` and `paper_orders.duckdb` in both paper and live modes.
  The dashboard does not write to either database.
- Redis must not be used to coordinate DuckDB writer ownership or replace
  operating-system/process locks.
- Tests use isolated temporary stores and must not access live operational
  or paper-trading databases.

## 5. Operational interfaces and multi-process boundary

### Market-data provider boundary

Market-data providers are vendor adapters, not owners of canonical data or
decision policy. The provider capability contract is defined in
src/nse_quant/market_data/provider_registry.py and documented in
docs/MARKET_DATA_PROVIDER_INTEGRATION.md.

- Provider identity, asset-class coverage, dataset, acquisition mode and
  interval support must be declared explicitly.
- Provider selection is explicit per use case. Registration order must never
  select a source; unsupported or unavailable providers must not trigger
  silent cross-vendor fallback or source mixing.
- Kite is the currently integrated market-data adapter. Its declared
  capabilities are snapshot spot quotes, configured-interval historical index
  and equity candles, and snapshot option chains. Historical option-chain
  backfill is not advertised because it is not implemented by the current
  adapter.
- The existing kite_stream uses KiteTicker to receive spot and subscribed
  option-token updates, but the provider capability registry currently declares
  only snapshot spot/option-chain and historical candle acquisition. The
  low-latency target requires this existing stream to be exposed through an
  explicit streaming capability and a tested downstream event transport,
  including event sequencing, reconnect, subscription recovery and gap
  detection. Feed capture alone is not evidence that the decision runtime
  consumes events without polling.
- External adapters may later support historical backfill and research for
  index/equity cash and options. Vendor selection, licensing, source authority,
  precedence and reconciliation are separate governed decisions and are not
  implied by adapter registration.
- Market-data acquisition and broker order execution are separate interfaces.
  A market-data provider must not become an execution dependency.
- All adapters terminate at the ingestion boundary. Canonical instrument and
  contract identity, timestamps, provenance, Bronze/Silver schemas, quality
  gates and eligibility remain platform-owned.
- The live Kite capture owner and historical spot-candle backfill, gap
  repair, and multi-symbol import entry points register their adapter and
  validate every capability required by the run before opening any mutable
  persistence target or beginning acquisition. Capability-specific method
  protocols define the runtime contract for those workflows.
- The HistoricalOptionChainProvider protocol and governed
  historical_option_chain_ingestion boundary are implemented. An explicitly
  registered provider must advertise the historical option-chain capability;
  the boundary validates the provider contract and preserves normalized
  ChainSnapshot records as native Bronze artifacts with historical_import
  origin. The existing exact-pin native Silver builder remains the downstream
  route. No current provider implements or advertises historical option-chain
  acquisition. Do not infer that Kite supports historical option-chain data.
- The current ChainSnapshot protocol does not carry arbitrary vendor response
  bytes. Native Bronze therefore retains the canonical normalized snapshot,
  not a byte-for-byte vendor payload. Raw-payload retention and source-clock
  handling remain mandatory adapter-approval requirements and require a
  versioned artifact extension if the source contract demands original bytes.
- External reference-data integration is a required platform capability,
  but provider and source-authority selection remains open. Reference providers
  use a distinct reference capability and preserve source record identity, raw
  payload bytes, source availability time when supplied, and receipt time.
  The provider-neutral raw Bronze ingestion boundary is implemented in
  `market_data.reference_data_ingestion`; it validates the complete bounded
  response, writes immutable audited `reference_import` events, and grants no
  normalization, source-authority, research, or decision eligibility. The
  exact-pinned `data_platform.reference_data_bronze_reader` independently
  verifies the retained manifest, full event batch, hashes, clocks, audit job,
  and conflict state before returning original bytes. The
  `data_platform.reference_data_silver` framework adds immutable audited
  assessments through an explicitly supplied dataset-specific normalizer,
  canonical accepted records, quarantine dispositions, supersession and exact
  replay against Bronze. It does not provide universal dataset semantics or
  source authority. Expiry calendars, rates, forward observations and corporate
  actions remain subject to source-specific authority and quality review; Kite
  does not currently provide this capability.

### Multi-terminal validation boundary

The target remains a single-user platform with independent capture, paper-loop, dashboard, Medallion, and research processes. Connection-count wording must not force these roles into one process or make research block live capture/decisions.

Quack remains an optional, explicitly validated adapter, not an automatically activated dependency. Before operational cutover, tests must exercise concurrent writer progress, independent paper/dashboard/research clients, writer ownership, rejected unauthorized writes, failure/cleanup behavior, and bounded resource configuration on supported Windows and Linux environments. A synthetic capability probe is not validation of the actual application entry points.

Existing operational runners must be inspected and migrated explicitly. A store factory or installed extension alone is not evidence that an entry point uses it. Do not remove broker/risk controls or silently fall back to competing direct-file opens if a service is unavailable.

## 6. Regime contract

The canonical options regime taxonomy is defined by:

```text
INFO/108-regime-strategy-playbook-v2.md
```

The canonical regime has four components:

```text
IV state × term structure × skew × price action
```

The platform must use the exact four-component regime-label grammar and spelling from the v2 playbook.

### Binding rules

- Iron-condor eligibility uses the full institutional `regime_label`.
- Daily spot regimes such as `BULL|NORMAL` are market context only.
- `BULLISH`, `BEARISH`, and `MIXED` are multi-timeframe trend evidence, not regimes.
- Realized volatility is not a fifth regime axis.
- The iron-condor allowlist contains only complete four-component regime labels.
- No strategy may compare incompatible regime vocabularies.
- Every regime artifact includes `regime_version`, `as_of`, `classifier_version`, and input provenance.
- Regime labels must be validated against the canonical registry.

### Canonical price-action states

The canonical price-action states are:

```text
STRONG_BULL_TREND
STRONG_BEAR_TREND
RANGE_HIGH
RANGE_LOW
COMPRESSION
HIGH_VOL_CHOP
```

The current v4 price-action states must not be silently reinterpreted as canonical playbook states. A new versioned classifier must produce the canonical states.

## 7. Realized volatility contract

Realized volatility is not a fifth regime axis.

The canonical institutional regime remains:

```text
IV state × term structure × skew × price action
```

However, realized volatility is required for:

1. Price-action classification, especially distinguishing `COMPRESSION` from `HIGH_VOL_CHOP`.
2. Mandatory iron-condor entry validation through variance risk premium.
3. Optional risk-sizing inputs after validation.

### Variance risk premium

The iron-condor master manual requires positive variance risk premium before entry:

```text
VRP = IV² - E[RV²] > 0
```

Where:

- `IV` is current 30-day constant-maturity implied volatility.
- `E[RV²]` is a forecast of realized variance over the 30-day holding period.
- A positive VRP is required before an iron-condor entry can be considered.
- High IV Rank alone does not authorize an entry.

A regime label permits strategy evaluation; it does not authorize a trade until VRP and all other mandatory gates pass.

#### VRP decision-time implementation boundary

- The live VRP input is the native Black-76 30-calendar-day constant-maturity surface (`internal_cm`), not nearest-expiry ATM IV, India VIX, or an EOD proxy.
- The native surface is retained as an immutable, audited Silver recording linked to exact Bronze option-chain snapshots and pinned calendar, forward, and rate evidence.
- The paper loop accepts IV30 only after replaying the exact configured `observation_id` and `expected_sha256` against the retained Bronze and Silver stores, then validating the underlying, 30-day expiry bracket, source/receipt/as-of ordering, 300-second freshness, and provenance.
- Configure the pair with `NATIVE_IV30__OBSERVATION_ID` and `NATIVE_IV30__EXPECTED_SHA256` (or the `native_iv30` settings block). Both pins are required together. The provider never discovers a latest Silver row.
- With no configured pin, missing stores, replay failure, stale data, or any contract mismatch, IV30 is unavailable and the mandatory VRP gate remains blocked. Near-expiry ATM IV remains diagnostic only.
- Isolated replay mode does not open the operational native IV30 stores. Native IV30 remains observational evidence; the VRP gate itself retains its independent hard-gate authority.


### Regime-label rule

Do not append RV, VRP, or trend to the regime label.

```text
Correct:
HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP

Incorrect:
HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP_POSITIVE_VRP
```

Every decision record must retain:

```text
regime label
classifier version
realized volatility input
VRP result
VRP gate outcome
```

## 8. Evidence and decision-policy contract

Evidence is a first-class, independently evaluated input to live decision-making.
Evidence evaluation and evidence policy resolution are separate operations:
the same versioned evidence calculation may be used differently by different
strategy versions without duplicating its calculation.

### 8.1 Evidence evaluation

Each evaluation must retain, as applicable:

- Stable evidence identity and definition version.
- Evaluation identity and instrument/decision context.
- Market-as-of time and actual publication/availability time.
- Evaluated value and status.
- Confidence where the evidence definition supports a calibrated confidence.
- Quality, completeness and freshness.
- Source lineage and exact input revision references.
- Unavailable, stale, invalid or conflict reason.

Evaluation status and policy role are distinct. A positive/negative/neutral
result does not itself determine whether the evidence blocks or scores a trade.

### 8.2 Configurable evidence policy roles

The policy resolver supports these strategy-configurable roles:

| Role | Decision semantics |
|---|---|
| `hard_gate` | Required condition; failure blocks eligibility |
| `soft_score` | Adds a versioned, bounded contribution to a decision score |
| `confirmation` | Records/supports agreement with the strategy thesis |
| `contradiction` | Records evidence against the thesis; configured policy determines its permitted impact |
| `observation` | Display and audit only; no effect on score, eligibility, sizing or veto |
| `veto` | Explicit prohibitive condition for the applicable action |
| `risk_sizing` | May adjust size, stops or risk limits within separately approved bounds |

Existing plugin modes `observation`, `risk_sizing` and `hard_gate` remain
valid during migration. Mapping existing configurations to the expanded policy
model must be explicit and versioned; no implicit promotion or semantic change
is allowed.

### 8.3 Policy resolution and safety

Policy resolution is based on the immutable strategy version, evidence
definition version, applicable instrument/timeframe/context, configured role,
thresholds/weights and policy version.

- Evidence evaluation must not depend on the consuming strategy's policy.
- An observational item must never affect a score, eligibility, sizing or veto.
- A hard-gate failure cannot be overridden by a positive soft score.
- A veto is distinct from a failed hard gate and must retain its trigger/reason.
- Missing, stale, invalid and unavailable evidence are explicit states; each
  policy defines whether such a state blocks, defers or remains informational.
- Score contributions must be bounded, versioned and replayable. Correlated
  evidence must be assessed for double-counting before promotion.
- Promotion from observation to an active decision role requires a versioned
  configuration change, documented rationale, validation and approval.
- Every decision persists the exact evaluation IDs and policy snapshot used,
  including overrides and their reasons.

### 8.4 Decision Evidence Bundle

A decision context pins the exact Gold feature bundle, regime assessment,
evidence evaluation IDs, strategy version, evidence policy version, quality
assessment, market-as-of time, knowledge cutoff and publication boundary.
Decision replay follows those exact IDs; it must not resolve current/latest
evidence in place of the original decision inputs.

## 9. Multi-timeframe trend contract

Multi-timeframe trend is spot-price directional evidence.

It is not a regime axis and must not be appended to the canonical four-component institutional regime label.

The canonical regime remains:

```text
IV state × term structure × skew × price action
```

### Permitted roles

Multi-timeframe trend may:

- Provide observational context.
- Support the price-action classifier as a validated input.
- Act as a strategy-specific timing or risk-sizing filter after validation.
- Be displayed in the dashboard and retained in decision audit records.

### Prohibited roles

Multi-timeframe trend must not:

- Become a fifth regime axis.
- Automatically block iron-condor entries.
- Replace the canonical price-action classifier.
- Override the institutional regime label.

### Iron-condor timing filter

`iron_condor_monitor` has a dedicated, versioned multi-timeframe timing filter:

```text
multi_timeframe_timing_v1
```

Initial mode:

```yaml
timing_filter:
  enabled: true
  mode: observation
  min_trend_strength: 0.0005
  required_timeframes:
    - 15m
    - 60m
```

In observation mode, the filter:

- Records alignment and reasons.
- Never blocks an entry.
- Always returns `size_multiplier = 1.0`.

In `risk_sizing` mode, misalignment may reduce size.

In `hard_gate` mode, misalignment may block new entries.

Weak or unavailable trend context is treated as `OBSERVE`, not `BLOCK`, even in hard-gate mode.

The feature gate must not treat multi-timeframe misalignment as a blocking reason by default. The strategy-specific timing filter owns any future gating or sizing decision.

## 10. Cross-asset context

NIFTY options and cash stocks are distinct decision contexts.

```text
IndexOptionsContext
├── NIFTY option chain
├── IV surface / institutional regime
└── iron_condor_monitor

CashStockContext
├── equity candles and volume
├── stock-specific features
├── sector and market context
└── future cash-stock strategies
```

### Cash-stock scope

Cash stocks are research/context-only initially and may become fully tradeable later.

Initial cash-stock data:

- Daily candles.
- 1-minute candles.
- Derived intervals computed from 1-minute data as required.

Future cash-stock strategies:

- Swing and pullback trading.
- Breakout and momentum trading.
- Opening range breakout / gap-and-go.
- VWAP and moving-average pullbacks.
- Range and reversal trading.

### Breadth universe

The initial market-breadth universe is:

```text
NIFTY 200
```

The 10-stock cash watchlist is an execution/context watchlist, not the market-breadth universe.

Breadth must support:

- Advance/decline count and ratio.
- Percentage of constituents above 20/50/200-day moving averages.
- Up-volume versus down-volume ratio.
- Sector-level breadth and rotation.
- NIFTY versus equal-weight divergence.

### NIFTY options regime for cash stocks

NIFTY options regime primarily acts as a cash-stock risk adjustment.

It becomes a hard gate only for defined tail-risk or event conditions. It must never replace stock-specific regime logic.

## 11. Candle policy

The canonical intraday candle interval is:

```text
1 minute
```

Higher intervals are derived from 1-minute candles:

```text
1m → 3m → 5m → 15m → 30m → 60m → 4h
```

Daily candles remain a separate canonical EOD series.

### Derivation rules

- Do not separately capture or store every derived interval by default.
- Derive intervals through one shared, versioned resampling function.
- Materialize a derived interval only when required by a production feature, a versioned Gold artifact, or demonstrated query-performance need.
- Every derived feature records source interval, derivation version, source data range, and point-in-time timestamp.
- Derived candles must be reproducible from 1-minute source data.

## 12. Medallion live analytical contract

Medallion is a continuously operating, governed analytical pipeline. It is
not an offline-only research archive and it is not a synchronous dependency
on the decision-loop hot path.

### Bronze — source observations

- Preserve original provider observations or the earliest retained decoded
  representation where original transport bytes are unavailable.
- Capture source identity, event identity/sequence where supplied, instrument
  identifiers, event time, receipt time, durable time, capture session,
  payload/envelope hashes and schema version.
- Preserve spot ticks, option ticks, coherent option-chain snapshots,
  provider-captured candles and approved external/reference observations.
- Bronze is append-only. Corrections append new observations and retain
  supersession links where known.
- Do not put calculated IV, Greeks, IV30, PCR, RV/VRP, spot features or regime
  labels into Bronze.
- Do not relabel enriched legacy option_stream rows as pristine raw provider
  observations.

### Silver — normalized and validated observations

- Normalize source observations into typed, canonical, source-linked records.
- Resolve stable instrument/contract identity and versioned reference data.
- Preserve source revision, correction, availability and lineage.
- Validate quote quality, clocks, session alignment, gaps, completeness and
  cross-dataset coherence.
- Quarantine invalid or ambiguous observations without losing their source
  references.
- Support exact revision selection and replay at a historical knowledge
  boundary.

### Gold — continuous analytical computation and publication

Gold continuously builds and publishes versioned analytical outputs, including:

- Spot features and multi-timeframe features.
- Completed and aggregated candles.
- Option contract analytics and canonical Black-76 IV/Greeks.
- Native 30-calendar-day constant-maturity IV30 and volatility surface.
- Skew, term structure and options-structure analytics.
- Realized volatility, HAR-RV and VRP.
- Canonical institutional options regimes and relevant spot/market context.
- Breadth, sector and cross-asset context when source contracts are approved.
- Live evidence evaluations and coherent decision-context bundles.

Canonical calculation kernels must be reused. A migration must not introduce
parallel Black-76, IV30, RV, VRP, feature or regime implementations.

### Point-in-time publication

Every published artifact/bundle pins:

```text
artifact_id and contract_version
feature/evidence definition versions
code and configuration identity
exact Bronze/Silver input revisions
market_as_of
received_at / durable_at where relevant
published_at and publication sequence
knowledge cutoff
quality, completeness and freshness
unavailable reasons
content hash / manifest
```

Eligibility requires event/input cutoffs no later than market_as_of,
publication visibility no later than the decision knowledge cutoff, approved
quality/completeness, TTL and coherent-input policy. A later-arriving input
must never alter what was known at an earlier decision time.

Gold publication is atomic for every consumer-defined coherent bundle.
Failed builds do not replace the last valid published version. Retrospective
research recomputation must be labelled retrospective and must never be
represented as an artifact that was operationally published at that time.

### Live consumption

The paper loop consumes the exact published decision context through a
read-only provider or approved immutable snapshot/Quack transport. It never
reads Bronze/Silver directly, triggers synchronous builds, or selects
unbounded latest rows. The dashboard renders that same published context and
the decision trace. Stale or incomplete required context is surfaced as
unavailable and handled by the configured decision policy.

The paper-loop relay receiver uses filesystem notifications on the immutable
decision-context event spool to trigger prompt receipt processing. A bounded
poll remains mandatory as recovery for missed notifications, watcher startup
failure, and events published while the receiver is stopped. Watcher failure
must not stop receipt polling. Receipt persistence and cache refresh remain
outside the decision-critical thread; only receipt-confirmed contexts may
populate the cache. This transport does not grant decision or execution
eligibility. See `docs/DECISION_CONTEXT_RELAY.md`.

### Single-writer persistence

`medallion.duckdb` contains governed `bronze`, `silver`, `gold` and
publication schemas. One Medallion store-owner process/service serializes all
writes to this file. `kite_stream` sends identified observations through the
durable intake journal and does not open this DuckDB file as a competing
writer. The intake journal must support deterministic acknowledgement,
retry, deduplication, conflict retention and restart recovery.

Existing standalone layer databases and native IV30 evidence stores are
transitional. Their consolidation must preserve exact artifact IDs, hashes,
source pins, audit records and replay semantics. No blind file copy, table
rename, provenance upgrade or eligibility promotion is permitted.

## 13. Linux and cloud readiness

The platform must run on Windows 11 today and migrate cleanly to Linux or a cloud machine later.

Required rules:

- Use `pathlib.Path` and configuration-driven roots.
- Never hard-code `C:\` or `/srv/`.
- Use `TRADING_DATA_ROOT` for all data locations.
- Use cross-platform atomic writes: same-volume temporary file, close handle, then `os.replace()`.
- Avoid POSIX-only paths such as `/dev/shm` in application code.
- Make Redis optional and configurable through `REDIS_URL`.
- Keep process boundaries explicit.
- Use UTC internally; convert to IST only at market-session boundaries and presentation.
- Ensure every long-running process can restart safely without corrupting data.

## 14. Dashboard contract

The dashboard is an independent, read-only Plotly Dash process.

It must present the same published point-in-time context consumed by
`paper_loop`; it is not a second analytics or decision engine.

### Required live views

1. **Live Context:** instrument, spot, multi-timeframe features, option
   analytics, IV30, RV/VRP, regime, freshness and completeness.
2. **Evidence Monitor:** evidence value/status, confidence where meaningful,
   quality, freshness, policy role, decision impact and lineage.
3. **Decision Trace:** strategy/version, feature and regime bundle, evidence
   evaluations, policy resolution, hard-gate results, score contributions,
   contradictions, vetoes, final outcome and blocking reasons.
4. **Evidence Configuration:** versioned evidence definitions and
   strategy-specific policy settings, effective versions and change history.

### Dashboard rules

- Read only published Gold bundles and the exact decision/evidence records.
- Never recalculate or independently select the latest evidence.
- Display observational evidence distinctly; it must show no decision impact.
- Explicitly display stale, missing, invalid, conflicting and unavailable
  evidence.
- Display the policy role separately from the evaluation result.
- Preserve historical decision views using the exact original bundle and
  evaluation IDs.
- Never mutate decision state or operational stores directly. Any permitted
  operator control must use a separately authorized, audited interface.

## 15. Testing and rollout

Each stage has a minimum critical-path test set:

- Contract/schema tests.
- Regime-label validation tests.
- Data-integrity and point-in-time tests.
- Decision-gate tests.
- Timing-filter tests.
- Paper-trading validation.
- Audit/replay tests for governance-critical changes.
- Multi-process ownership tests.

Paper trading is the primary acceptance mechanism. A stage may proceed only after its critical tests pass and its paper-trading validation is recorded.

Tests must use isolated temporary storage and mocked providers. They must not write to live operational or paper-trading databases.

## 16. Implementation priorities and sequence

### P0 — code-level foundation implemented

The following code-level requirements are implemented and recorded in
`docs/P0_IMPLEMENTATION_CLOSURE.md`:

| ID | Requirement | Status |
|---|---|---|
| OP-01–OP-03 | Operational store ownership, writer separation and immutable market-state handoff | Implemented; operational acceptance/migration remains separate |
| QK-01–QK-03 | Optional Quack publication, authenticated consumption and authorization/lifecycle | Implemented; Quack remains disabled by default pending operational acceptance |
| VR-01 | Exact-pinned native Black-76 30-calendar-day IV30 evidence for VRP | Code baseline implemented; real-data migration and sustained operational acceptance remain separate |

P0 implementation completion is not data migration, operational acceptance,
production cutover or live-trading authorization.

### P1 — next approved implementation work

The approved P1 work items are:

| ID | Workstream | Boundary |
|---|---|---|
| RD-01–RD-04 | Redis operational capabilities | Optional process telemetry/health and explicitly scoped cache capabilities; never authoritative |
| MD-01–MD-03 | Medallion | Direct live capture handoff, Bronze/Silver/Gold processing, versioned publication and point-in-time retrieval |
| PT-01 | Data-root portability | Consistent `TRADING_DATA_ROOT` across stores, artifacts, scripts and subprocesses |
| TF-01 | Candle policy | Provider-captured 1m source and shared completed-bar resampling |
| EV-01 | Evidence-path safety | Governed isolated destinations and collision prevention |

Implementation order is sequential:

1. RD-01 through RD-04, one requirement at a time. RD-01 heartbeat code and
   target-environment QA/tests were user-confirmed on 2026-11-29; opt-in
   real-Redis acceptance remains separate. RD-02 isolates Redis connection
   and heartbeat I/O in a process-owned background worker so capture and
   decision loops submit bounded non-blocking status updates. RD-02 target
   environment QA/tests were user-confirmed on 2026-11-29; opt-in real-Redis
   acceptance remains a separate environment-level check. RD-03 has a
   bounded read-only heartbeat observer and operator CLI implemented; target-
   environment QA/tests were user-confirmed on 2026-11-30. RD-04 adds only
   background-worker recovery for optional Redis telemetry: bounded,
   interruptible exponential reconnect backoff, latest-status republishing,
   worker state/error diagnostics and recovery logs. Redis failure must never
   block market capture, decision/risk evaluation or broker order handling.
   It does not restart application processes, repair orders, alter process
   locks or grant trading authority; RD-04 target-environment QA/tests were
   user-confirmed on 2026-11-30. Optional real-Redis outage/recovery acceptance
   remains a separate environment-level check.
2. MD-01 through MD-03 in dependency order. MD-01 integrates a bounded,
   acknowledged decoded-tick journal into the existing `kite_stream` owner
   and a separate single-writer consumer that verifies and ingests completed
   sessions into the unified `medallion.duckdb`. Capture-side and
   continuous-owner focused Windows QA plus repository quality gates were
   user-confirmed as passed on 2026-11-30. On 2026-12-01, isolated process-crash /
   fresh-session recovery and quiescent backup/restore regression coverage was
   added in `tests/data_platform/test_md01_operational_recovery.py`; the user
   confirmed the new recovery tests and QA passed on 2026-12-01. Sustained
   real-process crash/restart, multi-day
   operation and filesystem/backup restoration remain separate operational
   acceptance gates. See `docs/MD01_OPERATIONAL_ACCEPTANCE.md`. MD-02 covers the broader Bronze source-family preservation and migration
   contracts. As of 2026-12-01, bounded live and historical enriched
   option-stream Bronze imports, unified option-stream Silver/Gold owner
   processing, native IV30 Bronze/Silver sidecar migration and replay,
   read-only source-family inventory, and combined source-family
   reconciliation tooling are implemented. Regression coverage now includes
   option-stream Silver/Gold semantic parity, native IV30 exact replay parity,
   combined source-family gate behavior, and audit-lineage/source-scope inventory checks.
   The user must still run local Windows QA, populate and review the complete
   operator source inventory, execute migration/reconciliation against actual
   configured files, and complete backup/restore and rollback acceptance.
   No sidecar retirement or writer cutover is implied. See
   `docs/MD02_COMPLETION_TRANCHE.md`. MD-03 covers Silver
   normalization/quality, continuous Gold computation, publication and exact
   retrieval.
3. PT-01: audit and migrate all data-root consumers and subprocess inheritance.
4. TF-01: enforce the canonical 1m source and completed-bar resampler at all
   acquisition/build boundaries.
5. EV-01: audit evidence/research writers and enforce isolated destinations.

No parallel implementation. Each tranche requires focused tests,
documentation updates and the repository quality gates before the next
tranche starts.

### P0 operational acceptance and migration — separate gate

The following remain separate from P0 code implementation and P1 feature work:

- Verify and back up existing operational and analytical stores.
- Migrate source observations and approved captured RV evidence into the
  Medallion Bronze intake without importing legacy calculated features or
  regime labels as current outputs.
- Consolidate existing standalone Bronze/Silver/Gold and native-IV30 stores
  under the target Medallion ownership contract.
- Rebuild Silver and Gold from exact eligible inputs.
- Prove capture, Medallion publication, paper-loop and dashboard operation
  across real independent processes.
- Validate restart/recovery, freshness, partial/missing data, rollback and
  exact replay.
- Retire `market_data.duckdb` only after every approved consumer has moved
  to the published Gold context and migration acceptance is signed off.

These gates do not authorize live trading or production cutover.

### Subsequent P1/P2 product work

After the data and decision contracts are accepted:

- Evidence Registry and versioned policy resolution.
- Decision Evidence Bundle integration into `paper_loop`.
- Decision Intelligence Dashboard panels using the exact decision context.
- Evidence reliability, incremental-value, correlation and regime-conditional
  research before promoting observational evidence to active policy roles.
- Shared context, breadth/sector features, cash-stock research and strategy
  expansion under their existing strategy and execution restrictions.

## 17. Prohibited drift

The following are prohibited without a charter amendment:

- Adding a new regime vocabulary.
- Using `BULL|NORMAL` for iron-condor eligibility.
- Treating multi-timeframe trend as a regime.
- Adding realized volatility as a fifth regime axis.
- Appending RV, VRP, or trend to a regime label.
- Allowing a cash-stock decision to consume an index-option regime as its own regime.
- Letting a live decision synchronously depend on Bronze/Silver/Gold processing.
- Enabling live trading without explicit per-session authorization, a validated eligible decision, pre-trade risk approval, kill-switch checks, broker reconciliation and production operational acceptance.
- Performing strategy evaluation by fixed-interval polling when a relevant live market event is available.
- Blocking feed callbacks or decision evaluation on Medallion writes, analytics rebuilds, dashboard operations or optional telemetry.
- Changing regime, feature, policy, or strategy behavior without a version bump.
- Writing research conclusions into production decisions without versioned provenance.
- Allowing multiple processes to write to the same DuckDB database.
- Running tests against live operational or paper-trading databases.
- Allowing the dashboard to directly mutate operational decision state.
- Treating multi-timeframe misalignment as an implicit feature-gate rejection.

## 18. Informational, not binding

The following items remain informational or require separate approval; they are not implied by the P1 Redis work:

- A specific numeric tick-to-decision or tick-to-order latency SLO, or throughput target, before representative target-environment benchmarks. Event-driven low-latency processing and separation from analytical work are binding architectural requirements.
- Seven to ten years of 1-minute option history.
- 100–150 trades per regime bucket.
- Kafka, Redis Streams, Delta Lake, or Iceberg as additional authoritative ingestion/storage infrastructure.
- Broad Quack server-based database access beyond the exact allowlisted snapshot contracts.
- External historical option-data vendors.
- CPU pinning.
- Global garbage-collection disabling.
- Specific Redis or JSON serialization performance claims.

These require validation against actual Kite behavior, infrastructure, cost, and observed data quality before becoming binding requirements.

## 19. Amendment process

Any change to this charter requires:

1. A clear problem statement.
2. The proposed change.
3. Evidence or validation results.
4. Impact on regime, data, execution, security, and operations.
5. A version bump.
6. An updated changelog entry.

No implementation may silently deviate from this charter.

## 20. Changelog

### 1.3.0 — 2026-12-02

- Reconciled the execution target to support both paper trading and live Kite
  broker execution through a shared decision, risk and order-intent path;
  paper remains the default and live remains disabled until separately
  authorized after implementation and operational acceptance.
- Replaced the fixed-interval decision target with an event-driven low-latency
  hot path. The 15-second cadence is supervisory/slow-cycle only; 30-second
  snapshots are refresh/fallback, not the fast-path market-event source.
- Required the decision runtime to combine incremental live market state with
  the latest immutable, validated Gold context without synchronous Medallion
  queries or analytics rebuilds.
- Required warmup readiness by instrument, analytics family and timeframe,
  with restart reconstruction from durable Bronze/Silver. Warmup READY does
  not grant strategy eligibility or execution authorization.
- Required shared paper/live order intents, explicit session authorization,
  idempotent broker submission, partial-fill lifecycle, margin/risk controls,
  broker reconciliation, kill-switch handling and latency instrumentation.
- Added `docs/LOW_LATENCY_DECISION_AND_DUAL_EXECUTION_ARCHITECTURE.md` as the
  target design and acceptance sequence. No numeric latency SLO is claimed
  until measured; no live execution is enabled by this amendment.

### 1.2.0 — 2026-11-30

- Set the target persistence topology to three primary DuckDB databases:
  `medallion.duckdb`, `decisions.duckdb`, and `paper_orders.duckdb`.
- Removed `market_data.duckdb` from the target architecture; retained it
  only as a transitional store until the approved migration and consumer
  cutover are accepted.
- Defined a durable capture-intake handoff and one Medallion store owner to
  preserve single-writer DuckDB semantics while feeding live observations
  directly into Bronze.
- Defined Bronze, Silver and Gold as governed schemas in the Medallion
  database, with continuous Gold publication and point-in-time decision
  context.
- Made evidence evaluation independent from strategy-specific policy
  resolution; added explicit hard-gate, soft-score, confirmation,
  contradiction, observation, veto and risk-sizing roles.
- Required the decision loop and dashboard to consume the same published
  feature/regime/evidence context.
- Recorded OP-01–03 and QK-01–03 as implemented code-level P0 baseline;
  operational acceptance, migration and Quack activation remain separate.
- Set RD-01–RD-04 as the next approved P1 implementation tranche, followed
  by MD-01–MD-03, PT-01, TF-01 and EV-01 in sequential order.
- Preserved paper-only execution and all existing eligibility restrictions.


### 1.1.1 — 2026-11-24

- Clarified process-local ownership rather than a global one-connection-per-process cap.
- Preserved single-user, multi-terminal execution and explicit dataset writer ownership.
- Clarified native DuckDB file locks versus immutable snapshots and validated Quack access.
- Required server-side authorization and actual runner/concurrency validation before service cutover.
- No change to paper-only permissions, strategy/regime authority, or Quack's validation requirement.

### 1.1.0 — 2026-11-22

- Clarified realized-volatility contract.
- Added mandatory VRP entry-validation requirement for iron condors.
- Clarified that RV supports price-action classification but is not a regime axis.
- Clarified multi-timeframe trend as strategy-specific evidence.
- Added versioned `multi_timeframe_timing_v1` iron-condor timing filter.
- Made multi-timeframe trend observation-only by default.
- Removed implicit multi-timeframe feature-gate rejection as the default behavior.
- Added canonical price-action states.
- Marked Stage 0 complete and Stage 1 in progress.

### 1.0.0 — 2026-11-22

- Initial charter.
- Locked paper-only safety, NIFTY-only scope, regime contract, evidence governance, store ownership, Medallion architecture, candle policy, dashboard choice, and implementation stages.

- Provider-neutral reference Silver assessments are implemented in
  `data_platform.reference_data_silver`. The caller must supply a
  dataset-specific, versioned `ReferenceDataNormalizer`; the platform validates
  one-to-one source lineage, canonical bounded accepted payloads, explicit
  quarantine dispositions, effective-time bounds, immutable audit and
  invalidation-first supersession. Exact replay revalidates the pinned Bronze
  batch and recomputes the exact normalizer version. This is not a universal
  reference schema, source-authority decision, Gold publication, or research/
  decision eligibility assertion. Vendor and source authority remain open.

## P0 implementation baseline and acceptance boundary

The code-level implementation baseline for OP-01–03, QK-01–03 and VR-01 is
tracked in [`docs/P0_IMPLEMENTATION_CLOSURE.md`](P0_IMPLEMENTATION_CLOSURE.md).
That document distinguishes implementation from operational acceptance.
The target architecture in version 1.2.0 removes `market_data.duckdb` and
consolidates governed analytical ownership into `medallion.duckdb`; existing
store migration, native evidence consolidation, direct-capture handoff,
continuous Gold publication and simultaneous production-entrypoint validation
remain separate acceptance work. No operational acceptance, production
cutover or live-trading authority is implied by the implementation status.

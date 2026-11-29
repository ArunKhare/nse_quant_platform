# P1 Architecture Implementation Plan

**Status:** In progress  
**Branch:** `feat/medallion-feature-store`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` v1.2.0, approved P1 priority matrix, and migration contracts  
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

- [ ] Focused heartbeat tests pass on the target Windows environment.
- [ ] Ruff and mypy pass for changed source/tests.
- [ ] Full test suite passes.
- [ ] Opt-in real-Redis test validates status and TTL.
- [ ] Capture and paper-loop operation continue normally with Redis absent,
      unavailable or disconnected.
- [ ] Distinct process/run keys expire and terminal states are observable.

### 5.3 RD-02 through RD-04 — controlled discovery and implementation

The current P1 plan records these as pending inspection; it does not yet
provide independent, approved requirement-level acceptance text for each ID.
Do not infer features from the existence of the Redis heartbeat.

Before implementing each ID:

1. Inspect Redis settings, dependency groups, connection lifecycle and all
   Redis call sites.
2. Inspect key namespaces, payload schemas, TTLs and current cache use.
3. Inspect failure/reconnect behavior and whether any call can block a
   capture or decision path.
4. Map the findings to the approved RD-02/RD-03/RD-04 requirement wording.
5. Define one bounded change and explicit tests for that requirement.
6. Keep the service optional and non-authoritative unless a separate approved
   architecture amendment says otherwise.

No Redis Streams, pub/sub, distributed locks, cache-as-source-of-truth or
writer coordination may be added by inference.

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
  the shared versioned resampler.
- Live and historical/rebuild paths must use the same contract.
- Partial bars, session boundaries, missing bars and warm-up must be explicit.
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
- Move paper-loop consumers to published Gold context.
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

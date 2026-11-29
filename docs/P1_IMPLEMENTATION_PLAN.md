# P1 Architecture Implementation Plan

**Status:** In progress  
**Branch:** `feat/medallion-feature-store`  
**Authority:** User-approved P1 priority matrix, implementation charter, and operational ownership contract  
**Prerequisite:** P0 code-level implementation QA confirmed on 2026-11-29; P0 data migration and live operational acceptance remain deferred.

## 1. Scope

The P1 workstream contains the following approved items:

| ID | Workstream | Scope boundary |
|---|---|---|
| RD-01–RD-04 | Redis | Optional Redis operational infrastructure. Redis is telemetry/cache infrastructure only and must never become authoritative for market data, decisions, orders, positions, risk, or eligibility. |
| MD-01–MD-03 | Medallion | Governed Bronze/Silver/Gold capture, transformation, publication and retrieval. Medallion work must not block the live operational decision path. |
| PT-01 | Data-root portability | Consistent `TRADING_DATA_ROOT` resolution across operational stores, market-state artifacts, Medallion stores, scripts and subprocesses. |
| TF-01 | Candle policy | One canonical provider-captured 1-minute source; higher intraday intervals are derived using the approved completed-bar resampler. |
| EV-01 | Evidence-path safety | Evidence and research outputs must use governed, isolated destinations and must not collide with operational databases, source evidence or existing artifacts. |

The IDs are retained as the approved priority labels. Their detailed acceptance criteria must be reconciled with the existing module contracts before each implementation; this plan does not invent new authority or silently widen their scope.

## 2. Implementation sequence

Work proceeds in one sequential tranche at a time:

1. **RD-01:** complete process-heartbeat lifecycle coverage for the operational capture and paper-loop processes.
2. RD-02–RD-04: inspect current Redis configuration, key namespace/TTL, failure/reconnect semantics and any cache use before selecting the next exact change.
3. MD-01–MD-03: complete the governed Medallion gaps in dependency order, preserving source pins, immutable Bronze, validated Silver, versioned Gold and publication/retrieval boundaries.
4. PT-01: audit all path consumers and subprocess inheritance before changing root resolution.
5. TF-01: enforce the canonical 1m source and derived interval policy at all acquisition/build boundaries.
6. EV-01: audit evidence writers and path construction, then add collision prevention and regression coverage.

No parallel implementation. Every tranche includes focused tests and documentation updates before proceeding.

## 3. RD-01 — process heartbeat lifecycle

### Contract

- `kite_stream` and `paper_loop` may publish expiring process-liveness records when `REDIS_URL` is configured.
- The heartbeat is observational telemetry, not a lease, lock, leader-election mechanism, health proof, or authorization token.
- Redis remains optional. Missing configuration, connection failure, timeout, or publish failure must not block or stop market capture or paper decision processing.
- A heartbeat identifies role, run, process owner, host/PID, status and update time; TTL bounds stale liveness records.
- A process must close its Redis client on shutdown. A process must not share a Redis client across fork boundaries.
- Replay mode does not publish a production paper-loop heartbeat.

### Current implementation

- `RedisProcessHeartbeat` provides a role/run-scoped key, owner identity, UTC update timestamp, TTL, process-ownership check and explicit close.
- `scripts/run_paper_loop.py` already publishes `starting`, `running`, and terminal status when Redis is configured; telemetry failures are fail-open.
- `kite_stream` now publishes the same lifecycle for role `kite_stream`, with a 90-second TTL and one-second refresh cadence. Startup, publish and shutdown failures are isolated from capture.
- Focused unit coverage verifies Kite heartbeat startup, lifecycle publication, optional startup failure, and disconnection behavior.

### Acceptance

- [ ] Focused Redis heartbeat tests pass in the target Windows environment.
- [ ] Ruff and mypy pass for changed source/tests.
- [ ] Full test suite passes.
- [ ] Optional real-Redis integration test passes when an explicitly configured Redis service is available.
- [ ] With Redis unavailable, both processes continue their normal work and no trading/market-data behavior changes.
- [ ] With Redis available, distinct role/run heartbeat records expire and terminal statuses are observable.

Passing synthetic tests does not establish Redis service availability or operational deployment acceptance.

## 4. Cross-cutting invariants

- The six primary databases retain their independent ownership: market data, decisions, paper orders, Bronze, Silver and Gold.
- Specialized native IV30 evidence stores remain governed by their own contracts and are not reclassified as primary operational stores.
- `kite_stream` remains the sole writer of `market_data.duckdb`; `paper_loop` remains owner of decisions and paper-order writes.
- Redis is never used to coordinate DuckDB writer ownership or to replace process locks.
- Bronze → Silver → Gold processing remains independent of the live market-data capture and decision loop.
- The canonical options regime remains the four-component IV state × term structure × skew × price action taxonomy.
- The canonical candle source remains provider-captured 1m bars; 15m/60m are derived from completed 1m bars.
- Missing, stale, incomplete or invalid data remains unavailable/fail-closed; no synthetic values or legacy fallbacks.
- Paper-only execution remains enforced; no P1 item authorizes live broker execution.

## 5. Deferred work

P0 operational database migration, historical/native evidence migration or backfill, live-data acceptance, simultaneous production-entrypoint acceptance, restart/recovery acceptance and Quack activation remain separate activities. P1 implementation does not implicitly complete or waive those gates.

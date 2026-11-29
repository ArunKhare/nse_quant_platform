# P0 implementation closure — code baseline

> **Target-architecture clarification — charter v1.2.0 (2026-11-30):**
> OP-01 records the completed code-level implementation of three independent
> operational stores in the transitional architecture. It is not a permanent
> requirement to retain `market_data.duckdb`. The target topology is
> `medallion.duckdb`, `decisions.duckdb` and `paper_orders.duckdb`;
> the market-data store is retired only after the separate migration and
> consumer-acceptance gates pass. This clarification does not reopen or
> invalidate the completed OP/QK code baseline.


**Status:** P0 implementation baseline QA confirmed by user on 2026-11-29. Production/operational acceptance is explicitly deferred.
**Branch:** `feat/medallion-feature-store`
**Scope:** OP-01–03, QK-01–03, and VR-01 from the controlling priority matrix.
**Authority:** This document records implementation scope and acceptance boundaries. It does not grant production cutover or live-trading authority.

## 1. Completion rule

P0 implementation and P0 operational acceptance are separate gates.

This tranche closes the code-level implementation baseline: ownership boundaries, fail-closed consumers, exact evidence pins, regression coverage, and documentation. It does **not** declare the platform operationally accepted. Any acceptance step requiring operational database migration, historical-data migration/backfill, or live market-data capture is deferred to a later, separately planned activity.

## 2. P0 implementation matrix

| ID | Requirement | Code-level implementation baseline | Remaining acceptance |
|---|---|---|---|
| OP-01 | Three independent operational databases | Named `market_data.duckdb`, `decisions.duckdb`, and `paper_orders.duckdb` paths/factories and role-scoped schemas | Migrate existing operational data and verify each resulting store's schema, row counts, provenance and ownership |
| OP-02 | Single-writer process ownership | `kite_stream` owns market-data writes; `paper_loop` owns decisions and paper orders; process locks and split-store DecisionLoop boundaries prevent duplicate writers | Run actual entry points concurrently against the migrated data root; prove capture progress and paper-loop consumption |
| OP-03 | Immutable market-state handoff | Versioned immutable JSON snapshots, atomic latest pointer, bounded Parquet history manifest, validated read-only snapshot facade and shared consumer boundary | Validate live freshness, partial capture, missing/stale snapshots, writer failure, restart and cleanup with real data |
| QK-01 | Optional Quack publication | Quack publisher is attached to the Kite-owned market-data connection and publishes the exact market-state payload | Enable only for a controlled operational acceptance run after prerequisites are met |
| QK-02 | Authenticated Quack consumption | Paper consumer uses an authenticated client session, exact snapshot identity comparison, and fails closed on authorization, freshness, service or identity errors; no local-file fallback in Quack-enabled mode | Exercise the actual two production entry points on each supported OS |
| QK-03 | Quack authorization and lifecycle | Allowlisted service slot, server-side read authorization, process/thread ownership, bounded resources, explicit service shutdown and opt-in multi-process tests | Windows/Linux operational acceptance; Quack remains disabled by default until then |
| VR-01 | Native 30-calendar-day constant-maturity IV for VRP | Exact-pinned native Black-76 `internal_cm` evidence is replayed from Bronze/Silver; underlying, tenor, expiry bracket, causal clocks, provenance and 300-second freshness are checked. Near-expiry ATM IV is diagnostic only. Missing pins or any replay/contract failure leave the VRP gate closed. | Migrate/prepare native Bronze/Silver data, provision reviewed pins, and verify sustained live capture plus paper-loop replay under real operating conditions |

## 3. Non-negotiable runtime invariants

- Exactly three operational DuckDB stores; no fourth operational database and no compatibility duplication across stores.
- One designated writer per mutable database. A read-only flag does not bypass a live writer's native file lock.
- `kite_stream` is the sole operational market-data writer. `paper_loop` must not authenticate to Kite or capture/write market data.
- The paper loop consumes a validated immutable market-state snapshot or the optional validated Quack service. Quack errors do not trigger fallback when Quack is enabled.
- Capture completeness is not decision eligibility. Published capture payloads retain `decision_eligibility_asserted=false`.
- Native IV30 is accepted only from exact-pinned, replay-validated `internal_cm` evidence. No India VIX, near-expiry ATM IV, EOD proxy or latest-row discovery fallback is permitted.
- Positive VRP and every other mandatory risk/eligibility gate remain required. No gate weakening is part of this tranche.
- Paper-only execution remains in force. This work does not authorize live broker orders.

## 4. Explicitly deferred: operational acceptance

The following are intentionally **not** part of this implementation closure:

1. Migration of existing operational DuckDB data into the three role-owned stores.
2. Historical/native IV30 Bronze and Silver data migration, reconstruction or backfill.
3. Live Kite capture to build/refresh the required native IV30 evidence and market-state history.
4. Simultaneous operation of the actual `kite_stream` and `run_paper_loop.py` entry points against the migrated data root.
5. End-to-end operational checks for writer progress, paper-cycle continuity, stale/missing/partial data, process crash, restart, and cleanup.
6. Quack activation or operational adoption. It remains disabled by default.
7. Any production cutover or live-trading authorization.

The operational market-data migration contract is now documented in [docs/MARKET_DATA_MIGRATION_PLAN.md](MARKET_DATA_MIGRATION_PLAN.md). It specifies provider-observation-only migration, preservation of captured live-stream RV, exclusion of legacy features/regime labels, feature/regime rebuild, reconciliation, backup, rollback, and separate operational acceptance. The broader three-store and native IV30 migration activities remain subject to their respective contracts. These activities must not be inferred from unit, integration, replay, or synthetic multi-process tests.

## 5. QA and sign-off

The implementation baseline has focused regression coverage and prior user-confirmed QA for several constituent changes, as recorded in `docs/OPERATIONAL_STORE_OWNERSHIP.md`. The user confirmed the combined P0 implementation QA passed on 2026-11-29. This records code-level QA only; it does not satisfy operational acceptance. Subsequent reader-ownership hardening is tracked separately in `docs/OPERATIONAL_STORE_OWNERSHIP.md` and requires its own QA. The repository quality gates used were:

```powershell
uv run ruff check .
uv run mypy src scripts tests
uv run pytest -q
```

A passing code QA run records implementation validation only. Operational acceptance remains deferred until the migration/live-data work in Section 4 is completed and separately signed off.

## 6. Authority

The clean operational market-data migration policy is detailed in `docs/MARKET_DATA_MIGRATION_PLAN.md`. It supplements, and does not weaken, the charter or store-ownership contract.

This closure does not supersede the implementation charter, store-ownership contract, or native IV30 evidence contract. If implementation and these documents diverge, stop and reconcile the contracts before proceeding.

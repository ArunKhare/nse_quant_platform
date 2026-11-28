# Operational DuckDB Store Ownership

**Status:** Implementation inventory — schema cutover not yet complete  
**Applies to:** `docs/IMPLEMENTATION_CHARTER.md`, Section 5  
**Inspected branch:** `feat/medallion-feature-store`  
**Implementation baseline HEAD:** `3320e36b284ea8504984456287f6a4085d0a7e63`

## 1. Purpose

This document records the table-level ownership boundary required by the implementation charter. It distinguishes the intended target ownership from the current implementation. It is an inventory and migration contract, not evidence that the three databases have already been separated.

Required operational files:

- `data/operational/market_data.duckdb`
- `data/operational/decisions.duckdb`
- `data/operational/paper_orders.duckdb`

The legacy monolithic `storage.db_path` is transitional and is not a fourth operational store.

## 2. Intended table ownership

The following mapping is the target ownership derived from the current table definitions and repository responsibilities.

### 2.1 Market-data store — `market_data.duckdb`

| Table | Responsibility | Ownership rationale |
|---|---|---|
| `option_stream` | Raw/normalized option quote observations | Written by the market-data capture process |
| `option_chain_snapshots` | Chain snapshot completeness and expiry summary | Written with option-chain capture |
| `underlying_iv_observations` | Underlying/expiry IV observations | Market observations sourced from captured chains |
| `spot_candles` | Canonical 1m and provider daily candles | Market-data source series |
| `spot_features` | Latest operational spot feature snapshot | Refreshed by capture/feature-refresh owner |
| `feature_snapshots` | Option/market feature snapshots | Market observation/features consumed by decisions |
| `market_regimes` | Existing market-regime observations | Market context; legacy status does not change store ownership |
| `daily_iv_regime` | Existing daily IV regime observations | Market context; must not replace canonical options regime |
| `regime_policies` | Existing regime policy records | Current runtime persists these beside market regimes; revisit if policies become governed Gold artifacts |
| `daily_rv_observations` | Daily realized-volatility observations used by the VRP path | Existing runtime reads/writes these through the market-data store; future Medallion migration may supersede this operational cache |

### 2.2 Decision store — `decisions.duckdb`

| Table | Responsibility | Ownership rationale |
|---|---|---|
| `decisions` | Decision-cycle and system-event records | Written by the decision process |
| `gate_results` | Gate outcomes and reasons | Decision audit |
| `risk_decisions` | Independent risk-engine outcomes | Decision/risk audit |
| `decision_evidence` | Per-cycle evidence-plugin records | Decision evidence |
| `evidence_snapshots` | Evidence snapshots associated with a run | Decision evidence |

### 2.3 Paper-orders store — `paper_orders.duckdb`

| Table | Responsibility | Ownership rationale |
|---|---|---|
| `orders` | Paper order lifecycle | Paper execution state |
| `strategy_positions` | Strategy-level paper positions | Paper portfolio state |
| `positions` | Leg-level paper positions | Paper portfolio state |
| `exit_events` | Position exit evaluations/events | Paper lifecycle audit |
| `post_trade_reviews` | Closed-position review records | Paper lifecycle/review |

### 2.4 Not yet assigned to an operational store

The following tables exist in the current monolithic schema but do not yet have a demonstrated requirement to live in one of the three operational stores:

- `market_events`, `llm_enrichment`, `llm_enrichment_event_links`, `event_impact_evidence`, `event_reactions`: event/context pipeline data; assign to Medallion storage or a dedicated service only after inspecting active consumers and write paths. Until that owner is implemented, event evidence plugins must report the source as unavailable/incomplete when `market_events` is absent; absence must never be represented as a complete zero-event result.

Do not copy these tables into all three databases as a compatibility measure. Their ownership must be decided from active producers, consumers, retention requirements, and the Medallion contract.

## 3. Current implementation facts

At the inspected HEAD:

1. `store_factory.py` exposes `open_market_data_store`, `open_decisions_store`, `open_paper_orders_store`, and `open_operational_store`.
2. Each factory returns `DuckDBStore` with an explicit `StoreSchemaRole`.
3. Writable operational stores now initialize role-scoped DDL: market data, decisions, or paper orders. The generic `DuckDBStore()` constructor retains the monolithic legacy schema for unmigrated callers.
4. `DecisionRepository` writes `decisions`, `gate_results`, and `risk_decisions`.
5. `PositionRepository` writes `strategy_positions`, `positions`, `exit_events`, and `post_trade_reviews`.
6. `kite_stream.py` now opens `open_market_data_store()` and is the designated writer for the target market-data store.
7. `scripts/run_paper_loop.py` currently constructs one `DuckDBStore()`, passes it to `DecisionLoop`, and performs market-data capture from that process.
8. `DecisionLoop` supports separately injected `decisions_store` and `paper_orders_store`; decision/gate/evidence records route to the decisions store, and order/position repositories route to the paper-orders store. Split-store mode now requires an explicit chain-snapshot provider and disables both fetched-option-stream and feature-snapshot writes from the paper-loop process. Legacy single-store mode retains its compatibility writes.
9. `kite_stream.py` now aggregates completed WebSocket ticks into canonical 1m spot candles, refreshes `spot_features`, and supports explicit provider warm-up for configured canonical intervals (`1m` and `day`). The aggregator discards the first partial minute after startup, ignores out-of-order ticks, derives per-minute volume from Kite's cumulative `volume_traded` counter, and drops unconfirmed bars across gaps or session breaks.
11. `kite_stream.py` publishes immutable `market_state_v1` JSON versions under the configured data root, with an atomically replaced `latest.json` pointer. The payload includes option-chain snapshots, option feature snapshots, latest spot tick/features, source provenance, and chain/spot/feature completeness. Its `complete` flag means capture-observation completeness only; `decision_eligibility_asserted` remains false.
12. The paper loop still uses the legacy monolithic store and still captures market data. It does not yet consume `market_state_v1`; Stage C is therefore partial and Stage D must not begin until the snapshot contract is extended to supply all required point-in-time history and the reader/replay tests pass.

## 4. Required migration sequence

The following sequence is binding for this cutover. Do not parallelize or skip stages.

### Stage A — Schema ownership and contract tests

- Introduce an explicit store-role/schema-role contract.
- Extract schema creation by role without changing table definitions or data semantics.
- Ensure read-only opens never attempt schema mutation.
- Add tests proving each writable role creates only its assigned tables.
- Add tests proving a role cannot silently initialize another role's schema.
- Keep the legacy monolithic store path available only for explicitly identified legacy callers during migration; do not silently redirect it to any operational database.

### Stage B — Repository and service dependency separation

- [x] `DecisionLoop` accepts distinct market-data, decisions, and paper-orders dependencies (legacy single-store fallback retained).
- [x] Require an explicit chain-snapshot provider in split-store mode and disable paper-loop writes to `option_stream` and `feature_snapshots`.
- [x] Bind `DecisionRepository` to the decisions role.
- [x] Bind `PositionRepository`, `RiskEngine` portfolio reads, and paper-order persistence to the paper-orders role.
- [ ] Inspect and migrate every remaining `DuckDBStore()` construction and direct SQL/table consumer.
- [ ] Route every market-data service and evidence plugin to the market-data role.
- Do not assume a repository is isolated merely because its class has a narrow name.

### Stage C — Capture owner cutover

- [x] Migrate `kite_stream` to the role-scoped market-data store as its designated writer.
- [x] Keep option stream, chain snapshots, and their associated option feature snapshots under this owner.
- [x] Aggregate completed WebSocket ticks into canonical 1m spot candles and refresh `spot_features` under this owner.
- [x] Support explicit provider warm-up for the configured canonical `1m` and `day` intervals.
- [x] Publish immutable `market_state_v1` capture-observation snapshots under the configured data root with an atomic latest pointer.
- [ ] Extend the snapshot with all bounded point-in-time history required by the decision loop and enabled evidence plugins.
- [ ] Implement and validate the snapshot reader and replay path before cutover.
- [ ] Remove market-data capture and writes from the paper-loop process only after publication and replay tests pass.

### Stage D — Paper-loop cutover

- Give the paper loop its own decisions and paper-orders stores.
- Replace direct reads of the live market-data DuckDB file with a validated immutable market-state snapshot contract or validated storage-service interface.
- Preserve completeness, provenance, freshness, expiry, quote, and decision-eligibility checks.
- Preserve replay mode using isolated replay/test inputs.
- Preserve all risk, kill-switch, audit, and paper-only controls.

### Stage E — Operational acceptance

- Test simultaneous capture and paper-loop operation in separate processes.
- Prove the capture writer progresses while the paper loop consumes published snapshots.
- Prove dashboard/research access does not open a mutable writer-owned file.
- Validate restart, stale/missing snapshot, partial capture, writer failure, and cleanup behavior.
- Validate Quack only through actual application entry points on Windows and Linux if/when enabled; a synthetic probe is insufficient.

## 5. Non-negotiable safeguards

- One writer per DuckDB file.
- No independent process directly opens a live writer-owned DuckDB file.
- Do not create a fourth operational DuckDB database.
- Do not route generic `DuckDBStore()` to `decisions.duckdb`; its current methods/schema include market-data tables.
- Do not duplicate tables across all stores to keep old callers working.
- Do not remove legacy tables or feature/regime paths until active consumers and replacement acceptance tests are identified.
- Do not enable VIX capture or other optional services as part of schema separation.
- Preserve UTC storage, configured data roots, atomic publication, paper-only execution, and `decision_eligibility_asserted=false`.

## 6. Completion definition

Role-scoped schema initialization and the initial `DecisionLoop` multi-store dependency seam are implemented. The `kite_stream` capture-owner migration and versioned capture-observation publisher are now implemented, but the paper loop still uses the legacy store and does not consume the published snapshot. New capture/publication tests are committed but have not yet been executed in the repository environment. Operational-store separation is **not** complete until Stages B–E have been implemented and their critical-path tests and operational acceptance evidence have passed.

# Operational DuckDB Store Ownership

> **Architecture transition — charter v1.2.0 (2026-11-30):** This document
> remains the authoritative inventory of the implemented OP-01–03
> transitional operational-store ownership and its current readers/writers.
> Its three-store mapping (`market_data.duckdb`, `decisions.duckdb`,
> `paper_orders.duckdb`) is not the final database topology. The target is
> `medallion.duckdb`, `decisions.duckdb` and `paper_orders.duckdb`.
> `market_data.duckdb` is a migration source/compatibility store only and
> must not receive new target responsibilities. Its source observations and
> approved captured-RV evidence migrate under
> `docs/MARKET_DATA_MIGRATION_PLAN.md`; consumers move to published Gold
> context before retirement. OP-01–03 remain completed code-level baseline
> requirements; migration and operational acceptance remain separate gates.


**Status:** Stage D runtime cutover implemented; live option-stream Bronze/Silver/Gold handoff implemented; Quack market-state integration QA accepted by user on 2026-11-29; legacy `core.loop.py` / `run_platform.py` compatibility entry points quarantined 2026-12-04; Stage E operational acceptance pending  
**Applies to:** `docs/IMPLEMENTATION_CHARTER.md`, Section 5  
**Inspected branch:** `feat/medallion-feature-store`  
**Initial ownership-inventory baseline HEAD:** `3320e36b284ea8504984456287f6a4085d0a7e63`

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
| `market_regimes` | Target operational canonical options-regime observations only | Rebuilt from current approved inputs/classifier; legacy daily/context labels are excluded from the clean target migration |
| `daily_iv_regime` | No legacy daily-IV regime labels in the clean target | Historical legacy labels are excluded; any required current regime state must be produced by the canonical four-component options-regime implementation |
| `regime_policies` | Current operational policy state only where explicitly approved by the policy contract | Legacy derived policy rows are not migrated as current state; governed/versioned policy artifacts retain their separate publication contract |
| `daily_rv_observations` | Approved captured RV observations and/or explicitly versioned current operational RV outputs | Preserve the live-stream RV observations that cannot otherwise be reconstructed; retain units, window, as-of/capture clocks and provenance. Do not import legacy RV calculations as current outputs without source and formula validation |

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

## Live capture and unified Medallion writer acceptance

The Kite capture role uses the persistent OS lock at `data/kite_stream.lock`.
The Medallion store owner uses the OS lock at
`data/medallion/.locks/medallion-store-owner.lock`. Lock-file existence is not
ownership; the kernel lock is authoritative. Redis heartbeats are supplementary
telemetry and must not be treated as a substitute for the OS lock.

Run the read-only inventory after both processes have started:

    uv run python scripts/inspect/inspect_market_data_writer_ownership.py

The report probes both locks without creating or modifying lock files and inventories
persistent DuckDB files under the Medallion root, excluding the unified DB and
session-local journal audit DBs. PASS requires both governed locks to be held, the
unified DB to exist and no unexpected persistent sidecar DB files.

This is not a general process or open-file-handle enumerator. A PASS does not prove
that no arbitrary process outside the governed roles can open a database. Investigate
unexpected legacy writers and sidecar paths separately; do not infer inactivity from
a stale lock-file PID or from Redis heartbeat state alone.

## 3. Current implementation facts

At the inspected HEAD:

1. `store_factory.py` exposes `open_market_data_store`, `open_decisions_store`, `open_paper_orders_store`, and `open_operational_store`.
2. Each factory returns `DuckDBStore` with an explicit `StoreSchemaRole`.
3. Writable operational stores now initialize role-scoped DDL: market data, decisions, or paper orders. The generic `DuckDBStore()` constructor retains the monolithic legacy schema for unmigrated callers.
4. `DecisionRepository` writes `decisions`, `gate_results`, and `risk_decisions`.
5. `PositionRepository` writes `strategy_positions`, `positions`, `exit_events`, and `post_trade_reviews`.
6. `kite_stream.py` now opens `open_market_data_store()` and is the designated writer for the target market-data store.
7. Live mode in `scripts/run_paper_loop.py` consumes the validated immutable market-state snapshot facade and owns only `decisions.duckdb` plus `paper_orders.duckdb`; it does not authenticate to Kite, capture chains, write spot candles, or open the live market-data database. Its isolated replay mode uses a temporary copy of a caller-supplied quiescent market-data database.
8. `DecisionLoop` supports separately injected `decisions_store` and `paper_orders_store`; decision/gate/evidence records route to the decisions store, and order/position repositories route to the paper-orders store. Split-store mode now requires an explicit chain-snapshot provider and disables both fetched-option-stream and feature-snapshot writes from the paper-loop process. Legacy single-store mode retains its compatibility writes.
9. `kite_stream.py` now aggregates completed WebSocket ticks into canonical 1m spot candles, refreshes `spot_features`, and supports explicit provider warm-up for configured canonical intervals (`1m` and `day`). The aggregator discards the first partial minute after startup, ignores out-of-order ticks, derives per-minute volume from Kite's cumulative `volume_traded` counter, and drops unconfirmed bars across gaps or session breaks.
10. `kite_stream.py` publishes immutable `market_state_v1` JSON versions under the configured data root, with an atomically replaced `latest.json` pointer. The payload includes option-chain snapshots, option feature snapshots, latest spot tick/features, source provenance, capture completeness, and a reference to a separate `market_state_history_v1` manifest. Its `complete` flag means capture-observation completeness only; `decision_eligibility_asserted` remains false.
11. `market_state_history.py` publishes immutable Parquet artifacts for bounded 1m/day candles, option-IV history, the latest prior option batch and feature row, underlying-IV observations, daily RV, spot features, daily regimes, and regime policies. Monthly partitions are content-fingerprinted and reused when unchanged; each file and the manifest are SHA-256 pinned. The history manifest records source watermarks, cutoffs, coverage counts, sufficiency indicators, provenance, and the shared resampler version.
12. `snapshot_market_data_store.py` validates the exact manifest referenced by the JSON snapshot, verifies artifact paths/hashes/row counts/schemas/freshness and point-in-time cutoffs, then exposes an in-memory DuckDB read facade over Parquet. It does not open the live `market_data.duckdb` file and does not create another operational database.
13. `FeatureAvailabilityChecker` now obtains exact option-IV observation/day counts from the snapshot manifest when using the snapshot facade. Its 15m/60m counts derive from canonical 1m candles through the shared resampler.
14. `MarketStructurePlugin` now consumes provider daily candles for its daily timeframe; the current IST date is excluded. Intraday timeframes remain derived from canonical 1m candles.
15. Daily RV observations have no point-in-time creation timestamp. The history publisher therefore excludes the current IST trade date from the daily-RV artifact and IV/RV alignment counts; this is deliberately conservative.
16. `scripts/build_daily_rv.py` and `scripts/build_daily_market_regimes.py` still construct legacy `DuckDBStore()` instances. The history publisher reads only the role-scoped market-data DB, so daily RV and daily-regime datasets may be empty until their producers are moved to an approved Medallion/Gold publication path. No fallback to the legacy monolithic DB is permitted.
17. The regime-policy write path is not yet wired to the role-scoped operational store or a Gold publisher; its snapshot dataset may also be empty. The decision loop must preserve default profile semantics and fail closed where policy availability is required.
18. Daily India VIX remains a separate external input, but `india_vix_recording.py` is not yet wired into the operational launcher/publication path and the configured capture remains disabled. It is not included in this history bundle; option IV must not be substituted for India VIX.
19. The bounded-history replay test exercises feature/evidence construction and a full DecisionLoop.run_once() pass against the live market-data store and SnapshotMarketDataStore, using one explicit decision as-of timestamp. DecisionLoop and SpotFeatureGate accept an optional timezone-aware as_of for deterministic point-in-time evaluation; omitted as_of preserves live wall-clock behavior. The user confirmed the targeted and full QA/test run passed, including replay result and persisted gate/decision parity.
24. `scripts/run_paper_loop.py` has now been migrated for live-paper mode: it opens only the immutable published market-state snapshot facade plus the decisions and paper-orders stores; it no longer authenticates to Kite, captures option chains, writes spot candles, or opens the live market-data DuckDB file. Each loop iteration checks the latest published snapshot freshness, refreshes the immutable facade only when the snapshot identity changes, and validates the current chain payload before evaluation. Snapshot errors produce a non-trading unavailable status and an audit event. The old `--replay-file` mode is retained using a caller-supplied quiescent market-data DB copied into an isolated temporary directory plus separate temporary decision/order stores; it does not write to the supplied source or operational paths. The source DB must not be open by a writer during the copy. The new adapter, refresh, and launcher changes have not yet received local QA confirmation. Stage D implementation is present but not accepted until targeted and full quality gates pass.
20. The canonical resampler now lives in `market_data/candle_resampler.py` as `utc_1m_bar_end_wall_clock_bucket_v2`. It normalizes timestamps to UTC and treats persisted 1m candles as completed `[ts, ts + 1 minute)` bars. Live `refresh_latest_spot_feature`, offline `SpotFeatureBuilder`, `FeatureAvailabilityChecker`, and `MarketStructurePlugin` use this shared implementation. `research/candle_resampler.py` is only a compatibility re-export. The 1m feature formulas in the live refresh and offline builder are not yet fully reconciled; this tranche aligns higher-timeframe features only.
21. `market_state_history_v1` is an operational capture-history bundle, not a Gold decision artifact. The existing `legacy_market_gold_bundle.py` and `legacy_market_publication.py` paths are explicitly `RESEARCH_ONLY` and do not assert decision eligibility. They cannot be used as substitutes for a published, point-in-time Gold artifact in the live decision path.
22. `PublishedMarketStateProvider` reconstructs the exact multi-expiry current chain from a validated capture-observation payload. It checks artifact scope, decision-eligibility flag, component completeness, source timestamp, underlying, expiry identity and duplicate instrument tokens; it has no provider/network or database fallback. Its focused tests have been added but require local execution.
23. `SnapshotMarketDataStore.refresh_from_snapshot()` opens and validates a candidate immutable generation before swapping the in-memory DuckDB connection held by the long-lived DecisionLoop dependencies. It rejects symbol/token identity changes and leaves the previous generation intact if validation fails. Its atomic-refresh regression test was added with the Stage D launcher cutover; local Stage D validation was confirmed by the user on 2026-11-28.
25. The optional Quack market-state transport is now wired behind `quack.enabled`: `kite_stream` publishes the exact versioned `market_state_v1` payload to an allowlisted service slot, explicitly stops the service before closing its owner connection, and `run_paper_loop.py` reads it through an authenticated, process/thread-owned client session. The reader also validates the local immutable snapshot pointer and requires the Quack `snapshot_id`/`published_at` to match it; Quack errors or identity mismatches fail closed without falling back to the local payload. Quack remains disabled by default, requires the optional `quack` extra and shared `QUACK__TOKEN`, and is not accepted for operational use until real integration tests pass on supported Windows and Linux environments.
26. `kite_stream` now acquires an OS-released `kite_stream` process lock before Kite authentication or opening `market_data.duckdb`; the existing paper-loop lock continues to serialize the decisions/paper-orders writer process. A subprocess regression test proves a second market-data writer is rejected and that the lock can be reacquired after release. Cross-process capture/paper-loop progress and crash/recovery acceptance remain separate Stage E requirements.
27. The iron-condor VRP gate now receives its native Black-76 IV30 provider from `run_paper_loop.py` when `native_iv30.observation_id` and `native_iv30.expected_sha256` are both configured. `NativeIV30StoreOwner` opens the dedicated Bronze and Silver databases read-only for each exact-pin replay; it does not initialize missing stores or discover a latest recording. With no pin pair the provider remains absent and the VRP gate stays fail-closed. Pin rotation requires updating both values together and restarting the paper loop; the 300-second source-freshness contract remains enforced by `resolve_replayed_internal_iv30`.
28. `market_state_consumer.py` now owns the paper consumer's immutable-file read and optional exact-identity Quack validation. Both startup and each live paper-loop iteration call this boundary; the spawned cross-process publication test also calls it before validating the payload through `PublishedMarketStateProvider`. The boundary propagates Quack freshness, authorization, service, and identity errors without falling back to the local file payload. This is shared consumer-path coverage, not yet simultaneous execution of the `kite_stream` and `run_paper_loop.py` production entry points.

29. The shared `market_state_consumer.py` boundary and cross-process test were locally QA-confirmed by the user on 2026-11-29. The test exercises the same file/optional-Quack consumer boundary called by the paper-loop startup and live iteration paths; it does not claim the full production entrypoints were launched together.
30. The research-panel read-isolation change (`scripts/build_research_panel.py` using `open_market_data_store(read_only=True)`) and its focused store-ownership regression test were locally QA-confirmed by the user on 2026-11-29. This confirms that reader only; remaining reporting/research scripts still require source-to-store ownership audit.
## 3.1 Stage C point-in-time read-dependency inventory

Inspected against the current DecisionLoop, enabled evidence-plugin construction, store query methods, and active config/settings.yaml. This inventory is the source contract for bounded history publication; it does not authorize a paper-loop cutover.

| Dataset | Current consumer and query semantics | Required published history |
|---|---|---|
| Current option chain | DecisionLoop consumes the current ChainSnapshot; OptionPositioningPlugin summarizes it; InstitutionalRegimePlugin derives current skew and term inputs | Exact current capture batch, all configured expiries/quotes, shared source timestamp and completeness metadata. Already present in market_state_v1 JSON |
| option_stream | latest_iv_history uses the latest configured 250 distinct timestamps; FeatureAvailabilityChecker counts distinct IV-bearing timestamps against 252; OptionPositioningPlugin needs the latest prior full expiry snapshot | Publish a compact 250-row per-timestamp AVG(iv) history for latest_iv_history, exact inclusive/exclusive 252-count and IV-day scalars for availability, and only the latest prior full quote batch for OptionPositioningPlugin. The current batch remains in market_state_v1 JSON |
| underlying_iv_observations | InstitutionalRegimePlugin uses up to 250 atm_average_live observations per expiry; term structure selects the latest as-of observation for the near and deferred expiries; availability aligns IV dates with daily RV dates | Preserve the latest 250 eligible observations per expiry and enough dated observations to reproduce the 30-day IV/RV availability count. Every query remains bounded by the decision as-of |
| feature_snapshots | OptionPositioningPlugin joins the previous option-stream batch to its expiry-specific ATM IV and expected move | Latest prior feature row for the active expiry, with matching run_id and ts; current feature row remains in the JSON/current batch |
| spot_candles — 1m | Multi-timeframe, technical-indicator, volume-flow and market-structure plugins all read 1m and derive 15m/60m buckets; HAR-RV reads 1m OHLC open/close for complete sessions | Up to 210,000 rows over the HAR-RV 550-calendar-day source window, also satisfying the 6,000-row enabled-plugin lookback. Preserve full OHLCV and exact timestamps |
| spot_candles — day | Institutional price-action classifier reads up to 300 completed daily bars; VRP trailing close-to-close diagnostic reads 21 closes | Latest 300 completed provider daily bars, excluding the current IST date where required |
| spot_features | SpotFeatureService.latest and the spot feature gate consume the latest feature row; source timestamp and refresh timestamp have distinct meanings | Latest feature row plus source timestamp, refresh timestamp and provenance |
| market_regimes | DecisionLoop reads the latest legacy_daily_v0 regime as daily trend/volatility context; optional MarketContextPlugin reads latest as-of rows per configured index | Publish only prior completed IST daily rows, preserving vocabulary and source timestamp. This remains context only, never a canonical options-regime substitute. The legacy builder still writes to the monolithic store, so the operational dataset may be empty |
| regime_policies | DecisionLoop resolves the active canonical policy or latest stale policy as of the decision date | Preserve the exact policy row selected by existing lookup semantics, including test dates, status, vocabulary, allowlist, metrics and risk limits. The operational/Gold publisher is not yet wired, so this dataset may be empty |
| daily_rv_observations | FeatureAvailabilityChecker counts dates aligned with IV observations; scripts/build_daily_rv.py writes a separate minute-to-minute daily RV series | Retain prior-date rows only; exclude the current IST date because the table has no as-of timestamp. The builder still writes through legacy DuckDBStore(), so the operational dataset may be empty. This series is not the HAR-RV gate estimator |
| market_events | EventRiskPlugin is enabled but explicitly returns unavailable when this table is absent | Do not fabricate an empty/complete event set. Keep the plugin unavailable until a governed event-data owner and publication contract are approved |

### Source-level mismatches to resolve before snapshot-reader acceptance

1. **Resolved in the current tranche:** FeatureAvailabilityChecker now counts completed 15m and 60m buckets from canonical 1m rows using the shared resampler. It no longer requires separately stored/provider-acquired 15m or 60m candles.
2. **Resolved in the current tranche:** MarketStructurePlugin now reads provider-fetched day candles for its daily timeframe, applies an exclusive current-IST-date cutoff, and continues to derive intraday timeframes from 1m.
3. **Versioned:** candle_resampler.py exposes CANDLE_RESAMPLER_VERSION = utc_1m_bar_end_wall_clock_bucket_v2. It uses UTC wall-clock buckets and treats a 1m candle as available only after its bar end; it is not NSE-session anchored. Any future session-anchored correction requires a separate algorithm version and resampler/evidence regression tests before adoption.
4. **Resolved for point-in-time feature construction:** latest_iv_history and latest_spot_closes accept an explicit as_of; DecisionLoop and the capture feature builder pass the chain-batch timestamp. SnapshotMarketDataStore rejects reads beyond its manifest watermark, and 1m closes are restricted to bars whose end is no later than as_of. The facade cannot read the live market-data database.
5. **Coverage is now recorded; decision sufficiency remains gate-owned:** the manifest records the requested 550-calendar-day window, available source row count, published row count, truncation status, and first/last published bar. The HAR-RV estimator still determines whether complete sessions and calibration history are sufficient; missing history must continue to fail closed at the VRP gate.
6. The legacy daily_rv_observations series built by scripts/build_daily_rv.py uses minute-to-minute close returns. It is used by the IV/RV availability counter and must not be substituted for the separately versioned HAR-RV estimator (5-minute intraday variance plus overnight return).
7. Daily India VIX capture is not yet operationally published. It remains a distinct source from option-chain IV; include it in a later history version only after the capture owner, PIT cutoff, freshness policy, and active consumer are wired and tested.

### Bounded snapshot publication requirements

- [x] Publish data as immutable, versioned Parquet artifacts referenced by a versioned manifest; advance the history latest pointer atomically after artifact writes, hashes, and schema metadata are complete.
- [x] Keep datasets independently versioned by source/watermark; content-fingerprinted monthly partitions are reused when unchanged.
- [x] Manifest each dataset's schema/version, row count, source watermark, inclusive/exclusive cutoff, coverage start/end, publication completeness, provenance and content hash; record history sufficiency separately.
- [x] Validate manifest/artifact paths beneath the configured root, traversal/symlink escape, missing files, SHA-256 mismatch, schema mismatch, row counts, future rows and stale source watermarks.
- [x] Implement a read-only in-memory DuckDB query facade over the immutable Parquet set. It does not open market_data.duckdb or create a fourth operational database; it opens only the exact manifest referenced by the snapshot and has no stale-manifest fallback.
- Preserve the existing current-capture contract: complete means capture-observation completeness only and decision_eligibility_asserted remains false. The DecisionLoop's own feature, evidence, VRP, regime, risk and paper-only controls remain authoritative.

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
- [x] Extend the capture snapshot with a versioned history-manifest reference and publish bounded point-in-time history for the inspected DecisionLoop/evidence-plugin dependencies.
- [x] Implement the immutable Parquet reader facade and manifest/artifact integrity validation.
- [x] Execute and accept full DecisionLoop.run_once() replay equivalence, including feature availability, feature gate, evidence, VRP, regime/strategy eligibility, and persisted gate/decision outcomes, using a frozen decision as-of timestamp. User confirmed targeted and full QA/test pass.
- [ ] Remove market-data capture and writes from the paper-loop process only after publication and replay tests pass.

### Stage D — Paper-loop cutover

- [x] Give the paper loop its own decisions and paper-orders stores.
- [x] Replace direct reads of the live market-data DuckDB file with the validated immutable market-state snapshot contract.
- [x] Preserve capture completeness, provenance, freshness, expiry, quote, and decision-eligibility checks through the published-snapshot adapter and reader.
- [x] Preserve `--replay-file` mode using isolated temporary market-data, decisions, and paper-orders stores.
- [x] Retain risk, kill-switch, audit, and paper-only controls.
- [x] Run the published-snapshot adapter, facade-refresh, and launcher regression tests locally, then run all quality gates. User confirmed all tests passed on 2026-11-28; Stage D local validation is accepted.

### Dashboard and research read isolation

- `scripts/run_dashboard.py` serves `nse_quant.ui.dash_app`, which reads the published live-status JSON artifact and does not open an operational DuckDB file.
- `scripts/build_research_panel.py` now opens the named `market_data.duckdb` through `open_market_data_store(read_only=True)` rather than opening the legacy monolithic default database. Its ownership regression test verifies the read-only factory call and connection cleanup.
- Continue auditing standalone reporting/research scripts that construct `DuckDBStore()` directly. A `read_only=True` flag alone is insufficient if the constructor resolves the legacy monolithic path; readers must select the correct named store or a governed immutable artifact.

### Optional Quack deployment contract

Quack is disabled by default and is not a trading-eligibility dependency. To exercise the optional market-state transport:

1. Install the adapter with `uv sync --extra quack` (or `pip install -e ".[quack]"`).
2. Set the same private token in both process environments as `QUACK__TOKEN`; generate it with `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
3. Set `quack.enabled: true` in the active settings file only after the Windows/Linux integration acceptance has passed.
4. Start `kite_stream` before `run_paper_loop.py`. Kite owns the Quack service and the market-data database; the paper loop owns its separate decisions and paper-orders databases.
5. The paper loop compares the Quack snapshot identity with the validated local immutable snapshot pointer. Service failure, stale data, authorization rejection, or identity mismatch produces an unavailable market-state result; there is no local-file fallback in Quack-enabled mode.

Do not enable Quack merely because the extension installs or the synthetic capability probe passes. The optional real integration suite remains an acceptance gate on each supported OS.

### Stage E — Operational acceptance

- [x] Add the optional market-state Quack publisher to the Kite capture entry point, preserving the immutable file/Parquet publication as the local lineage and history contract.
- [x] Add the authenticated Quack market-state reader to the paper-loop entry point; compare the exact Quack snapshot identity with the validated local pointer and fail closed on service failure or mismatch.
- [x] Keep Quack disabled by default and move its extension into the optional `quack` installation extra; require a shared URL-safe token when enabled.
- [x] Add an opt-in real multi-process integration test for the exact `market_state_snapshot` service used by `kite_stream` and `run_paper_loop.py`. It verifies advancing writer publications, three concurrent spawned readers, rejection of unauthorized slot reads/writes, wrong-token rejection, continued authorized reads, and explicit service shutdown.
- [x] Add a spawned-process acceptance test for immutable file publication: a separate reader validates advancing snapshots through `PublishedMarketStateProvider`, and a restarted writer advances the pointer after stale capture is rejected.
- [x] User confirmed the immutable market-state publication cross-process/restart test and QA passed on 2026-11-29.
- [x] User confirmed the market-state Quack integration test and QA passed on 2026-11-29.
- [x] User confirmed shared paper snapshot consumer boundary and cross-process adapter QA passed on 2026-11-29.

Focused command (PowerShell):

```powershell
$env:NSE_RUN_QUACK_INTEGRATION = "1"
uv run --extra quack pytest tests/market_data/test_quack_snapshot_integration.py -q -k market_state_service
```

Focused command (Linux):

```bash
NSE_RUN_QUACK_INTEGRATION=1 uv run --extra quack pytest tests/market_data/test_quack_snapshot_integration.py -q -k market_state_service
```

File-publication process/restart test (PowerShell or Linux):

```bash
uv run pytest tests/market_data/test_market_state_process_integration.py -q
```

The test uses spawned processes and temporary in-memory DuckDB instances only; it never opens operational databases or enables trading. Passing on one OS does not satisfy the other OS acceptance requirement.

- [x] Harden the optional Quack snapshot boundary with process/thread ownership,
      bounded service resources, exact server-side read authorization, and
      explicit reader-session lifecycle.
- [x] Add opt-in real multi-process Quack integration coverage for concurrent
      reader progress, unauthorized SQL/token rejection, and service cleanup.
- [x] Add an isolated Quack read adapter for exact `gold_decision_bundle@1`
      receipts, with canonical hash/lineage validation and one-query authorization.
- [x] Add focused receipt, slot-publication, and reader-revalidation tests plus
      an opt-in real Quack integration test for the Gold query allowlist.
- [ ] Run the new Gold Quack module and real integration tests on the local
      Windows environment and a supported Linux environment before consumer wiring.
- [ ] Execute the real Quack integration suite on supported Windows and Linux
      environments before any runner is migrated to the service.
- Test simultaneous capture and paper-loop operation in separate processes. The file-publication process test now exercises the production `PublishedMarketStateProvider` adapter and stale-writer rejection/recovery; it remains supporting boundary coverage and does not replace simultaneous execution through both production entry points.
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

Role-scoped schema initialization, the `DecisionLoop` multi-store dependency seam, the `kite_stream` capture owner, bounded Parquet history publication, and the read-only snapshot facade are implemented. Full DecisionLoop replay equivalence has been confirmed passing by the user. The published-snapshot chain adapter, atomic snapshot-facade refresh seam, and live paper-loop launcher cutover are implemented. User confirmed the Stage D focused tests and full local test run passed on 2026-11-28; Stage D local validation is accepted. Operational-store separation is **not** complete until Stage E cross-process operational acceptance has passed.


## 7. Live option-stream Medallion ownership

The operational and analytical paths are now connected without merging their
writer responsibilities.

| Process | Store | Access | Responsibility |
|---|---|---|---|
| `kite_stream` | `market_data.duckdb` | Sole writer | Current option stream, chain summaries, option features, spot capture and market-state publication |
| `kite_stream` | `option_stream_bronze.duckdb` | Short-lived append writer | Immutable `live_provider` option-stream snapshots; one append per expiry per 30-second capture sample |
| `kite_stream` | `native_iv30/option_chain_bronze.duckdb` | Short-lived append writer | Native per-expiry option-chain snapshots with raw quote marks and source clocks for exact-pinned IV30 evidence |
| `run_option_stream_medallion.py` | `option_stream_bronze.duckdb` | Bounded read-only access | Copies exact Bronze payloads and pins; closes Bronze before Silver writes |
| `run_option_stream_medallion.py` | `option_stream_silver.duckdb` | Sole writer | Audited `option-stream-silver@2` revisions and attempt records |
| `run_option_stream_medallion.py` | `option_stream_gold.duckdb` | Sole writer | Audited, versioned `option_chain_features@1` builds |
| `paper_loop` | `decisions.duckdb`, `paper_orders.duckdb` | Sole writer | Decisions, evidence, paper orders and lifecycle |

Configured roots resolve to:

- `medallion.bronze.root_path/option_stream/option_stream_bronze.duckdb`
- `medallion.silver.root_path/option_stream/option_stream_silver.duckdb`
- `medallion.gold.root_path/option_stream/option_stream_gold.duckdb`

The Bronze file is not held open by `kite_stream` for its process lifetime.
Each capture opens, appends and closes it. The Silver/Gold worker reads at most
100 unbuilt snapshots per poll into memory, closes Bronze, then writes Silver
and Gold. It never opens `market_data.duckdb`, authenticates to Kite, or writes
to the operational plane. A transient Bronze file-lock collision is retried.

The enriched option-stream Bronze payload is assembled directly from the
in-memory, timestamped snapshot batch through
`build_live_option_stream_capture_rows`; its Bronze append no longer reads
`option_stream` back from `market_data.duckdb`.

An opt-in `kite_stream --capture-only` mode now bypasses
`open_market_data_store` entirely. It keeps the process lock under the
configured Medallion data root, captures decoded WebSocket ticks and native
option-chain snapshots to the durable intake journal, captures provider 1m
candles through the historical-candle journal, and appends enriched/native
option-chain observations through their existing Medallion Bronze owners.
It does not write operational spot candles/features, enriched option rows,
chain summaries or feature snapshots, and it does not publish the legacy
market-state history/JSON/Quack path. The mode fails closed unless Medallion
and Bronze are enabled. Its optional status artifact remains
`data/market_data/latest_stream.json`; this is a JSON status file, not a
DuckDB store.

The existing store-backed mode remains available only as the default when
`--capture-only` is omitted, for transitional compatibility while consumer
acceptance is completed. The new capture-only mode has focused store-isolation
unit coverage, but the real Kite production-entrypoint/no-database test and
target-Windows QA are still pending. Do not treat this opt-in as approval to
retire `market_data.duckdb`, remove legacy readers, or cut over consumers.

The market-state JSON records the latest option-stream and native option-chain
Bronze receipts/status as observational lineage. The enriched option-stream
artifact preserves the exact operational rows, including IV/Greeks. The
native per-expiry artifact uses the native option-chain codec and preserves
raw quote marks/source clocks for the exact-pinned IV30 path. Neither receipt
claims Silver/Gold completion or decision eligibility. Bronze failure is
reported and the pending sample is retried without blocking operational
snapshot publication. The paper loop does not wait for the option-stream
Medallion worker.

The Gold feature set remains analytical, with
`decision_eligibility_asserted=false`. It is not yet a published,
point-in-time decision-ready Gold bundle and is not consumed by the paper-loop
hot path. That requires a separate Gold publication contract, freshness
policy, and consumer/replay acceptance. Local focused and full QA for this
tranche remain pending user execution.


## 3.2 Reporting and research reader migration

The research-panel reader migration is user-QA-confirmed (see item 30 above). A follow-on market-data reader tranche now routes the following scripts through `open_market_data_store(read_only=True)` rather than the legacy default `DuckDBStore(read_only=True)`:

- `scripts/export_replay.py` — reads `option_stream` through `ReplayExporter`.
- `scripts/export_daily_rv.py` — reads `daily_rv_observations`.
- `scripts/check_iv_capture.py` — checks `option_stream` IV observations.

Focused store-ownership regression coverage is in `tests/scripts/test_market_data_reader_store_ownership.py`. The user confirmed focused and full QA/test passed on 2026-11-29; this tranche is accepted. It does not resolve the remaining reader audit: decision and paper-order reporting must open their respective named stores, and all other legacy read-only callers must be classified by the tables they consume before migration.


## 3.3 Decision and regime-policy report readers

The following reporting readers now use their explicit read-only owners:

- `scripts/decision_report.py` uses `open_decisions_store(read_only=True)` for gate, decision, and risk analytics.
- `scripts/export_active_policy.py` uses `open_market_data_store(read_only=True)` for the operational regime-policy table.

Focused regression tests are in `tests/scripts/test_operational_report_store_ownership.py`. This tranche is implemented; local QA is pending.

The remaining mixed-store/reporting work is intentionally not covered by a blind replacement:
- `scripts/loop_status.py` reads market features/regimes, decisions/risk decisions, and paper-order lifecycle tables; it needs three separately owned read-only connections.
- `scripts/regime_coverage_report.py` now opens the decisions, market-data, and paper-orders stores independently. It resolves point-in-time regime attribution in timestamp order and joins proposals to positions and reviews by exact identifiers in memory; it does not issue cross-store SQL. Focused regression coverage verifies store routing, exact joins, review selection, and cleanup.
- `scripts/evaluate_regime_policy.py` currently opens a legacy DuckDB connection that is unused in the script, while `evaluate_regime_policy()` itself reads the legacy monolithic path and joins decision evidence to paper positions/reviews. Removing the unused handle alone would not migrate the underlying data dependency; a separate multi-store research-read design is required.


## 3.6 Clean operational market-data migration contract

The target market-data database is to be populated from provider-captured source observations plus the specifically approved live-stream RV observations. Legacy calculated features, feature snapshots, daily regime labels, partial regime labels, and derived market-state caches are not migrated as current outputs. Current features and the canonical four-component options regimes are rebuilt from eligible source observations using the approved implementations.

The detailed, staged migration contract—including source/field classification, captured-RV handling, exclusion rules, rebuild dependencies, reconciliation, backup, rollback, cutover, and separate operational acceptance—is maintained in [docs/MARKET_DATA_MIGRATION_PLAN.md](MARKET_DATA_MIGRATION_PLAN.md).

This supersedes any interpretation of the earlier inventory rows as approval to carry legacy regime labels or derived feature values into the clean target. The table names above describe target responsibilities, not permission to migrate every row currently found under those names.

The current `regime_coverage_report.py` implementation reads legacy daily `market_regimes`. That source is contextual legacy data, not the canonical options-regime dataset. The report must not be treated as canonical regime coverage or decision evidence until its source is redesigned around the approved canonical regime artifact and its point-in-time lineage. No fallback to legacy labels is permitted.


## 3.7 P1 Redis process telemetry

`RedisProcessHeartbeat` is optional, role/run-scoped process-liveness telemetry. `paper_loop` already publishes lifecycle status when `REDIS_URL` is configured. The P1 RD-01 tranche now adds the same optional lifecycle to `kite_stream`: `starting`, periodic `running`, and terminal `stopped`/`failed` status with a 90-second TTL.

Redis connection or publish failure is fail-open: the affected heartbeat is closed/dropped and market capture continues. Redis is not a writer lock, lease, leader-election mechanism, health proof, market-data source, decision store, order store, or eligibility authority. No trading or capture behavior may depend on Redis availability.

Focused tests cover Kite heartbeat lifecycle and telemetry failure handling. Local QA is pending user execution. See [`docs/P1_IMPLEMENTATION_PLAN.md`](P1_IMPLEMENTATION_PLAN.md) for RD-01 acceptance and the remaining P1 sequence.

## 8. P0 implementation closure and deferred acceptance

The code-level P0 baseline for operational store ownership (OP-01–03), optional
Quack transport and authorization (QK-01–03), and exact-pinned native IV30 VRP
input (VR-01) is consolidated in
[`docs/P0_IMPLEMENTATION_CLOSURE.md`](P0_IMPLEMENTATION_CLOSURE.md).

This is an implementation-status statement, not operational acceptance.
Existing database migration, historical/native evidence migration or backfill,
live market-data capture, and simultaneous execution of the actual
`kite_stream` and `run_paper_loop.py` entry points are deferred to a separate
acceptance activity. Quack remains disabled by default. No production cutover
or live-trading authorization is implied.

The user confirmed the combined P0 implementation QA passed on 2026-11-29.
This confirms code-level implementation QA only; database migration, live-data
acceptance, and simultaneous production-entrypoint validation remain deferred.
Prior user-confirmed QA for constituent Quack, snapshot-consumer,
process/restart, and reader migrations remains recorded above; it must not be
interpreted as completion of the deferred live operational acceptance.

## 3.4 Loop-status multi-store reader

`scripts/loop_status.py` now opens three independent named read-only
connections and routes every query to its table owner:

- `spot_features`, `market_regimes` → `open_market_data_store(read_only=True)`.
- `decisions`, `risk_decisions` → `open_decisions_store(read_only=True)`.
- `orders`, `positions`, `exit_events` → `open_paper_orders_store(read_only=True)`.

The report does not use cross-database SQL, a legacy monolithic connection, or
exception-driven table probing. It closes every successfully opened store in a
`finally` block, including when a later open or query fails. Regression tests
verify read-only factory selection, SQL routing, and cleanup on query failure.

**Status:** Implemented; local focused and full QA pending user execution.
This migration does not validate migrated database contents or live operational
concurrency; those remain deferred under the P0 acceptance boundary.


## 3.5 Point-in-time regime coverage report

`scripts/regime_coverage_report.py` now uses three independent read-only
connections:

- Decisions: decision timestamps, types, and payloads.
- Market data: legacy daily regime observations for the requested symbol.
- Paper orders: strategy positions and post-trade reviews.

The report attributes each decision to the latest regime observation whose
timestamp is less than or equal to the decision timestamp. It then resolves
`proposal_id → strategy_position_id → post_trade_reviews` using exact keys;
the previous prefix-LIKE review lookup and invalid review timestamp ordering
are removed. The latest review is selected by its actual `ts` column. No
cross-store SQL, legacy monolithic connection, or fallback is used. All opened
stores are closed through nested cleanup.

Focused regression coverage is in
`tests/scripts/test_regime_coverage_report.py`.

**Status:** Implemented; local focused and full QA pending user execution.


## 3.8 Legacy compatibility runner quarantine — 2026-12-04

The legacy `src/nse_quant/core/loop.py` and `scripts/run_platform.py`
entry points are now fail-closed quarantine stubs. They no longer import or
construct the monolithic `DuckDBStore`, instantiate the legacy `DecisionLoop`,
authenticate to Kite, start a dashboard thread or write operational state.
Calling either entry point raises a clear error directing operators to the
supported split-process commands:

- Paper loop: `uv run python scripts/run_paper_loop.py`
- Dashboard: `uv run python scripts/run_dashboard.py`

Regression coverage is in
`tests/scripts/test_legacy_compatibility_entrypoints.py`. This is an
entry-point quarantine only. It does not prove that no other module, script,
service, dashboard/report reader or capture process opens the legacy store.
Do not retire `market_data.duckdb` or the monolithic store based on this
change; continue the complete reader/writer inventory and migration,
reconciliation, backup/restore and operational acceptance gates.


## 3.9 Opt-in capture-only Kite path

The `--capture-only` option is an intermediate dependency-separation seam,
not yet the default production mode. It intentionally leaves the transitional
store-backed path available for rollback while the capture journal, Bronze
receipts, provider candle coverage and all downstream consumers are validated.
The focused regression proves that the capture-only store factory helper
returns without opening the operational database; it does not substitute for
a spawned production-entrypoint test that runs the actual Kite stream against
an absent `market_data.duckdb`.

Capture-only warm-up currently journals provider 1m candles only. Daily candle
acquisition remains on the governed provider ingestion path and is not
silently written to the legacy store by this mode. The capture-only path does
not synthesize daily candles or claim spot-feature/market-state publication.


### 3.9.1 Provider 1m polling session guard

The Kite provider 1m polling loop now uses the configured
`trading_calendar` (including configured holidays and special sessions).
It requests only completed candles whose polling window is bounded by the
active NSE session. A short close grace equal to the configured polling
cadence allows collection of the final completed session candle without
continuing to poll outside the session.

Status distinguishes `IDLE_OUTSIDE_SESSION`,
`IDLE_WAITING_FOR_COMPLETED_CANDLE`, `EMPTY_PROVIDER_RESPONSE`, and
`NO_COMPLETED_CANDLES`; provider errors remain `DEGRADED`, and journal
submission errors remain `FAILED`. Empty provider responses are therefore
observable rather than being reported as an apparently healthy `RUNNING`
capture. No candles are synthesized, and the path remains observational with
`decision_eligibility_asserted=false`.

Regression coverage exercises regular-session bounds, pre-open behavior,
weekends, configured holidays, special sessions, close grace, and empty
provider-response classification. Local Windows QA and the real provider
entry-point acceptance run remain pending.

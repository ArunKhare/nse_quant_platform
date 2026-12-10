# Legacy analytics retirement audit

**Audit date:** 2026-12-10  
**Inspected branch:** `feat/medallion-feature-store`  
**Inspected head:** `78880f8fa39e8f464d51e07b4071b7488cc918cf`  
**Disposition:** Dependency audit and staged retirement manifest. No production code or source data is deleted by this audit.

## 1. Retirement rule

The target analytical path is provider observations and explicitly approved option-stream-time RV capture lineage in Bronze, canonical validated observations in Silver, and versioned calculations in Gold. Legacy calculated features, indicators, IV/VRP outputs, regimes, and bundles are not migration inputs or target analytical truth.

Preserve source files, source databases, immutable snapshots, capture journals, event/envelope identities, source clocks, audit records and rollback evidence until their own acceptance gates are complete. An adapter that imports a derived legacy value is not made safe merely because it writes to Bronze.

The retirement scope does not include legacy operational decision/order/position/evidence records. Those have a separate operational migration and retention boundary.

## 2. Confirmed active transitional dependencies — do not delete yet

| Path | Observed dependency | Disposition |
|---|---|---|
| `src/nse_quant/market_data/kite_stream.py` | Still writes option-stream rows through the operational store; still publishes immutable market-state snapshots/history; also captures option-stream Bronze and native source observations. | Retain until capture handoff and RV-source lineage are cut over and reconciled. Remove only the obsolete derived-row write after producer/consumer migration. |
| `scripts/run_paper_loop.py` | Imports `DuckDBStore`; has a legacy store path for replay. | Retain until replay and paper-loop storage responsibilities are separated and tested. |
| `src/nse_quant/persistence/store_factory.py` | Constructs `DuckDBStore` for role-specific stores. | Retain; this is currently a shared persistence factory, not just a legacy monolith wrapper. |
| `src/nse_quant/data_platform/medallion_capture_consumer.py` | Imports the legacy option-stream Silver builder in its bounded compatibility migration path; processes historical/live enriched Bronze and captured-RV snapshot imports. | Retain until option-stream migration/reconciliation and captured-RV import acceptance are complete. |
| `scripts/run_option_stream_medallion.py` | Standalone sidecar Silver/Gold worker. | Retain only for rollback/diagnostics until unified-owner parity and backup/restore acceptance; do not run concurrently with the unified owner. |
| `src/nse_quant/market_data/market_state_publication.py`, `market_state_history.py`, `market_state_consumer.py` | Immutable market-state snapshots, history manifests and consumer handoff; snapshots also contain the candidate captured-RV lineage. | Retain until the RV source import and every operational snapshot consumer have moved. |

The legacy paper-loop entrypoints `src/nse_quant/core/loop.py` and `scripts/run_platform.py` are quarantined fail-closed stubs. Keep the stubs until callers and external runbooks have been migrated; do not restore the old runner.

## 3. Candidate removal manifest — legacy-derived analytics

These modules implement calculations or research publication over retained legacy data. They are not the native Medallion builders. Their removal must be paired with removal of their legacy-only tests and documentation references, after a repository-wide import/call-site scan confirms there are no hidden entrypoints.

### 3.1 Legacy price-geometry Gold and publication chain

| Production path | Paired test path | Proposed action |
|---|---|---|
| `src/nse_quant/data_platform/legacy_market_gold.py` | `tests/data_platform/test_legacy_market_gold_native.py` | Delete legacy derived Gold codec and test. |
| `src/nse_quant/data_platform/legacy_market_gold_features.py` | `tests/data_platform/test_legacy_market_gold_features.py` | Delete legacy price-geometry kernel and test. |
| `src/nse_quant/data_platform/legacy_market_gold_store.py` | `tests/data_platform/test_legacy_market_gold_native.py` | Delete legacy derived Gold persistence. |
| `src/nse_quant/data_platform/legacy_market_gold_bundle.py` | No dedicated bundle test found in the inspected test tree. | Delete obsolete multi-family legacy Gold bundle. |
| `src/nse_quant/data_platform/legacy_market_publication.py` | No dedicated publication test found in the inspected test tree. | Delete legacy research publication adapter. |
| `src/nse_quant/data_platform/legacy_market_publication_admission.py` | No dedicated admission test found in the inspected test tree. | Delete legacy research admission adapter. |
| `src/nse_quant/data_platform/legacy_candle_returns.py` | `tests/data_platform/test_legacy_candle_returns.py` | Delete legacy adjacent-candle feature kernel and test. |
| `src/nse_quant/data_platform/legacy_candle_returns_store.py` | No dedicated store test found in the inspected test tree. | Delete legacy return-build persistence. |
| `src/nse_quant/data_platform/legacy_return_windows.py` | `tests/data_platform/test_legacy_return_windows.py` | Delete legacy fixed-elapsed return-window kernel and test. |
| `src/nse_quant/data_platform/legacy_return_window_store.py` | No dedicated store test found in the inspected test tree. | Delete legacy return-window persistence. |
| `src/nse_quant/data_platform/legacy_window_bundle.py` | No dedicated bundle test found in the inspected test tree. | Delete legacy return-window bundle. |
| `src/nse_quant/data_platform/legacy_window_publication.py` | No dedicated publication test found in the inspected test tree. | Delete legacy return-window publication. |
| `src/nse_quant/data_platform/legacy_window_admission.py` | No dedicated admission test found in the inspected test tree. | Delete legacy return-window admission. |
| `src/nse_quant/data_platform/legacy_spot_candles_gold.py` | `tests/data_platform/test_legacy_spot_candles_gold.py` | Delete legacy spot-candle Gold projection and test. |

**Observed broken dependency:** `legacy_market_gold_bundle.py` imports `legacy_spot_features_gold` and `legacy_market_regimes_gold`, but neither module exists in the inspected branch tree. Its import chain also feeds `legacy_market_publication.py`, which is imported by the legacy return-store/publication chain. This is strong evidence that the old bundle/publication path is not a viable target runtime. It is not, by itself, proof that no external script imports the module.

### 3.2 Legacy-derived RV and underlying-IV preservation packages

These source tables contain already-calculated legacy RV/IV values. They are not the approved capture-time RV observations and are not provider-native raw measurements. They must not be imported into the target as native RV or IV.

| Production paths proposed for retirement | Paired tests proposed for retirement |
|---|---|
| `src/nse_quant/data_platform/legacy_daily_rv.py` | `tests/data_platform/test_legacy_daily_rv_bronze_native.py` |
| `src/nse_quant/data_platform/legacy_daily_rv_bronze.py` | `tests/data_platform/test_legacy_daily_rv_gold.py` |
| `src/nse_quant/data_platform/legacy_daily_rv_silver_store.py` | `tests/data_platform/test_legacy_daily_rv_observations_bronze.py` |
| `src/nse_quant/data_platform/legacy_daily_rv_gold.py` | `tests/data_platform/test_legacy_daily_rv_observations_silver.py` |
| `src/nse_quant/data_platform/legacy_daily_rv_observations.py` | `tests/data_platform/test_legacy_daily_rv_silver_native.py` |
| `src/nse_quant/data_platform/legacy_daily_rv_observations_bronze.py` | `tests/data_platform/test_legacy_silver_spot_candles_daily_rv.py` — inspect and split first; retain its provider-candle assertions. |
| `src/nse_quant/data_platform/legacy_daily_rv_observations_silver.py` | |
| `src/nse_quant/data_platform/legacy_daily_rv_observations_silver_store.py` | |
| `src/nse_quant/data_platform/legacy_underlying_iv.py` | `tests/data_platform/test_legacy_underlying_iv_gold.py` |
| `src/nse_quant/data_platform/legacy_underlying_iv_bronze.py` | `tests/data_platform/test_legacy_underlying_iv_migration.py` |
| `src/nse_quant/data_platform/legacy_underlying_iv_silver_store.py` | `tests/data_platform/test_legacy_underlying_iv_observations_bronze.py` |
| `src/nse_quant/data_platform/legacy_underlying_iv_gold.py` | `tests/data_platform/test_legacy_underlying_iv_observations_silver.py` |
| `src/nse_quant/data_platform/legacy_underlying_iv_observations.py` | |
| `src/nse_quant/data_platform/legacy_underlying_iv_observations_bronze.py` | |
| `src/nse_quant/data_platform/legacy_underlying_iv_observations_silver.py` | |

Also review `src/nse_quant/data_platform/legacy_spot_features.py`: it serializes retained calculated spot features and has no matching native feature contract. It is a deletion candidate only after the call-site scan confirms it is not used by a retained audit or migration reader.

**Data-retention rule:** deleting these adapters/tests does not delete or mutate the legacy database tables or files. Inventory should record these source families as explicitly excluded/non-migrated, rather than treating them as required target Bronze families. The 492 replay-verified market-state RV values remain a separate approved capture-time source lineage; the eight absent values remain absent.

## 4. Preserve source and operational evidence

The following source-preservation and operational-history areas are not in the derived-analytics deletion set:

- Provider source capture/preservation: `legacy_market_snapshot.py`, `legacy_market_partitions.py`, `legacy_market_partitions_store.py`, `legacy_market_silver.py`, `legacy_market_silver_store.py`, `legacy_market_partition_silver.py`, `legacy_market_partition_silver_store.py`, `legacy_spot_candles.py`, `legacy_spot_candles_bronze.py`, `legacy_spot_candles_silver.py`, and `legacy_spot_candles_silver_store.py`. These need a separate field-level check to ensure only provider observations are retained.
- Native option-chain capture and its exact Bronze/Silver lineage.
- Capture journal, immutable market-state snapshots/history, and captured-RV import/reconciliation.
- Operational records: legacy decisions, orders, positions, risk decisions, gate results, evidence snapshots, event impact evidence, market events and post-trade reviews. These are historical operational evidence, not derived feature outputs.
- `legacy_silver_common.py` while any retained source-preservation adapter still imports it.
- Quarantined compatibility entrypoint stubs until external callers/runbooks are retired.

## 5. Documentation and inventory changes required with the deletion tranche

1. Update `docs/MD02_COMPLETION_TRANCHE.md`: legacy daily-RV and underlying-IV SQL snapshots are explicit exclusions, not target Bronze migration families. Keep their inventory disposition as `EXCLUDED_LEGACY_DERIVED_OUTPUT`.
2. Update `scripts/migration/inventory_medallion_sources.py` and its tests so these families can be recorded as excluded without making the required target migration scope depend on them.
3. Update `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`, `docs/MARKET_DATA_MIGRATION_PLAN.md`, `docs/NATIVE_ANALYTICS_CONSOLIDATION.md` and `docs/ROADMAP.md` to remove references that imply legacy-derived features/IV/RV are migration inputs or target Gold outputs.
4. Keep the captured-RV import contract and its exact source lineage; do not confuse it with daily-RV table snapshots.
5. Retain immutable source files and reports. No automatic deletion of source databases, sidecars, manifests, journals, Parquet files or runtime logs.

## 6. Required pre-delete checks

The repository connector's code-search endpoint did not return indexed code matches during this inspection. The following must be run against the exact checkout before applying the deletion manifest:

```powershell
# Confirm branch/head and enumerate all direct imports/call sites.
git rev-parse HEAD
git grep -n -E "legacy_market_gold|legacy_market_publication|legacy_candle_returns|legacy_return_window|legacy_spot_candles_gold|legacy_daily_rv|legacy_underlying_iv|legacy_spot_features"

# Inspect all packaging/entrypoint references and docs.
git grep -n -E "Legacy_inspect_data_coverage|legacy_market_gold_bundle|legacy_window_bundle|daily_rv_bronze|underlying_iv_observations_bronze" -- pyproject.toml config docs scripts src tests

# Then remove the approved files and paired legacy-only tests in one bounded PR.
uv run ruff check .
uv run mypy
uv run pytest -q
git diff --check
```

Do not delete a candidate if the grep reveals a retained migration, external CLI, audit, or test dependency. Split mixed tests instead of removing provider-candle coverage with legacy-derived RV assertions.

## 7. Acceptance boundary

This audit authorizes planning and review of the listed code retirement only. It does not authorize deleting legacy source data, retiring Kite capture/market-state handoff, removing the Medallion compatibility importer, cutting over operational writers, enabling decision eligibility, or live execution.

The first safe deletion tranche is the legacy-derived Gold/return-window/publication chain after the exact-checkout call-site scan. The legacy daily-RV and underlying-IV preservation packages should be removed from target migration scope only after the inventory disposition and documentation changes are implemented together.

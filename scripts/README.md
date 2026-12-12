# NSE Quant Scripts

Operational and research scripts for the NSE Quant Decision Platform.

All commands assume you are in the repository root:

```bash
cd /c/Projects/nse_quant_platform
```

## Daily operations

| Script | Purpose | How to run |
|---|---|---|
| `run_paper_loop.py` | Consumes receipt-confirmed Medallion decision context in the supported non-replay path, evaluates gates, and writes only decisions/paper orders. It does not consume legacy market-state snapshots or capture market data. | `python scripts/run_paper_loop.py` |
| `loop_status.py` | Summarizes the latest loop cycle: features, regime, gates, proposal, orders, positions, exits, and expected-move diagnostics. | `python scripts/loop_status.py` |
| `iv_progress.py` | Reports IV-history, IV-RV alignment, and feature availability. | `python scripts/iv_progress.py` |
| `check_iv_capture.py` | Checks whether IV observations are being captured. | `python scripts/check_iv_capture.py` |
| `run_dashboard.py` | Starts the local dashboard. | `python scripts/run_dashboard.py` |
| `start_paper_loop.ps1` | Windows PowerShell helper for starting the paper loop. | `powershell -File scripts/start_paper_loop.ps1` |
| `start_eod_maintenance.ps1` | Windows PowerShell helper for end-of-day maintenance. | `powershell -File scripts/start_eod_maintenance.ps1` |

The mandatory iron-condor VRP gate consumes native Black-76 IV30 only when an exact audited Silver recording is configured. Set both `NATIVE_IV30__OBSERVATION_ID` and `NATIVE_IV30__EXPECTED_SHA256` to the 64-character lowercase pins for the same recording. The runner replays that exact recording against its retained Bronze snapshots; it never discovers a latest row. Leave both unset to keep IV30 unavailable and the VRP gate fail-closed. After rotating the recording pin pair, restart the paper loop. Isolated replay mode does not open the native IV30 stores.

### Capture and paper-loop startup

The supported non-replay paper loop consumes receipt-confirmed Medallion decision
context through the decision-context relay/cache. It does not wait for or read a
`market_state_v1` file snapshot, legacy Parquet history, or the legacy
market-state Quack slot. It also requires the configured operational decision
and paper-order stores and remains paper-only; current context eligibility is
fail-closed.

The Kite capture process remains the provider capture owner. Its default
transitional mode still opens the existing operational market-data store and
publishes legacy market-state JSON/Parquet artifacts. The explicit
`--capture-only` mode bypasses that store and the legacy publication path, but
must not be treated as completion of the source migration: captured-RV
production/lineage, full capture parity, external publication consumers and
operational rollback acceptance remain open. Do not change deployment mode or
retire the transitional writer based on this script reference alone.

The unified `MedallionCaptureConsumer` / store-owner path is the target writer
for consumed capture sessions. Enriched compatibility option-stream events
are migrated into unified Bronze only; they are not promoted to target Silver
or Gold. Native option-chain Silver and Research Gold Black-76 are the supported
analytical path. The standalone `scripts/run_option_stream_medallion.py`
worker and its separate Silver/Gold stores are rollback/diagnostic artifacts
only: do not launch them as a production worker or concurrently with the
unified owner. Follow `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` and
`docs/MD02_COMPLETION_TRANCHE.md` for source-specific migration and acceptance
gates.

For read-only live quote parity between the enriched option-stream sidecar and
native option-chain Bronze, use
`scripts/migration/reconcile_option_stream_native_quotes.py`. It verifies
source/owner Bronze pins and migration receipts, then compares matching session,
timestamp, expiry, instrument identity, spot and provider quote marks. A PASS is
necessary evidence for source parity but does not authorize producer cutover,
sidecar deletion or live execution. See
`docs/LEGACY_ANALYTICS_RETIREMENT_AUDIT.md`.
No command in this section authorizes a migration, writer cutover,
publication disablement, or sidecar deletion.

### Isolated replay testing

Out-of-hours and stale-feature overrides are restricted to isolated replay mode:

```bash
python scripts/run_paper_loop.py --replay-file path/to/chain-replay.json --replay-market-data-db path/to/quiescent-market-data-copy.duckdb --spot-token 256265 --seconds 60 --allow-out-of-hours --allow-stale-features
```

The replay mode copies the supplied, quiescent market-data database into a temporary directory, then uses temporary decision/order stores. The source database must be closed by its writer before copying. Replay never writes to the supplied source or the operational databases.

Then inspect the result:

```bash
python scripts/loop_status.py --config config/settings.test.yaml
```

## Data backfill and maintenance

| Script | Purpose | How to run |
|---|---|---|
| `backfill_candles.py` | Backfills historical spot candles. | `python scripts/backfill_candles.py --symbol NIFTY --interval 1m --from 2026-10-20 --to 2026-10-23` |
| `backfill_iv.py` | Backfills historical IV observations. | `python scripts/backfill_iv.py --symbol NIFTY` |
| `backfill_option_iv.py` | Backfills option-level IV data. | `python scripts/backfill_option_iv.py --symbol NIFTY` |
| `backfill_option_greeks.py` | Backfills option Greeks. | `python scripts/backfill_option_greeks.py --symbol NIFTY` |
| `export_warehouse.py market-regimes` | Exports persisted market regimes to partitioned Parquet. | `uv run python scripts/export_warehouse.py market-regimes --symbol NIFTY --start-date 2026-10-20 --end-date 2026-10-30` |
| `bootstrap_nse_eod_iv.py` | Bootstraps end-of-day IV history. | `python scripts/bootstrap_nse_eod_iv.py --symbol NIFTY` |
| `fill_data_gaps.py` | Identifies and fills missing warehouse data. | `python scripts/fill_data_gaps.py --symbol NIFTY` |
| `eod_maintenance.py` | Runs end-of-day warehouse and feature maintenance. | `python scripts/eod_maintenance.py --symbol NIFTY` |
| `import_candle.py` | Imports a candle file into the warehouse. | `python scripts/import_candle.py --help` |
| `manage_candles.py aggregate-daily` | Builds daily candles from persisted 1-minute candles. | `uv run python scripts/manage_candles.py aggregate-daily --symbol NIFTY --start-date 2026-10-20 --end-date 2026-10-30` |
| `build_spot_features.py` | Builds spot features, including ATR and trend indicators. | `python scripts/build_spot_features.py --symbol NIFTY --from 2026-10-13 --to 2026-10-23` |
| `build_market_regimes.py` | Builds daily market regimes from trend, volatility, and IV data. | `python scripts/build_market_regimes.py --symbol NIFTY --from 2026-08-01 --to 2026-10-23` |
| `build_single_expiry_iv.py` | Builds IV data for one option expiry. | `python scripts/build_single_expiry_iv.py --help` |
| `manage_candles.py aggregate-intraday` | Builds intraday candles from persisted 1-minute candles. | `uv run python scripts/manage_candles.py aggregate-intraday --symbol NIFTY --trade-date 2026-10-30 --intervals 5m,15m,30m,60m` |
## Research and reporting

| Script | Purpose | How to run |
|---|---|---|
| `iv_surface_report.py` | Builds IV-surface reports from an exact, hash-pinned Research Gold artifact. | `uv run python scripts/iv_surface_report.py --gold-db data/gold.duckdb --artifact-id <id> --artifact-sha256 <sha256> --as-of <aware-ISO-timestamp> --underlying NIFTY --from YYYY-MM-DD --to YYYY-MM-DD` |
| `classify_iv_regimes.py` | Classifies retrospective IV regimes from an exact, hash-pinned Research Gold option-chain artifact; writes a lineage-bearing CSV only. No legacy option-stream access or governed persistence. | `uv run python scripts/classify_iv_regimes.py --gold-db data/gold.duckdb --artifact-id <id> --artifact-sha256 <sha256> --as-of <aware-ISO-timestamp> --underlying NIFTY --from YYYY-MM-DD --to YYYY-MM-DD` |
| `build_research_panel.py` | Builds the research panel used for regime and strategy analysis. | `python scripts/build_research_panel.py --symbol NIFTY` |
| `export_replay.py` | Exports a chain-snapshot replay file. | `python scripts/export_replay.py --help` |
| `export_active_policy.py` | Exports the active regime policy. | `python scripts/export_active_policy.py --symbol NIFTY` |
| `regime_coverage_report.py` | Reports market-regime coverage and data completeness. | `python scripts/regime_coverage_report.py --symbol NIFTY` |
| `regime_policy_status.py` | Reports the latest learned regime-policy status. | `python scripts/regime_policy_status.py --symbol NIFTY` |
| `evaluate_regime_policy.py` | Evaluates a learned regime policy. | `python scripts/evaluate_regime_policy.py --symbol NIFTY` |
| `walk_forward_regimes.py` | Runs walk-forward regime-policy research. | `python scripts/walk_forward_regimes.py --symbol NIFTY` |
| `run_milestone2_research.py` | Runs the Milestone 2 research workflow. | `python scripts/run_milestone2_research.py --symbol NIFTY` |
| `warehouse_quality_report.py` | Reports warehouse data-quality issues. | `python scripts/warehouse_quality_report.py` |
| `validate_warehouse.py` | Validates warehouse tables and completeness. | `python scripts/validate_warehouse.py` |
| `load_warehouse.py` | Loads Parquet or external data into the warehouse. | `python scripts/load_warehouse.py --help` |

## Backtesting

| Script | Purpose | How to run |
|---|---|---|
| `backtest_iron_condor.py` | Backtests the iron-condor strategy. | `python scripts/backtest_iron_condor.py --symbol NIFTY` |
| `backtest_readiness.py` | Checks whether enough data exists for backtesting. | `python scripts/backtest_readiness.py --symbol NIFTY` |
| `backtest_report.py` | Produces a backtest performance report. | `python scripts/backtest_report.py --help` |
| `build_backtest_returns.py` | Builds backtest return series. | `python scripts/build_backtest_returns.py --symbol NIFTY` |
| `run_replay_backtest.py` | Replays a saved chain snapshot through the decision loop. | `python scripts/run_replay_backtest.py --help` |
| `sweep_iron_condor.py` | Sweeps iron-condor parameters. | `python scripts/sweep_iron_condor.py --symbol NIFTY` |

## Data migration and reconciliation

| Script | Purpose | How to run |
|---|---|---|
| `migration/reconcile_option_stream_native_quotes.py` | Read-only enriched/native option-chain quote parity and exact Bronze lineage reconciliation. Reuses session/segment validation within one run and reports rejected recordings without bypassing verification. | `uv run python scripts/migration/reconcile_option_stream_native_quotes.py --option-stream-bronze-db <option-stream-bronze.duckdb> --owner-db <medallion.duckdb> --output reports/option-stream-native-quote-reconciliation.json` |

Resource limits come from `medallion.reconciliation` in
`config/settings.yaml`. Optional CLI overrides are `--threads`,
`--memory-limit` and `--progress-every`. A passing quote-parity report does
not authorize producer cutover or sidecar retirement.

## Debugging

| Script | Purpose | How to run |
|---|---|---|
| `debug_iron_condor.py` | Debugs iron-condor proposal generation and gates. | `python scripts/debug_iron_condor.py --symbol NIFTY` |
| `debug_option_stream.py` | Debugs live option-stream capture. | `python scripts/debug_option_stream.py` |
| `decision_report.py` | Prints a human-readable decision report. | `python scripts/decision_report.py --help` |
| `paper_loop_vrp_readiness_report.py` | Builds a read-only HAR-RV, IV30 and VRP readiness report from the latest paper-loop evidence. | `uv run python scripts/paper_loop_vrp_readiness_report.py --input logs/paper_loop_last_decision.json` |

| `run_platform.py` | Starts the combined platform entry point. | `python scripts/run_platform.py --help` |
| `run_stream_check.py` | Checks live market-data streaming. | `python scripts/run_stream_check.py` |

## Important safety notes

- `run_paper_loop.py` uses `PaperBroker`; it does not place live Kite orders.
- Live trading remains blocked while `trading_enabled` is `false`.
- Use `--allow-out-of-hours` and `--allow-stale-features` only with isolated replay inputs.
- The supported non-replay paper loop requires fresh receipt-confirmed Medallion decision context; it does not fall back to legacy market-state snapshots or live market data.
- Keep production `config/settings.yaml` conservative; use `config/settings.test.yaml` for relaxed test thresholds.

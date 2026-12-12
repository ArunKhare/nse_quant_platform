# Historical NIFTY option-stream Bronze import — operator reconciliation record

**Recorded:** 2026-12-12  
**Branch inspected:** `chore/legacy-analytics-retirement-20261210`  
**Purpose:** Record a completed, one-off historical Bronze import as compatibility/audit evidence. This record does not reinstate the enriched option-stream producer, the sidecar importer as a production worker, or the legacy option-stream Silver/Gold path.

## Scope and target

The import read the historical `nse_quant.main.option_stream` source for underlying `NIFTY`, inclusive dates 2026-11-18 through 2026-11-30. The command's configured consumer writes to the unified owner database, `data/medallion/medallion.duckdb`; it does **not** write to `data/medallion/bronze/option_stream/option_stream_bronze.duckdb`. That sidecar's live snapshot records are a separate lineage and were not the target of this command.

The import preserves source row identity, source payload hash, Bronze capture-event/envelope identity, structured provider-observation projection and migration receipt. It excludes the legacy calculated columns `iv`, `delta`, `gamma`, `vega`, `theta` and `quote_status` from the provider-observation projection. No Silver or Gold datasets are created by this import.

## Executed command

```powershell
python scripts/migration/import_nse_quant_option_stream_provider_bronze.py `
  --source-db "data\nse_quant.duckdb" `
  --underlying NIFTY `
  --start-date 2026-11-18 `
  --end-date 2026-11-30 `
  --mode apply `
  --code-revision 3049298f7a7934d0b396db5af004cdf33f5a78a4 `
  --batch-size 20000
```

## Operator-reported source and target reconciliation

| Check | Result |
|---|---:|
| Source rows in scope | 1,394,014 |
| Target `bronze.option_stream_provider_observations` rows | 1,394,014 |
| Distinct target source keys | 1,394,014 |
| Matching `bronze.event_variants` rows | 1,394,014 |
| Distinct capture event IDs | 1,394,014 |
| Migration receipt rows | 1,394,014 |
| Receipt/projection join matches | 1,394,014 |
| Missing projection rows | 0 |
| Missing receipt rows | 0 |
| Source payload-hash mismatches | 0 |
| Capture-event ID mismatches | 0 |
| Envelope-hash mismatches | 0 |
| Run-ID mismatches | 0 |
| Snapshot-timestamp mismatches | 0 |
| Bronze conflicts in command result | 0 |
| Excluded non-provider rows in command result | 0 |

Source and target coverage both span 21 runs and 888 instruments. First/last snapshot timestamps match: 2026-11-18 09:15:47.905218+05:30 through 2026-11-30 10:59:49.930530+05:30. Source primary-key duplicate count and required source identity/payload null checks were reported as zero.

The command result reported `already_receipted=990000`, `bronze_migrated=394014`, `bronze_exact_retries=10000`, `bronze_conflicted=0`, and `excluded_non_provider_rows=0`. The separately queried audit table reported 1,383,514 `MIGRATED` and 10,500 `EXACT_RETRY` statuses. These are distinct result dimensions from the command counters; do not equate or derive one breakdown from the other. Preserve the raw command output and query exports with the operational evidence bundle.

## Acceptance boundary

This evidence establishes the one-off historical **Bronze** import and the reported source-to-target identity/hash reconciliation only. It does not establish:
- native raw option-chain Silver normalization or native IV30 surface readiness;
- Silver/Gold completeness, coverage, semantic parity or publication;
- decision-context freshness, evidence-policy acceptance or strategy eligibility;
- PaperLoop consumption or paper-order lifecycle readiness;
- backup/restore, rollback acceptance or permission to retire any source/sidecar.

The current architecture decision remains unchanged: enriched legacy IV/Greeks are not canonical provider observations; current option analytics, features and regimes are recomputed from the supported native provider inputs through Medallion. No enriched legacy Silver/Gold replay is required by the current migration boundary. Retain source databases and sidecars under their existing retention/rollback policy; this record does not authorize deletion.

## Next supported validation

Continue with the native raw option-chain path, not by normalizing the enriched historical projection. Validate native capture journal → unified Bronze → native S2 surface Silver recording/replay with exact source pins, expiry calendar, matched-forward and rate artifacts, and then verify the immutable Research Gold Black-76 artifact lineage. Keep `decision_eligibility_asserted=false`; native research output is not PaperLoop authorization.

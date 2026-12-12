# Captured-RV Source Gap

**Disposition date:** 2026-12-10  
**Status:** Provider-native RV field not found in inspected option-stream contracts; separate locally computed capture-time RV lineage identified and replay-verified.  
**Migration status:** Source replay is verified for 492 captured values; Bronze import, inventory reconciliation, and cutover acceptance remain outstanding.

## Finding

The inspected unified Bronze option-stream lineage contains 3,070
`live-option-stream-snapshot@2` events. The outer JSON payload for every event
and every nested row-level `payload_json` string parsed successfully:

- Outer snapshots inspected: 3,070
- Outer JSON parse errors: 0
- Nested JSON parse errors: 0
- RV/realized/volatility/variance keys in nested payloads: 0

The nested payloads contain provider market/quote fields such as
`instrument_token`, `ltp`, `bid`, `ask`, `volume`, `oi`,
`exchange_ts`, `trade_ts` and `received_at`. The enriched snapshot
contract's outer rows also contain calculated IV and Greeks, but no realized-
volatility measurement identity or value.

The native `native-option-chain-snapshot@1` contract is a separate raw quote
contract and does not define an RV field. Its producer preserves raw option
quote marks and clocks; it does not calculate or publish RV. The capture
consumer imports these source observations but does not publish a typed
captured-RV dataset.

## Evidence boundary

This finding is scoped to the inspected option-stream events and repository
contracts. The raw Kite capture journal can retain opaque provider frames;
the repository has no RV-specific decoder, measurement schema or publication
step for those frames. Therefore this report does not claim that every opaque
provider frame has been semantically decoded or that no undocumented RV-like
field could ever appear in one. It establishes that no native, typed
captured-RV source was found in the inspected option-stream lineage.

The following are not substitutes for a native captured-RV source:

- Option IV and Greeks: option-implied analytics, not realized volatility.
- India VIX: an implied-volatility index, not realized volatility.
- Legacy `realized_vol`, `rv_1m_30` and `iv_rv_spread`: calculated feature
  outputs without a native capture-time measurement contract.
- Legacy `daily_rv_observations` snapshots: provenance-limited
  `legacy_snapshot` preservation evidence, not provider-captured records.
- Gold HAR-RV: derived analytics recomputed from governed canonical market
  candles, not a capture-time RV source.

The captured-RV Bronze target tables
`bronze.captured_rv_measurements` and
`bronze.captured_rv_source_files` were empty in the inspected owner database.
Their existence is schema readiness only; it is not evidence of a source or
migration.

## Additional capture-time snapshot lineage identified — 2026-12-10

A separate candidate lineage has since been identified in immutable market-state
snapshot JSON files under `data/market_state/snapshots`. This does not change
the finding above about the inspected provider-native option-stream contract:
the values are locally computed spot features captured in the market-state
snapshot, not provider-supplied RV measurements.

A 500-snapshot audit found:

- Captured `spot.latest_feature.rv_1m_30`: 492 present, 8 absent.
- Exact replay matches before recovery: 367.
- Recovered exact replay matches: 125.
- Total captured values replay-verified: 492/492.
- Replay mismatches: 0.
- Unresolved replay cases among values present: 0.

The replay used the active `DuckDBStore.refresh_latest_spot_feature` method:
up to 51 completed 1-minute closes, simple percentage returns, sample
standard deviation, and annualization by `sqrt(252 * 375)`. The production
refresh selects **up to** 51 closes and computes RV whenever at least 3
closes (2 returns) are available; a full 51-close window is not required.

The initial audit classified 125 cases as insufficient because it required
a full 51-close window. The corrected read-only recovery audit uses the
actual variable-length production behavior and checks the operational
database against the immutable snapshot's overlapping candle records. The
user-run recovery result on 2026-12-10 was:

- `REPLAY_MATCH_FULL_INPUT_VERIFIED`: 125
- Partial-overlap matches: 0
- No-overlap matches: 0
- Still insufficient: 0

Thus all 492 snapshots that contain a captured `rv_1m_30` value now have
replay parity, with no mismatches. The remaining 8 snapshots have no
captured RV value and must remain explicit absences; do not synthesize them.

The recovery audit at `scripts/inspect/audit_captured_rv_recovery.py`
compares the retained snapshot candles with operational `spot_candles` rows,
uses the original feature `refreshed_at` cutoff, verifies overlapping OHLCV
records, and replays the active variable-length calculation. The recovery
CSV is a local audit artifact; it is not itself a Medallion migration receipt
or proof that Bronze has been populated.

Accordingly, the earlier conclusion is narrowed to:
**NO_PROVIDER_NATIVE_RV_FIELD_FOUND_IN_INSPECTED_OPTION_STREAM_LINEAGE**.
The market-state snapshot lineage is a separate, locally computed
capture-time RV candidate and must be assessed under its own producer,
methodology, input-window, and receipt contract.

## Bronze import implementation — 2026-12-10

A bounded importer is now available at
`scripts/migration/migrate_captured_rv_market_state_to_bronze.py`. It
requires both the initial replay CSV and the 125-row recovery CSV. It fails
closed unless every snapshot file is represented exactly once, all 125
previously-insufficient cases have
`REPLAY_MATCH_FULL_INPUT_VERIFIED`, the remaining replay rows are
`MATCH` or `NO_CAPTURED_RV`, and all snapshot, history-manifest and
referenced 1-minute Parquet hashes verify.

The importer preserves each exact source JSON byte sequence as a
`market_state_snapshot` event in the unified `bronze.event_variants`
catalog. It also writes the typed Bronze lineage tables
`bronze.captured_rv_source_files` (one row per source file) and
`bronze.captured_rv_measurements` (one row per snapshot, including explicit
missing-value dispositions). Its deterministic input-artifact manifest
records each source path, snapshot ID, file size/mtime, source SHA-256,
history-manifest SHA-256, measurement disposition/value, source clocks, run
ID and methodology ID. The manifest itself is retained in Bronze
`input_artifacts`; the normal `ingest_batches` receipt and Medallion audit
job bind the batch to the target. All writes go through
`MedallionCaptureConsumer` under the exclusive owner lock. This is raw
Bronze preservation plus a typed capture-time measurement projection; it
does not publish Silver or Gold, recalculate RV, assert decision eligibility,
or authorize cutover.

The expected source disposition for the current audit is 500 snapshot events:
492 `REPLAY_VERIFIED` captured values and 8 explicit
`MISSING_CAPTURED_VALUE` source records. The eight absences are retained as
source evidence; no synthetic zero measurements are created.

Plan first (read-only):

```powershell
$revision = (git rev-parse HEAD).Trim()
python scripts/migration/migrate_captured_rv_market_state_to_bronze.py `
  --root data/market_state `
  --replay-audit reports/captured-rv-replay-audit.csv `
  --recovery-audit reports/captured-rv-recovery-audit.csv `
  --code-revision $revision
```

After stopping the continuous Medallion owner so the importer can acquire
its exclusive lock, run the same command with `--execute`. Restart the
owner after the importer exits. The importer uses the configured owner
database and manifest root; it does not accept an arbitrary target database.
A successful receipt must report 500 input events, 500 source-file rows,
500 measurement rows (492 `REPLAY_VERIFIED`, 8
`MISSING_CAPTURED_VALUE`), zero conflict variants, and
`decision_eligibility_asserted=false`. Reruns use the deterministic batch
identity and must be exact retries, not new source variants.

Before planning or executing the import, run the focused migration tests and
repository quality gates. The new focused tests are
`tests/migration/test_captured_rv_market_state_bronze_migration.py` and
`tests/data_platform/test_medallion_source_inventory.py`; full QA remains
`ruff check`, `mypy`, and `pytest -q`.

The import implementation and its focused tests are committed, but the local
migration has not yet been executed. Bronze import/reconciliation remains
pending until the operator runs the command and verifies the resulting
receipt and audit job.

## Inventory and migration disposition

The provider-native source investigation is closed with the finding
**NO_PROVIDER_NATIVE_RV_FIELD_FOUND_IN_INSPECTED_OPTION_STREAM_LINEAGE**.
The separate market-state snapshot source is now identified and its 492
present values have replay parity, but the `captured_rv` family is not yet
satisfied for migration/inventory purposes. The immutable source files have
not yet been imported into the unified Bronze target, source-file and
measurement receipts have not been reconciled, and the eight explicit
absences must be represented in the source audit rather than as fabricated
measurements. Do not mark the migration or inventory gate complete from
replay parity alone.

Do not:

- Import legacy calculated RV feature values into captured-RV Bronze.
- Reclassify IV, Greeks, India VIX or Gold HAR-RV as captured RV.
- Create a no-op importer or synthetic captured-RV observations.
- Mark the captured-RV migration gate complete.
- Authorize sidecar retirement, writer cutover, publication disablement or
  decision eligibility from this investigation.

Preserve the market-state snapshots as immutable source evidence with their
original provenance and hashes. Import only the captured `spot.latest_feature.rv_1m_30`
measurements and their source-file lineage under a clearly identified local
capture-time feature contract; do not relabel them as provider-supplied RV.
Continue to compute current analytical RV from governed canonical market
candles in the Medallion analytical plane.

## Future producer contract

If capture-time RV is required, implement it as a separately reviewed producer
capability. Before writing any measurement, define a versioned contract that
includes:

- Producer/provider identity and whether the value is provider-supplied or
  locally computed.
- Underlying and instrument identity.
- Measurement name, units, sampling window, and explicit window start/end.
- Methodology ID/version and relevant parameters.
- Measurement/as-of clock, source clock, receipt clock and durable-recording
  clock.
- Source event IDs, source payload hashes, capture session and batch identity.
- Quality/status semantics, immutable payload identity and audit receipt.
- A source-to-measurement relationship that supports exact replay and
  idempotent reconciliation.

Locally computed RV intended as an analytical feature should ordinarily be
derived in Medallion from governed canonical candles. It must not be labeled
provider-captured RV. A new provider-supplied or explicitly approved capture
producer must be inventoried and reconciled independently before the
`captured_rv` required family can be declared satisfied.

## Related contracts

- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`
- `docs/MD02_COMPLETION_TRANCHE.md`
- `src/nse_quant/data_platform/native_option_chain_snapshot.py`
- `src/nse_quant/data_platform/live_native_option_chain_bronze.py`
- `src/nse_quant/data_platform/live_option_stream_bronze.py`
- `src/nse_quant/data_platform/medallion_capture_consumer.py`
- `src/nse_quant/data_platform/medallion_har_rv_gold.py`
- `scripts/migration/inventory_medallion_sources.py`
- `tests/data_platform/test_medallion_source_inventory.py`


## Migration completion — 2026-12-12

**Current status:** the operator confirms that the replay-verified captured-RV
market-state source records and their explicit absence dispositions have been
migrated into the unified Medallion database, and that the source/target
migration documentation has been updated. The earlier statements in this
document that the Bronze import had not yet executed, that source-file and
measurement receipts were still pending, or that the `captured_rv` family was
still outstanding are historical pre-import status and are superseded by this
completion record.

The target contract remains unchanged: immutable market-state source JSON is
preserved in Bronze, with typed source-file and capture-time measurement
lineage in `bronze.captured_rv_source_files` and
`bronze.captured_rv_measurements`. Explicit missing values remain absence
records, never synthetic zeroes. The captured measurement is the local
capture-time `spot.latest_feature.rv_1m_30` value with its original method,
clocks and source-file identity; it is not a provider-supplied RV observation
and is not a replacement for canonical RV recalculation in Medallion Gold.

The one-off importer `scripts/migration/migrate_captured_rv_market_state_to_bronze.py`
and its migration-only test were retired after the operator-confirmed
migration. The owner-side one-off import method was removed as well. The
resulting Bronze tables, event variants, input-artifact manifest and audit
receipts remain in the unified database; no target data was deleted. The
read-only `inspect_captured_rv_lineage.py` audit utility and source replay /
recovery audit scripts remain available for evidence review.

This closes the historical captured-RV Bronze migration task only. It does
not assert that HAR-RV Gold policy, current candle-derived RV, feature
publication, decision eligibility, PaperLoop consumption or operational
acceptance are complete. `decision_eligibility_asserted=false` remains
invariant. No live order execution is authorized.

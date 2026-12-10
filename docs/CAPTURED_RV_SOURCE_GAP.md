# Captured-RV Source Gap

**Disposition date:** 2026-12-10  
**Status:** Source investigation closed for inspected option-stream contracts; native captured-RV source not found.  
**Migration status:** Required family remains missing; no migration or cutover acceptance.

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
- Exact replay matches: 367.
- Replay mismatches: 0.
- Insufficient retained candle history: 125.

The replay used the active `DuckDBStore.refresh_latest_spot_feature` method:
up to 51 completed 1-minute closes, simple percentage returns, sample
standard deviation, and annualization by `sqrt(252 * 375)`. All 367
observations in the initial full-window subset reproduced the captured value
within numerical tolerance. The remaining 125 require the corrected
variable-length replay and operational-store overlap audit.

The initial audit classified 125 cases as insufficient because it
required a full 51-close window. That requirement was too strict: the
production refresh selects **up to** 51 closes and computes RV whenever at
least 3 closes (2 returns) are available. The 125 cases are therefore not
automatically unreplayable. A corrected recovery audit now uses the actual
variable-length production behavior and checks the operational database
against the immutable snapshot's overlapping candle records. Eight snapshots
have no captured RV value and must remain explicit absences.

A read-only recovery audit has been added at
`scripts/inspect/audit_captured_rv_recovery.py`. It compares the retained
snapshot candles with the operational `spot_candles` rows, uses the original
feature `refreshed_at` cutoff, verifies overlapping OHLCV records, and
replays the active variable-length calculation. Its result is still pending;
no recovered history, migration parity, or acceptance is claimed by this
document.

Accordingly, the earlier conclusion is narrowed to:
**NO_PROVIDER_NATIVE_RV_FIELD_FOUND_IN_INSPECTED_OPTION_STREAM_LINEAGE**.
The market-state snapshot lineage is a separate, locally computed
capture-time RV candidate and must be assessed under its own producer,
methodology, input-window, and receipt contract.

## Inventory and migration disposition

The source investigation is closed with the finding **NO_NATIVE_SOURCE_FOUND
IN_INSPECTED_OPTION_STREAM_LINEAGE**. The required inventory family
`captured_rv` remains absent from declared source families and remains in
`missing_required_families`. This is intentional: a negative source finding
must not be converted into a successful migration, a fabricated empty source,
or an inventory-complete status.

Do not:

- Import legacy calculated RV feature values into captured-RV Bronze.
- Reclassify IV, Greeks, India VIX or Gold HAR-RV as captured RV.
- Create a no-op importer or synthetic captured-RV observations.
- Mark the captured-RV migration gate complete.
- Authorize sidecar retirement, writer cutover, publication disablement or
  decision eligibility from this investigation.

Preserve the legacy snapshots as historical audit evidence with their original
provenance. Continue to compute current analytical RV from governed canonical
market candles in the Medallion analytical plane.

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

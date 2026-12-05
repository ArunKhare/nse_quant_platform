# Native option-chain snapshot

Native retained option-chain snapshot Bronze and Silver.

- Codec: `native-option-chain-snapshot@1`
- Bronze: `native-option-chain-snapshot-bronze-recording@1`, command `ingest.native_option_chain_snapshot@1`
- Silver: `native-option-chain-snapshot-silver-recording@1`, command `persist.native_option_chain_snapshot_silver@1`
- Retained: exact reviewed snapshot artifact and per-quote records with context and ordinal coverage
- Original first-write, audit, orphan, and final-audit obligations; no healing or adoption
- Retained snapshot is not market truth, option pricing truth, or execution replay
- No positive decision eligibility; `decision_eligibility_asserted=False` always

## Live Kite capture

`kite_stream` now preserves each live expiry batch through the same
`preserve_option_chain_snapshot` Bronze contract with
`origin_kind=live_provider`. The dedicated store is
`medallion.bronze.root_path/native_iv30/option_chain_bronze.duckdb`.
Each artifact retains the canonical snapshot, per-contract quote marks,
instrument identity, exchange/trade/receipt clocks, capture timestamp, source
label, exact snapshot hash, event/envelope pins, recording fingerprint, and
audit job. The append connection is short-lived and owned by `kite_stream`;
the decision loop and option-stream Medallion worker do not write this store.

This live native snapshot is distinct from the enriched
`live-option-stream-snapshot@2` Bronze artifact. The native codec retains
raw quote marks/source clocks and does not include calculated IV/Greeks. The
enriched operational snapshot retains the persisted `option_stream` rows,
including IV/Greeks, and feeds the option-stream Silver/Gold worker.

Live Bronze capture does not automatically build a native surface Silver
recording or a native IV30 observation. Reviewed expiry-calendar, forward,
rate, and exact observation/hash pins remain mandatory. No latest-record
discovery or decision eligibility is introduced.


## Multi-expiry Gold cohort for decision context

The option-chain decision-context member is a deterministic cohort over the
per-expiry `option_chain_features@2` Gold revisions sharing one underlying and
market timestamp. Expiry is part of the member identity: distinct expiries at
the same timestamp are expected and are not an ambiguity. More than one source
revision for the same expiry remains ambiguous and is rejected. Every expiry
must pass the existing Silver audit, Bronze lineage, point-in-time, quality,
and complete quote-mark checks before the cohort can be used.

The owner schedule stores the cohort hash and its exact source feature-revision
IDs. A later expiry may extend the cohort only when the previous source set is
a strict subset of the newly verified set. Decision-context verification
rebuilds the cohort from the exact point-in-time source revisions and rejects
a hash mismatch; it does not silently substitute a different revision set.
The cohort is a serving envelope, not a new source of market truth, and never
asserts decision eligibility.

## Historical provider ingestion

`nse_quant.market_data.historical_option_chain_ingestion.ingest_historical_option_chain`
provides the provider-neutral entry point. It requires an explicitly registered
provider with the `index_options` or `equity_options` / `option_chain_snapshot` /
`historical` capability and the `HistoricalOptionChainProvider` runtime
protocol. It validates the requested time range, underlying, ordered snapshots,
contract cohort, quote clocks and stable source run IDs before preserving each
snapshot through `preserve_option_chain_snapshot` with
`origin_kind=historical_import`. It does not add a Kite historical-options
capability, select a vendor, mix providers, or grant decision eligibility.

The current provider protocol returns normalized `ChainSnapshot` models. The
native Bronze artifact therefore retains the canonical snapshot representation
and provider/run identity, but does not retain arbitrary vendor response bytes.
Byte-for-byte raw vendor payload retention remains an explicit adapter approval
gap and requires a versioned artifact-contract extension before any provider
is approved where raw payload retention is mandatory. Downstream Silver
construction continues to use exact Bronze recording pins and the existing
`native-option-chain-snapshot-silver-recording@1` contract.

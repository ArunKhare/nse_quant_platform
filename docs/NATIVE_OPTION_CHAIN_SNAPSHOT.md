# Native option-chain snapshot

Native retained option-chain snapshot Bronze and Silver.

- Codec: `native-option-chain-snapshot@1`
- Bronze: `native-option-chain-snapshot-bronze-recording@1`, command `ingest.native_option_chain_snapshot@1`
- Silver: `native-option-chain-snapshot-silver-recording@1`, command `persist.native_option_chain_snapshot_silver@1`
- Retained: exact reviewed snapshot artifact and per-quote records with context and ordinal coverage
- Original first-write, audit, orphan, and final-audit obligations; no healing or adoption
- Retained snapshot is not market truth, option pricing truth, or execution replay
- No positive decision eligibility; `decision_eligibility_asserted=False` always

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

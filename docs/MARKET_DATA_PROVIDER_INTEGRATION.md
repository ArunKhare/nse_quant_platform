# Market-data provider integration contract

Status: provider registry, Kite capability declaration, cash-candle acquisition selection, historical option-chain Bronze ingestion, provider-neutral raw reference-data Bronze ingestion, exact-pinned reference Bronze verification, RBI 91-day auction provider/normalizer/resolver, immutable owner session-freeze storage, daily Medallion-owner RBI acquisition/Silver normalization, exact NSE/Kite reference resolution, and owner-side audited native S2 surface recording are implemented on the feature branch. Paper-loop cutover and decision eligibility remain separate, unapproved gates.

## Purpose and boundary

The provider integration is a vendor-neutral acquisition boundary. It supports
broker-connected market data today and future independent sources for historical
backfill and research across index/equity cash and index/equity options, plus
separate reference-data feeds such as expiry calendars, rates, forward
observations and corporate actions. Initial source selection is recorded in
`NATIVE_INTRADAY_IV30_SOURCE_POLICY.md`; this provider contract remains
vendor-neutral and does not hardwire source authority into adapter registration.

A provider adapter owns vendor-specific authentication, transport, pagination,
streaming, rate limits, retries and native-response decoding. It does not own
canonical dataset definitions, Bronze/Silver validation, source precedence,
research eligibility, decision eligibility or trading authority.

The platform owns canonical schemas, instrument/contract identity, timestamps,
availability semantics, provenance, quality gates and publication policy.
Provider-native payloads retain source identity and pass governed ingestion
before contributing to canonical datasets. The current ChainSnapshot-based
historical option protocol carries normalized canonical observations, not an
arbitrary vendor response body; therefore the native snapshot artifact does
not claim byte-for-byte raw vendor payload retention. A provider must not be
approved for governed research ingestion until its raw-payload retention and
source-clock contract is resolved (including a versioned Bronze artifact
extension if required).

## Provider contract

The provider_registry module defines MarketDataProviderAdapter,
ProviderCapability, ProviderRequest, ProviderPayload, ReferenceDataProvider
and MarketDataProviderRegistry.
Capabilities are declared per asset class, dataset, acquisition mode and
interval. The reference asset class is distinct from market-price asset classes;
reference payloads preserve the source record ID, original bytes, source
availability time when supplied, and receipt time. The registry is process-local, not a credentials store or service
discovery mechanism. Capability-specific protocols define the method
contracts consumed by historical-candle backfill, live option-chain capture,
and future historical option-chain adapters.
The live Kite stream owner and historical candle backfill, gap-repair and
multi-symbol import entry points register their adapter, select the named
provider against every capability required by the run, and reject an adapter
that does not implement the corresponding method contract before opening the
market-data store or beginning acquisition.

Selection always names a provider explicitly. Unknown providers and
unsupported capabilities raise errors. Registration order never selects a
source; there is no silent cross-vendor fallback or source mixing.

## Current Kite declaration

KiteMarketDataProvider conforms to the metadata contract with provider ID
kite. Current declarations:

| Asset class | Dataset | Acquisition mode | Interval |
|---|---|---|---|
| Index, equity | spot_quote | snapshot | not applicable |
| Index, equity | historical_ohlcv | historical | configured candle intervals |
| Index options, equity options | option_chain_snapshot | snapshot | not applicable |

Historical option-chain backfill and reference-data capabilities are not
declared for Kite because the current adapter does not implement them. A typed HistoricalOptionChainProvider protocol defines the extension contract. The
historical_option_chain_ingestion service selects one explicitly named provider,
validates its historical option-chain capability and runtime protocol, then
preserves each normalized ChainSnapshot through the native option-chain Bronze
recording contract with origin_kind=historical_import. The existing native
option-chain Silver builder can then consume the exact Bronze pins. No current
provider advertises or implements historical option-chain acquisition or
reference-data acquisition. This
declaration does not expand Kite's API or imply that returned data is
decision-eligible.

## Reference-data Bronze ingestion

`nse_quant.market_data.reference_data_ingestion.ingest_reference_data`
implements the provider-neutral raw reference-data boundary. It selects one
explicit provider for the requested `reference` dataset, verifies the
`ReferenceDataProvider` runtime protocol, and validates the complete response
before writing. The provider must return a non-empty bounded tuple of
`ProviderPayload` records with unique source-record IDs, non-empty original
bytes, timezone-aware receipt clocks, and an optional timezone-aware
source-availability clock. A supplied source-availability clock cannot be later
than its receipt clock.

The exact provider bytes are stored unchanged in Bronze event variants.
`source_available_at` is retained as the event exchange/source clock when
present; `received_at` remains the provider receipt clock. A bounded canonical
manifest records request identity, source-record IDs, payload hashes and clock
metadata. The batch uses the explicit `reference_import` origin kind and the
existing append-only Bronze event store and audit ledger.

The first-write scope is provider + dataset + subject + requested time window.
A repeated request for the same scope is rejected rather than overwritten or
silently reconciled. The receipt exposes exact event identities and payload
hashes. This tranche does not parse or normalize vendor bytes, decide whether a
record is authoritative, reconcile conflicting sources, create Silver
reference datasets, or assert research/decision eligibility. Those steps require
dataset-specific schemas, source policy and quality rules. Kite remains
unsupported for reference-data acquisition.

## Exact-pinned reference Bronze verification

`nse_quant.data_platform.reference_data_bronze_reader.read_reference_data_batch`
accepts the deterministic batch key and exact manifest SHA-256. It verifies
canonical manifest bytes and scope, every event payload/envelope/hash, source
and receipt clocks, conflict multiplicity, the committed batch fingerprint,
the retained input artifact, and the original successful audit job. It reads
the complete batch in one Bronze read transaction and returns no partial
records when any obligation fails.

This verifier is deliberately distinct from
`native_reference_evidence.inspect_reference_pair`, which verifies the
Kite HTTP instrument-list body/metadata pair and its transport-specific
contract. The new verifier is provider-neutral and validates the reference
ingestion batch; it does not decode vendor formats, normalize reference
datasets, establish authority, or grant eligibility.

## Approved initial source policy

The initial provisional intraday IV30 source policy is recorded in
`docs/NATIVE_INTRADAY_IV30_SOURCE_POLICY.md`:

- NSE official specifications/circulars/holiday notices govern expiry rules.
- Kite supplies intraday spot/options and the same-expiry NFO futures forward.
- RBI's latest published 91-day T-bill primary auction cut-off YTM supplies a
  session-frozen flat proxy, with methodology
  `rbi-91d-tbill-flat-proxy@1`.
- The proxy is provisional research-only; stale/missing inputs fail closed and
  `decision_eligibility_asserted=false`.

This is an approved initial policy, not a claim that the provider paths are
already operationally enabled. The explicit NSE contract-master and Kite
matched-futures adapters now implement the existing `ReferenceDataProvider`
contract. They are deliberately not globally registered or wired into the
continuous owner until the official NSE contract-file transport and Kite
authenticated client lifecycle are supplied by configuration. The RBI raw
auction observation remains a distinct proxy-observation contract and must
never be represented by the expiry-specific `risk_free_rate` normalizer.

## Source authority and execution separation

The source-selection policy is a separate, versioned platform-owned artifact.
The initial policy is recorded in
`docs/NATIVE_INTRADAY_IV30_SOURCE_POLICY.md`. It identifies dataset-specific
source roles, freshness, conflict handling and the provisional rate method.
Future provider additions still require an explicit policy revision; no
authority or precedence is inferred from registration.

Provider availability does not establish source authority. Vendor identity,
licensing, data rights, adjustment methodology, corporate-action treatment,
timestamp semantics, historical coverage and revision behavior require review.

Market-data acquisition and broker order execution are separate capabilities.
This registry does not expose broker order placement. A historical-data vendor
must not become an execution dependency, and adding an execution broker must
not silently change the selected market-data source.

## Extension workflow

1. Implement an adapter with stable provider ID and precise capabilities.
2. Add tests for supported and explicitly unsupported capabilities.
3. Preserve original vendor payloads, source clocks, receipt clocks and IDs.
4. Normalize through existing canonical Bronze/Silver contracts.
5. Add source-specific raw-payload retention, quality, coverage, licensing and reconciliation tests.
6. Register the adapter only in the process/use case that needs it.
7. Add or revise the approved source-selection policy before using a new
   provider for backfill, research evidence or decision inputs.

The RBI 91-day adapter is available as `nse_quant.market_data.rbi_tbill_auction_provider.RBI91DayTBillAuctionProvider`. It discovers official RBI cut-off result releases from the Government Securities Auction archive, cross-checks the 91-day auction date against the matching official auction notice, and retains the exact result/notice response bytes in the Bronze payload envelope. It records `first_seen_at` as the collector's first successful observation time; it does not treat RSS `pubDate` or the RBI page's date-only field as a precise publication timestamp. The adapter is not registered globally or enabled in a production owner loop by this change. Provider selection remains explicit; no source precedence or automatic fallback is introduced.

## Provider-neutral reference Silver assessment

The new `nse_quant.data_platform.reference_data_silver` boundary consumes only
an exact-verified reference Bronze batch and an explicitly supplied
`ReferenceDataNormalizer`. The normalizer owns vendor decoding and dataset
semantics; the platform boundary enforces one-to-one source-record coverage,
canonical bounded normalized payloads, accepted/quarantined dispositions,
effective-time integrity, immutable revision identity, audit and supersession.

A changed normalizer version appends a revision and invalidates the previous
assessment for that same batch/normalizer identity. Exact replay re-reads the
pinned Bronze batch, reruns the exact normalizer version, and compares every
normalized record byte. A changed result under an unchanged normalizer version
is rejected. This does not nominate a provider, establish source authority,
publish Gold, or grant research/decision eligibility.


## RBI owner orchestration — implementation on feature branch

The continuous `MedallionCaptureConsumer` now owns RBI reference acquisition
and Silver normalization. It opens the dedicated reference-data Silver
database at `medallion.silver.root_path / "reference_data.duckdb"` while
retaining the unified Medallion database as the Bronze writer and owner of the
immutable session-freeze ledger.

The owner runs the acquisition cycle once at process startup and once per
NSE-local date in `run_forever`. The bounded `run_once` method remains
limited to capture-session consumption and warmup. The daily request scope
is deterministic and covers the prior ten calendar days through the
NSE-local date. Existing Bronze batches are exact-verified and replayed
rather than re-fetched. Older committed RBI batches without an assessment
are normalized before the current day's request. Normalization remains
append-only and idempotent.

The continuous owner now schedules
`resolve_native_surface_reference_artifacts_with_rbi_proxy` through the
opt-in native-surface cycle described below. The provisional quality label
and false eligibility assertion remain mandatory; no paper-loop decision
eligibility is granted.


## Native surface reference provider adapters — implemented on feature branch

Module: `nse_quant.market_data.native_surface_reference_providers`.

- `NSEExpiryCalendarProvider` retains the exact official NSE F&O-MII contract
  master bytes in Bronze through an injected transport callback. The separate
  `NSEExpiryCalendarNormalizer` decodes the documented MII/UDiFF contract
  columns, filters the exact underlying, and emits the ordered expiry-close
  snapshot. The callback supplies the official file bytes, release identity
  and collector first-seen clock. No exchange publication timestamp is
  inferred, and no NSE terms are bypassed.
- `KiteMatchedFuturesForwardProvider` uses Kite's NFO instrument master to
  identify exact-underlying FUT contracts and Kite full quotes to obtain each
  contract's last traded price and last-trade clock. It rejects missing,
  stale (default five-minute maximum age), future-dated or non-positive
  observations. It never derives a forward from spot, option parity or a
  different expiry.
- Both adapters return the existing `ProviderPayload` envelope and declare
  only the `reference` capability for their respective dataset. The normal
  provider-neutral Bronze ingestion and dataset-specific Silver normalizers
  remain the only persistence/normalization boundary.
- Neither adapter is globally registered. The continuous Medallion owner
  explicitly constructs and selects them only when
  medallion.native_surface.enabled=true. A pre-authenticated Kite access token
  is required; the owner does not initiate login.
- NSE acquisition uses the exact session-date
  NSE_FO_contract_ddmmyyyy.csv.gz archive object and does not fall back to a
  previous date. Its raw payload uses a dedicated 16 MB bound so the general
  Bronze capture limit is not relaxed.
- Forward acquisition carries an explicit session acquisition_id in its
  Bronze scope and manifest. The exact Silver assessment and accepted
  source-record IDs are replay-verified before the RBI proxy resolver runs.
  The immutable session rate freeze is written through the existing owner
  connection and replayed unchanged after restart.
- All artifacts remain provisional and carry
  decision_eligibility_asserted=false. This is not source-authority
  certification, paper-loop integration, or live execution eligibility.

Focused adapter tests cover NSE standard and UDiFF-style headers, exact
underlying filtering, empty calendar coverage, Kite FUT-only selection,
normalizer-compatible payloads and stale quote rejection.

NSE publishes the daily F&O-MII contract master on its derivatives reports
page; its circular describes the daily website dissemination and file
nomenclature. The owner transport requests the exact session-date file from
the official archive and refuses previous-date fallback. Kite access is
configured through a pre-authenticated access token; owner scheduling
remains disabled by default until `medallion.native_surface.enabled=true`
is set.


The explicit acquisition/normalization entry points are
`acquire_and_normalize_nse_expiry_calendar` and
`acquire_and_normalize_kite_matched_forwards` in
`nse_quant.data_platform.native_surface_reference_pipeline`. They use the
existing first-write-only provider-reference Bronze ingestion, exact batch
verification/replay and append-only Silver normalizers. Each returns the
immutable Silver assessment revision and context hash needed to construct an
explicit `SilverAssessmentPin`. For NSE calendar replay, callers must pass
`NSEExpiryCalendarNormalizer()` as `calendar_normalizer` to the combined
RBI resolver; the generic calendar normalizer remains the default for other
already-supported JSON calendar sources.


## Native S2 surface recording — Medallion owner integration

The Kite stream's existing native option-chain capture is retained as-is:
snapshots are written to the bounded capture journal and imported into unified
Bronze only after the session is closed and its audit succeeds. The Medallion
owner selects the newest same-timestamp cohort for the configured underlying
and verifies every snapshot's session, segment, event, payload and audit pins.

For each new cohort, the owner:
- creates a cycle-specific matched-forward acquisition identity so each
  evaluation uses fresh Kite NFO futures observations;
- resolves calendar, fresh forward and RBI reference evidence from exact
  Silver assessment pins;
- replays the immutable session-frozen RBI rate and rejects a changed rate
  artifact or expiry coverage;
- assembles and persists the S2 surface through
  native_surface_recording.persist_medallion in the existing unified
  Medallion database, with an audited immutable observation ID;
- links the exact freeze ID/hash, underlying/session scope, RBI source record,
  methodology version, provisional quality status and rate artifact hash.

The owner retries for new cohorts on a 30-second cadence during the governed
NSE session. Since only closed and audited capture sessions are imported, the
actual surface latency includes the Kite capture-session lifetime and Medallion
ingestion. This is not a sub-second feed and does not change the operational
market-data writer, paper loop, decision eligibility or live execution policy.


## Historical observation acquisition architecture — Tranche 1 assessment

The consolidated source-backed inventory, current/target data-flow diagrams, typed observation-envelope proposal, family payload examples, evidence-based provider capability matrix, historical/live isolation design, Medallion mapping, recovery requirements and phased implementation plan are recorded in [Historical Market Observation Acquisition Architecture](HISTORICAL_MARKET_OBSERVATION_ACQUISITION_ARCHITECTURE.md).

The current `historical_acquisition.py` workflow remains a candle-specific compatibility implementation. Its deterministic partitions, bounded worker submissions, historical capture journals and owner-consumed Bronze handoff are reusable. Its persistence codec remains Kite-specific; its checkpoint resume does not yet reconcile sealed journals before provider calls; and its reported `gap_count=None` is unknown coverage, not completeness. The provider registry is explicit and vendor-neutral at selection time, but its capability metadata does not yet describe retention, field-level support, rate-limit scope, timestamp/revision semantics or coverage guarantees.

The architecture document is a Tranche 1 proposal only. No new observation schema, acquisition executor, provider adapter, runtime setting or persistence writer is implemented or authorized by this documentation update. Review and approve the contract before Tranche 2.

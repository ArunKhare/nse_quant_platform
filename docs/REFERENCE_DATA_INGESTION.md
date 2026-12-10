# Provider reference-data Bronze ingestion

Status: provider-neutral raw Bronze ingestion, exact-pinned Bronze verification,
provider-neutral Silver assessment, native reference normalizers and explicit
NSE expiry-calendar, Kite matched-futures and RBI 91-day auction adapters are
implemented. These adapters are not globally registered or automatically run;
source authority, operational scheduling and decision eligibility remain gated.

## Contract

Entry point:

`nse_quant.market_data.reference_data_ingestion.ingest_reference_data`

The service requires an explicitly registered provider advertising the requested
dataset with:

- asset class: `reference`
- acquisition mode: `reference`
- runtime protocol: `ReferenceDataProvider`

It accepts only a bounded, non-empty tuple of `ProviderPayload` records.
Every record must have a unique stable source-record ID, non-empty exact bytes,
an aware receipt clock, and an optional aware source-availability clock. If the
source-availability clock is supplied, it must not be later than the receipt
clock. The service validates the entire provider response before the first
Bronze write. The response is bounded to 10,000 records and 16 MiB aggregate
payload bytes; each individual payload must also respect the configured Bronze
payload limit. The immutable request scope is checked before calling the
provider, avoiding a redundant external fetch for a previously used scope.

## Retention and lineage

- Original provider bytes are written unchanged to Bronze event variants.
- `source_available_at` is retained as the Bronze source/exchange clock when
  supplied; it is not synthesized when absent.
- `received_at` retains the provider receipt clock.
- `source_record_id` is retained as both the source record identity and
  provider event identity.
- A bounded canonical manifest records provider, dataset, subject, request
  window, source IDs, byte lengths, payload SHA-256 hashes and source/receipt
  clocks.
- The append-only batch is audited and tagged `origin_kind=reference_import`.
- The source scope is first-write-only for provider + dataset + subject +
  requested time window. An identical scope cannot be silently overwritten or
  re-imported.

The returned receipt contains the batch and manifest fingerprints plus each
event ID, envelope hash, payload hash and source/receipt clocks.

## Explicit non-goals

This is a raw retention boundary, not a canonical reference-data model. It does
not parse vendor payloads, infer effective dates, normalize expiry calendars,
rates, forwards or corporate actions, reconcile multiple sources, establish
source authority, or publish Silver/Gold. It always returns
`decision_eligibility_asserted=False`.

A source-specific adapter must separately document licensing, coverage,
revision behavior, timestamp semantics, native format and authority. A
versioned dataset-specific Silver contract and approved source-selection policy
are required before the records can be used as research evidence or decision
inputs. Kite does not advertise this capability.

## Exact-pinned Bronze verification

`nse_quant.data_platform.reference_data_bronze_reader.read_reference_data_batch` verifies
one previously ingested batch using its exact `batch_key` and
`manifest_sha256` pins. It rechecks, in one Bronze read transaction:

- Canonical manifest bytes, hash, schema, provider/dataset/subject and deterministic scope
- Exact event count, source-record order, payload bytes and payload hashes
- Event IDs, canonical envelopes, envelope hashes and source/receipt clocks
- No conflicting variants for any event identity
- Batch fingerprint, retained input artifact and commit sequence bounds
- Original audit job command, scope/config fingerprint and complete successful state history

The reader returns the original provider bytes only after the entire batch verifies;
it never returns a partial batch. It does not decode payloads or infer source
availability, effective dates, authority, validity or eligibility. Later Bronze
appends do not invalidate an earlier batch merely because the global ingest
sequence advanced; the recorded batch sequence is checked against the append
history rather than incorrectly required to remain the latest sequence.

## Provider-neutral Silver assessments

`nse_quant.data_platform.reference_data_silver` adds the governed Bronze-to-Silver
assessment boundary without selecting a vendor or imposing one vendor's payload
format on every reference dataset.

A dataset-specific `ReferenceDataNormalizer` is explicitly supplied by the caller.
It owns decoding and semantic validation and must return exactly one ordered
`NormalizedReferenceRecord` for every source record. The Silver boundary enforces:

- Stable source-record linkage and record keys
- Explicit `ACCEPTED` or `QUARANTINED` disposition
- Canonical bounded JSON objects for accepted normalized payloads
- A short reason code and no normalized payload for quarantined records
- Aware effective-time bounds and unique record-key/effective-from pairs
- Exact normalizer identity/version and complete source-payload hash lineage

Each assessment is immutable and audited in Silver. The normalizer supports both
a dedicated Silver catalog and the unified Medallion owner catalog. In unified
mode, Bronze verification and Silver append use the same owner connection, so a
second writer is not opened against `medallion.duckdb`. A new normalizer version
creates a new revision and supersedes prior assessments for the same Bronze
batch and normalizer identity. A changed result under the same
normalizer version is rejected. The reader resolves supersession before returning
records, replays the exact Bronze batch and the exact normalizer version, and
requires complete normalized-byte equality.

This is a generic assessment framework, not a universal reference-data schema.
Each dataset still needs a reviewed normalizer, semantic quality rules and source
authority policy. No provider is selected by this implementation. No Silver
assessment asserts research/decision eligibility or publication.

In dedicated-catalog mode, the Silver assessment snapshot and Bronze replay are
separate database transactions and require owner-managed source snapshots. In
unified-owner mode, the Bronze read and Silver append share the Medallion owner
connection and its single-writer lock. This preserves exact lineage and
idempotent revision semantics without opening a second writer against the same
DuckDB file.


## Native surface dataset-specific normalizers

The native IV30 input normalizers are now implemented in
`nse_quant.data_platform.native_surface_reference_normalizers`:

- `expiry_calendar` — complete timestamped expiry-close snapshots.
- `risk_free_rate` — expiry-specific continuously compounded annual rates.
- `forward_observation` — independently observed underlying forwards.

They implement the existing `ReferenceDataNormalizer` protocol and retain
one-to-one source coverage through the generic append-only Silver assessment
and exact Bronze replay path. Invalid records are quarantined with reason
codes. Provider/source authority is intentionally not selected, no provider
configuration is enabled, and no Silver assessment is eligible by virtue of
normalization alone.

Raw payload contracts, clock consistency rules, output semantics and the
remaining source-authority/resolver gates are specified in
[`NATIVE_SURFACE_REFERENCE_NORMALIZERS.md`](NATIVE_SURFACE_REFERENCE_NORMALIZERS.md).


## Approved initial IV30 reference source policy

The approved initial source policy is documented in
`docs/NATIVE_INTRADAY_IV30_SOURCE_POLICY.md`. It selects NSE for expiry-rule
authority and the latest RBI-published 91-day T-bill primary auction cut-off
YTM as a session-frozen provisional flat proxy. The raw RBI observation must
be ingested through a distinct proxy-observation dataset/normalizer; it is not
an expiry-specific `risk_free_rate` record. The exact-pinned resolver applies
the versioned conversion and materializes the per-expiry rate map. The
existing direct expiry-specific rate normalizer remains unchanged.

The policy approval does not mean an RBI adapter is registered or scheduled.
The source adapters are explicit construction-time capabilities only; no
publication scheduler, Gold eligibility or decision eligibility is enabled.


## Explicit reference-provider adapters

The source adapters are implemented as explicit provider classes:

- `NSEExpiryCalendarProvider` downloads only the exact-session official NSE F&O contract master through `nse_contract_master_fetcher`.
- `KiteMatchedFuturesForwardProvider` captures observed NFO futures quotes and rejects stale or missing observations; it does not derive forwards from spot/parity.
- `RBI91DayTBillAuctionProvider` cross-checks the 91-day auction result against its matching official notice and retains the original response bundle.

Their HTTP calls and quote calls use the process-wide provider request limiter.
Provider-specific HTTP timeouts and matched-forward freshness are owned by
`market_data.reference`; the shared concurrency ceiling remains under
`market_data.acquisition`. Adapters can be constructed and selected explicitly,
but this does not register them globally, schedule capture, assert source
authority or grant research/decision eligibility. Those gates remain separate.

# Provider reference-data Bronze ingestion

Status: provider-neutral raw Bronze ingestion and exact-pinned Bronze verification
implemented; no provider or source authority selected.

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


# Workstream A — Monday 14 December 2026 market-data readiness

Status: implementation and pre-session validation in progress. This document is an
operational acceptance contract; a checked-in configuration or successful provider
login is not evidence that the live capture path is ready.

## Objective

Establish a controlled, provider-selected market-observation path for the configured
index and equity universe, required derivatives and canonical candle inputs, with
durable Bronze receipts and verified recovery. The Medallion store owner remains the
sole writer to the unified Medallion database. Capture workers write only sealed,
audited journals.

This workstream does not authorize live order execution, PaperLoop eligibility
changes, legacy retirement, or cutover of operational market-state publication.

## In scope

1. Provider selection, authentication and capability validation.
2. Canonical instrument universe, provider-native symbol/token resolution and
   subscription coverage.
3. Bounded worker count, in-flight requests, queue capacity, polling, retry,
   reconnect and resource ceilings.
4. Live spot, futures, options and provider-native 1m/daily candle acquisition.
5. Source observation, receipt, journal seal, audit job and Bronze ingestion receipts.
6. Source-to-Bronze count/hash reconciliation, duplicate and idempotency behavior,
   ordering, timestamp semantics and gap detection.
7. Disconnect, process restart, replay and checkpoint recovery.
8. Sole-writer verification and exclusion of legacy writers, sidecar stores and
   ungoverned publication paths.

## Architectural constraints

- Canonical symbols and asset classes identify platform instruments; provider-native
  trading symbols, quote keys, tokens, transport and rate limits belong to adapters.
- A provider must be selected explicitly for each required capability. No silent
  fallback, source mixing or provider substitution is permitted.
- Provider observations retain provider identity, native instrument identity,
  source/availability time, receipt time and immutable payload/provenance.
- Capture workers append to durable journals. They do not open the unified
  Medallion DuckDB for writes.
- The Medallion owner imports only clean, sealed, audited sessions and remains the
  sole unified-store writer.
- Bronze durability is not equivalent to Silver normalization, Gold publication,
  decision eligibility or trading readiness.
- No live order execution is enabled by this workstream.

## Pre-session universe check

Run after provider credentials are configured and before starting any subscription:

```powershell
uv run python scripts/validate_provider_universe.py
```

Acceptance:
- status is PASS only when every preflight assertion passes;
- failures return a non-zero process exit and identify the failed assertions;
- every configured index and equity resolves exactly once;
- every resolved provider token is positive and unique;
- every canonical symbol is explicitly classified as having one nearest unexpired future or no listed unexpired future;
- unexpected future mapping, token, or collision errors fail the preflight;
- at least one listed future resolves for the configured universe;
- all resolved futures tokens are positive and unique;
- no configured symbol is silently substituted or omitted.

The command is read-only. It does not start subscriptions or write capture data.

## Operational validation sequence

1. Confirm branch revision, settings parse, provider credentials and explicit
   capability selection.
2. Run the pre-session universe check and retain its JSON output.
3. Verify actual spot, futures and options subscription sets against the configured
   coverage matrix. Record unsupported capabilities as blockers; do not infer them
   from REST quote availability.
4. Verify canonical 1m and daily candle capture independently. Do not synthesize
   daily candles from ticks or minute bars.
5. Start the Medallion owner before capture ingestion is expected. Confirm owner
   process identity, unified database path and exclusive writer ownership.
6. Start only the approved capture process. Confirm live observations, monotonic
   acknowledgement sequence, durable count, sealed segment hashes and audit state.
7. Reconcile every sealed segment to Bronze receipts by session, segment, source,
   instrument, payload hash and record count. Verify retries are idempotent and
   conflicts fail closed.
8. Inspect each closed journal with the source-preserving capture health
   command before drain/reconciliation:
   `uv run python scripts/inspect/inspect_capture_health.py --session-dir data/medallion/bronze/journals/SESSION_ID --require-clean`.
   A clean result is a journal-integrity gate only; it does not prove source-event
   completeness or Bronze parity.
9. Run the read-only lock and sidecar inventory while both governed processes
   are active:
   `uv run python scripts/inspect/inspect_market_data_writer_ownership.py`.
   Require both OS locks to report HELD and review every unexpected sidecar DB.
10. After the capture session is closed and the owner has completed ingestion, stop
    the owner before opening the unified DuckDB read-only. Reconcile the session to
    its exact Bronze batch and session receipts:
    `uv run python scripts/inspect/reconcile_capture_bronze.py --session-dir data/medallion/bronze/journals/SESSION_ID`.
    Require status PASS, zero conflicting event IDs, exact segment hashes/counts and
    a successful session ingestion audit. The command does not perform ingestion or repair.
11. Simulate or inspect disconnect/restart recovery. The consumer already has a
    partial-segment interruption/replay test that proves a receipted segment is not
    decoded or appended again; run it with the full capture-consumer suite.
12. Inspect for legacy DB writes, sidecar databases and stale market-state publishers.
   Any unexpected writer is a NO-GO.

## Required evidence package

- Configured universe and provider-capability coverage matrix.
- Authentication and provider-resolution receipts.
- Spot/futures/options/candle subscription inventory.
- Capture session manifests, sealed-segment hashes and acknowledgement receipts.
- Audit job outcomes and source-to-Bronze reconciliation report.
- Duplicate/idempotency, ordering, gap and timestamp validation.
- Disconnect/restart recovery report.
- Unified Medallion writer-ownership and sidecar/legacy-writer exclusion report.
- Unresolved defects and explicit GO/NO-GO decision.

## Known implementation boundary at this revision

The live Kite stream resolves and subscribes every configured canonical index/equity
spot instrument, every nearest unexpired NFO future found for the canonical universe,
and the selected option-chain quote instruments. Symbols with no listed unexpired
future are emitted as explicit unsupported-capability outcomes; unexpected mapping,
invalid-token or token-collision errors stop startup. Spot, futures and option ticks
enter the same raw provider-observation journal and unified Bronze event table; the
canonical instrument identity is carried into the shared Silver market-observation
projection. Derivative identity now has explicit spot/futures/options integration-test
coverage through journal, Bronze and Silver. This is deterministic pipeline evidence,
not proof of complete live provider delivery.

The expanded durable capture subscription does not widen the existing decision-event
channel: it continues to publish only the selected primary spot and selected option
chain. Additional configured spots and supported futures are captured to the
journal/Bronze path, but PaperLoop consumption remains deferred under Workstream D.

The historical candle path has a Kite-specific Bronze codec and explicitly rejects
non-Kite providers. The universe validator verifies exact configured spot resolution
and classifies futures capability for every configured index/equity symbol. This
validates provider instrument-master resolution only; it does not establish quote
freshness, complete futures event delivery, or Bronze parity for the expanded live
subscription set.

## Futures observation identity and reconciliation — implemented boundary

The live callback submits every decoded WebSocket tick to the existing durable capture
journal. Before the WebSocket subscription starts, the stream now builds an explicit
token-to-canonical-instrument map for every subscribed configured spot, resolved
nearest future and selected option contract. Futures references include the canonical
underlying, FUT classification, expiry and provider token; option references include
underlying, expiry, strike, right and provider token.

The capture worker pins this subscription inventory once as
`instrument_manifest.json`. Its SHA-256 is recorded in the closed session manifest.
Sealed-session verification validates the manifest hash and checks every decoded tick
against the exact token-to-instrument binding. An unmapped token, altered instrument
reference, duplicate canonical identity or manifest mismatch fails closed. The
existing raw provider payload, payload hash, envelope hash, session/sequence identity,
exchange timestamp and receipt timestamp remain preserved.

The unified capture consumer imports the sealed session into
`bronze.event_variants` using the existing segment receipts and idempotent retry
contract. It validates decoded tick identity before Bronze append. The existing
`normalize_kite_session` projection now persists the canonical `instrument_ref`
alongside the numeric token and immutable source lineage in
`silver.market_observations`. Silver schema version 3 adds this field through an
additive migration from version 2; pre-existing observations retain a null
`instrument_ref` and are not retroactively assigned an unverified identity.
Spot, futures and option ticks remain in the same generic source-observation Silver
dataset; no parallel futures storage path was introduced.

The PaperLoop decision-event channel is unchanged: only the primary spot and selected
option chain continue to be published there. The broader journal/Bronze/Silver capture
does not change strategy eligibility, Gold publication authority or live-order
permissions.

### Expected-versus-observed instrument coverage — implemented boundary

The existing read-only `reconcile_capture_bronze.py` command now reconciles the
pinned token inventory in `instrument_manifest.json` against decoded tick
observations in the sealed journal, unified Bronze and
`silver.market_observations`. It does not create a parallel ingestion or
normalization path.

The report is instrument-grained and includes every manifest token, including
instruments with zero observations. For each token it records journal, Bronze and
Silver counts and the canonical instrument reference. Zero observations are reported
as `ZERO_OBSERVATIONS` with the interpretation
`NO_OBSERVATION_IN_SESSION_INACTIVITY_OR_DELIVERY_GAP_UNRESOLVED`; they are not
silently omitted and are not, by themselves, classified as provider delivery failure.
A separate session policy is required to decide whether a quiet instrument is
expected to trade or must be considered a coverage failure.

The reconciliation is source-pinned by the session ID, journal subscription-manifest
hash, sealed segment hashes and unified Bronze ingestion-manifest hash. It compares
the same decoded tick event identities across Bronze and Silver, and reports count
or identity mismatches without repairing or mutating either store. Historical
sessions without a live subscription manifest retain the legacy journal-to-Bronze
reconciliation behavior and explicitly report instrument coverage as unavailable.

This report establishes observed-data lineage only. It cannot prove that a provider
delivered every event, that a zero-observation instrument was inactive rather than
missed, or that a quote was fresh or executable. It does not change decision
eligibility, PaperLoop consumption, Gold publication authority or live-order
permissions.

### Remaining reconciliation limits

The report proves equality of observed decoded-tick identities and per-instrument
counts across the sealed journal, Bronze and Silver. Integration coverage exercises
spot, futures and option instrument references through this path, including the
canonical expiry/strike/right fields for derivatives. It does not prove that every
subscribed instrument emitted a tick during the session: a zero-observation outcome
remains ambiguous between inactivity and a provider delivery gap. It also does not
prove quote freshness or provider event completeness. A separate activity/coverage
policy and live-session evidence are still required before expanded futures coverage
can be accepted as operationally complete.

Focused local test/lint execution and live-session reconciliation have not yet been
confirmed for this revision. Do not treat this implementation increment as Workstream
A GO evidence.

## GO/NO-GO rules

GO for controlled market-data observation requires all required configured
capabilities to have explicit coverage, durable capture receipts, successful
source-to-Bronze reconciliation, restart recovery evidence, and confirmed sole
writer ownership.

Any missing required capability, unresolved duplicate/conflict, gap outside the
approved tolerance, failed durability acknowledgement, unexpected writer, or
unreconciled sidecar is NO-GO.

Workstreams D (PaperLoop consumer), E (plugin/evidence lifecycle) and F (full
Monday rehearsal) remain deferred and are not accepted by this document.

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
invalid-token or token-collision errors stop startup. Spot and futures ticks enter the
raw provider-observation journal, while dedicated normalized futures Bronze
reconciliation remains unverified.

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

## Futures observation identity and reconciliation — next implementation increment

The current live callback submits every decoded WebSocket tick to the durable capture
journal. The unified capture consumer imports the sealed session into
`bronze.event_variants`, and `normalize_kite_session` projects decoded tick payloads
into `silver.market_observations`. This is a general decoded-tick path, not a
futures-specific normalized dataset.

The current Silver projection retains the numeric provider token, source payload,
payload/envelope hashes, capture session and record identity, exchange timestamp and
receipt timestamp. It does not yet persist a source-pinned canonical instrument
identity or instrument classification for each observation. Therefore, the
subscription inventory cannot yet be reconciled independently against canonical
spot/futures/options identities at Silver level. Futures Bronze/Silver coverage is
not accepted as complete solely because a tick has a valid token or a Bronze receipt.

The next implementation increment must extend the existing journal/owner path rather
than introduce a parallel capture or storage path:

1. Bind each subscribed provider token to an explicit canonical instrument identity
   and instrument class before the WebSocket subscription begins.
2. Persist that identity with each decoded tick envelope while retaining the original
   provider payload bytes, token, timestamps, checksums, session/sequence identity
   and source provenance.
3. Validate the identity binding against the session's immutable subscription
   inventory during sealed-session verification and Bronze ingestion. Missing,
   ambiguous, duplicate or conflicting token bindings fail closed.
4. Persist the validated canonical identity and instrument class in the unified
   Medallion Silver observation lineage, with an explicit schema/version migration
   policy and immutable replay semantics.
5. Reconcile expected subscription tokens and canonical identities against sealed
   journal records, Bronze receipts and Silver observations. Report missing
   observations separately from exact retries and conflicting identities; do not
   infer source-event completeness from a clean journal or a successful Bronze
   receipt.
6. Keep the PaperLoop decision-event channel restricted to its existing primary
   spot and selected option-chain events. This increment does not change strategy
   eligibility, Gold publication authority or live-order permissions.

Acceptance requires focused tests for mixed spot/futures/options ticks, token mapping
mismatch, missing and duplicate mappings, token reuse/collision, segment rotation,
exact retry, immutable conflict, interrupted-session replay and reconciliation count
parity. Until those checks pass on the active branch, expanded futures observation
coverage remains unverified and Workstream A cannot claim a GO on that basis.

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

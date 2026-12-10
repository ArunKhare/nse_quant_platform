# Implementation and migration plan

> **Target-architecture supersession — charter v1.2.0 (2026-11-30):**
> This document records the Medallion foundation and several earlier
> implementation slices. Sections 9–10 below describe the transitional
> implementation: standalone native-IV30 Bronze/Silver stores and the
> three-store operational topology including `market_data.duckdb`. They are
> not the target persistence topology. The target is exactly three primary
> DuckDB databases: `medallion.duckdb` (Bronze/Silver/Gold schemas),
> `decisions.duckdb`, and `paper_orders.duckdb`.
>
> The target uses one Medallion store-owner process to serialize all writes
> to `medallion.duckdb`. `kite_stream` remains the sole capture owner and
> hands identified source observations through the durable intake journal.
> Existing native-IV30 and option-stream layer databases are consolidated
> without changing source pins, hashes, audit records or eligibility. The
> market-data database is transitional and is retired only after the approved
> migration, consumer cutover, replay, recovery and operational acceptance.
>
> The controlling documents are `docs/IMPLEMENTATION_CHARTER.md` v1.2.0,
> `docs/MARKET_DATA_MIGRATION_PLAN.md` and
> `docs/P1_IMPLEMENTATION_PLAN.md`. Where older work-package text below
> conflicts with those documents, the v1.2.0 target and migration contract
> take precedence. This notice does not itself authorize migration or cutover.


Status: MD-01 capture-side intake QA was user-confirmed on 2026-11-30. The
continuous single-writer journal-to-unified-Medallion consumer is implemented;
its target-environment QA is pending. This work does not change the transitional
operational market-data schema or authorize production cutover, decision-consumer
migration or live broker execution.

MD-01 integrates the existing `kite_stream` WebSocket callback with
`RawFrameJournalWorker`. The callback enqueues decoded provider tick objects to a bounded queue; a dedicated worker batches up to 256 events, writes
append-only JSONL segments and fsyncs them before writing per-batch durable
acknowledgement checkpoints. The queue capacity is 8,192. The audit job is
`capture.kite_decoded_ticks@1`, distinct from the byte-raw capture CLI. Each
envelope retains
the local capture sequence, receipt clock, optional exchange clock, provider
instrument token, decoded tick JSON and payload SHA-256. The payload format is
explicitly `kite_decoded_tick_json@1`, not a byte-exact raw WebSocket frame.

Queue overflow, serialization/persistence failure or shutdown timeout makes the
session non-clean and ineligible for automatic Bronze drain. Already accepted
records are drained when possible; failure state and submitted/durable/pending/
rejected counts are exposed in the existing stream status and published
operational snapshot. Tick JSON serialization, disk writes and fsync do not
run on the WebSocket callback.
The existing operational market-data writer remains separate and continues its
transitional role. `kite_stream` does not open `medallion.duckdb`.

The continuous consumer is implemented in
`nse_quant.data_platform.medallion_capture_consumer` and launched by
`scripts/run_medallion_store_owner.py`. It polls
`medallion.bronze.root_path/journals`, verifies sealed segments and acknowledgement
coverage, then reads the session audit ledger read-only and requires the capture
job to be SUCCEEDED. Active sessions are ignored; failed, empty, malformed or
unaudited sessions are not ingested.

The owner is the only process that opens `medallion.root_path/medallion.duckdb`
for writes. A cross-platform OS advisory lock under the database root rejects a
second owner and is released automatically when the process exits. Bronze,
Silver, Gold and audit schemas are permitted in this unified target; unrelated
schemas are rejected. Each segment is appended using a deterministic key pinned
to session ID, segment filename and SHA-256. The Bronze batch receipt is the
durable restart checkpoint: already committed segments exact-retry without
duplicate observations, while remaining segments resume. Parent/child audit jobs
and content-addressed manifests record the ingestion. Exact acknowledgement
checkpoint bytes are also preserved as immutable manifests, with record ranges,
segment references and `data_durable_at` retained in the session plan. A durable
session receipt prevents historical sessions from being repeatedly reprocessed.
Conflicts remain preserved
and are reported; they do not grant Silver or decision eligibility.

The long-running owner holds its lock and writable DuckDB connection for its
lifetime. Use `--once` for a bounded operator pass. The legacy `drain_capture`
command remains a transitional dedicated-Bronze utility and must not be run as
a second writer against the unified Medallion file. Consumer QA and sustained
Windows crash/restart acceptance remain pending; no production cutover is
authorized by this implementation.


## 1A. Bounded payload capacity

The configured payload limits are per-write memory guardrails, not estimates of
the machine's total storage capacity. The standard Bronze policy permits a
4 MiB maximum for one event and a 256 MiB aggregate for all event payloads plus
the immutable input artifact in one append batch. The aggregate check runs
before the write transaction, alongside the existing event-count and
per-event checks. The maximum configurable per-event limit is 64 MiB and the
aggregate limit is capped at 2 GiB; the aggregate must be at least as large as
the per-event limit.

Silver's configured revision ceiling is 8 MiB by default (bounded to 256 MiB).
The native option-chain Silver projection checks the exact source snapshot
revision bytes against this setting before decoding or preparing normalized
quote rows. Source-link and original-first-write requirements remain enabled.

The captured-RV historical import has a separate, explicit 16 MiB per-snapshot
bound and 512 MiB aggregate import budget. This exception is limited to the
audited historical migration path; it does not raise the live Bronze capture
default. The owner should still be run with bounded worker concurrency and
monitored for peak resident memory because serialization, DuckDB buffers and
prepared row objects add overhead beyond raw payload bytes.

## 1. First patch: implemented boundaries

New package: nse_quant.data_platform.
- contracts.py: immutable dataset contracts, layer-policy/metadata validation,
  canonical JSON and SHA-256 fingerprint.
- audit.py: explicit audit schema initialization, immutable same-version contract
  registration, append-only job/event API, parent linkage and lifecycle validation.
- inspect CLI: explicit --db, read-only connection, no initialization.
- tests: real disposable DuckDB tests, no project-store substitution.

Foundation tables live in medallion_audit schema:
- schema_versions(version PK, applied_at)
- dataset_contracts(dataset_name + contract_version PK, fingerprint, JSON, registered_at)
- jobs(job_id PK, parent, command, actor, scope_ref, code revision, config hash, created_at)
- job_events(job_id + event_index PK, state, recorded_at, reason_code)

Only schema version 1 is accepted. Future migrations require reviewed versioned
migration scripts. CREATE IF NOT EXISTS is not a complete schema drift validator;
pre-existing unexpected object definitions still require validation before production.

Job metadata uses identifiers, not arbitrary arguments or exception text. A failed
operation records a reason code. Full diagnostic logs must have their own redaction
policy and are not implemented here. Callers must not put secrets in identifier fields.

The single-owner API lock protects one ledger instance only. It is not interprocess
locking, an authorization mechanism, or a tamper-proof ledger. Caller owns connection.
Do not share it with other writer instances or an outer transaction. No update/delete
methods are exposed, but direct SQL remains possible with database access.

execution() records RUNNING -> SUCCEEDED for simple operations; publication jobs must
explicitly mark STAGED -> VALIDATED -> PUBLISHED inside it. State transitions do not
prove an artifact was actually published. Output manifests, command-specific success
requirements, crash reconciliation, counters, worker identities and fencing remain
future work. Do not mark terminal states manually inside execution().

## 2. Apply the bundle

Review new namespace and files against local HEAD before extracting. The repository
snapshots did not establish whether a local data_platform package already exists.
Do not overwrite local files with the same names without review.

Extract src/, scripts/, tests/ and docs/ into the repository root. No dependencies
are added: the project already requires Python >=3.12, DuckDB and pytest for development.
No initializer runs on import or read-only inspection.

Run locally:

    uv run pytest tests/data_platform/test_foundation.py -q
    uv run pytest tests -q
    uv run ruff check src/nse_quant/data_platform scripts/inspect/inspect_medallion_audit.py tests/data_platform
    uv run mypy
    git diff --check

Example in a disposable in-memory DB (not the live store):

```python
import duckdb
from nse_quant.data_platform.audit import AuditLedger

conn = duckdb.connect(":memory:")
ledger = AuditLedger(conn)
ledger.initialize()
job_id = ledger.plan_job(
    command_name="test.foundation", actor_id="developer",
    scope_ref="reviewed-scope-1", code_revision="your-commit",
    config_hash="your-sanitized-config-hash",
)
with ledger.execution(job_id):
    pass
conn.close()
```

For an existing closed audit database:

    uv run python scripts/inspect/inspect_medallion_audit.py --db path/to/audit.duckdb

Do not open an active writer's database from an unrelated inspection process; use a
closed snapshot or the future owner-service API. No live-data smoke command is provided.

## 3. Work packages and dependencies

A1 (this bundle): contracts + audit primitives + architecture + seed inventory.
A2: complete local command discovery, command registry, immutable scope manifests,
    write-mode validation, planned change counts, runner integration, monitoring.
FS1: append-only capture journal, observation IDs, acquisition manifests, retry/conflict
     policy, durable checkpoints, source ownership and backup/restore tests.
FS2: Silver normalization and revision model, stable instruments, quality/quarantine,
     timestamp/session contracts, immutable input snapshots.
S1: full-key IV/Greek mutation fixes; source-preserving ATM history; NIFTY bootstrap
    guard. Until migrated, prohibit unsafe maintenance against the active database.
FS3: Gold feature definitions/builds, input lineage, coherent IV/Greeks, staged validation,
     transactional publication and outbox/reconciliation.
S2: source-aware candle rebuilds, scoped completed-session RV, warm-up handling and
    explicitly versioned analytical formula corrections.
FS4: availability-aware retrieval, invalidations/TTL, decision bundles, exact replay.
E1: artifact manifests, unique staging names, validation, versioned publication,
    explicit active-policy promotion and symbol isolation.
R1: consolidate acquisition/orchestration, migrate callers, retire unused entrypoints.
OPS1: performance, failure injection, retention, disaster recovery and runbooks.

A1 is not a prerequisite to emergency guards in S1: ship targeted safety fixes early,
but keep their behavior changes separate from structural refactors.

## 4. Legacy migration

1. Stop uncontrolled maintenance writers; schedule a consistent backup under the
   database ownership model. Verify restore before schema changes.
2. Record local commit and full script/database inventory. Do not infer local state
   from archived Project Files or prior wrapper deletion discussions.
3. Assess historical mutations and classify provenance unknowns explicitly.
4. Import legacy datasets without claiming pristine Bronze provenance.
5. Begin genuinely raw ingestion at an explicit cutover/checkpoint.
6. Dual-build new derived versions without changing strategy consumers.
7. Compare outputs and investigate differences; freeze golden datasets.
8. Switch consumers under an approved feature-set version with rollback.
9. Disable legacy writers; retain original snapshots and exact decision evidence.
10. Delete wrappers only after repository and external scheduler reference audit.

## 5. Analytical changes requiring separate versions

- IV price policy, rate source, expiry instant and year basis alignment.
- Daily RV units/scaling and completed-session definition.
- Spot VWAP session reset, return boundaries and warm-up contract.
- Butterfly formula, IV/skew threshold units, tenor-pair aggregation.
- Regime full-sample vs point-in-time thresholds and availability timestamps.
- Replay timezone, run selection and original-vs-recomputed analytics.

Correcting code does not authorize overwriting old published builds.

## 6. Required transaction/publication design

A domain build commits staged rows, validation result, publication record and an audit
intent/outbox in one owner transaction where supported. An audit relay appends the
cross-job execution record. Reconciliation resolves a committed domain publication
whose audit delivery was interrupted. File builds use immutable versioned destinations
plus verified manifests; promotion is a separate audited pointer change.

No multi-resource transaction is implied by the A1 execution context manager.
On exception it records failure; the job must roll back/stage-clean its own domain work.

## 7. Acceptance gates

- Append preservation and exact retry/conflict tests.
- Scope/key/source/run isolation and historical version coexistence.
- Failure leaves prior published data intact.
- Future input/corrections cannot affect earlier as-known-at results.
- No invalidation resurrection or cross-expiry/run mixing.
- Boundary-aware bars/sessions, warm-up parity and deterministic calculations.
- No credentials in audit and no unregistered production mutation/export commands.
- Independent backup restore; crash/restart/outbox reconciliation.
- Load, memory, disk-full, retention and concurrent ownership tests.
- Exact consumed bundle replay and shadow-live comparison.

Production release requires explicit latency/freshness, RPO/RTO, volume, retention,
operating-environment and responsible-owner decisions. These are currently unresolved.

## 8. Suggested commit for this foundation

    feat(data-platform): add medallion contracts and audit foundation

Do not describe this commit as a completed feature store or production migration.

## 9. Native IV30 dedicated stores — transitional implementation (P0.1)

The native option-surface IV30 path now has an explicit connection-lifecycle
boundary in `nse_quant.data_platform.native_iv30_store`.

- Bronze database: `medallion.bronze.root_path/native_iv30/option_chain_bronze.duckdb`.
- Silver database: `medallion.silver.root_path/native_iv30/surface_silver.duckdb`.
- Both Medallion layers must be enabled. The paths are resolved independently;
  the stores are not attached to the legacy monolithic database.
- `NativeIV30StoreOwner.initialize(actor_id, code_revision)` is an explicit,
  idempotent startup operation. It initializes the existing Bronze event/audit
  foundation and the audited Silver surface recording schema. It does not run
  on import or when a reader is opened.
- Writer and reader context managers own connection lifetime. Each store is
  serialized by a process-local lock; the owner rejects use after process fork.
  DuckDB's file locking remains the cross-process writer exclusion mechanism.
- Readers are opened read-only and never create missing database files. A new
  owner instance can reopen both databases after process restart.
- `provider(observation_id, expected_sha256)` exposes only the existing
  exact-pin replay provider. It does not discover a latest observation, select
  a fallback, or assert decision eligibility.

This slice deliberately does not wire provider capture into `kite_stream`, does
not select or promote a surface observation automatically, and does not change
the paper-loop's existing explicit provider injection. Those steps require the
capture/provenance and operational acceptance gates described in the IV30
implementation charter. India VIX, near-expiry ATM IV and the configured
risk-free model parameter are not substitutes for pinned native surface inputs.
Live order execution remains disabled.

Focused tests cover dedicated database separation, schema initialization,
read-only reader roles, missing-store behavior and reopening through a fresh
owner instance. These tests must be run in the target local environment before
this slice is considered validated.

## 10. Three-store operational ownership — transitional implementation (P0)

The operational runtime uses three independent DuckDB write domains:

- `market_data.duckdb`: the Kite capture process owns writes. The paper loop
  consumes a validated immutable market-state snapshot/read model; it does not
  become a second market-data writer.
- `decisions.duckdb`: the paper decision loop owns decisions, gate outcomes,
  risk decisions and decision evidence.
- `paper_orders.duckdb`: the paper decision loop owns order, strategy-position,
  leg-position, exit and post-trade records.

The paper-loop entry point opens the decisions and paper-orders stores through
their role-specific factories. The Kite stream opens the market-data store
through its role-specific factory. In normal published-market-state mode, the
paper loop reads the captured market-state snapshot and its pinned Parquet
history through a read-only facade rather than opening the market-data writer
database.

`DecisionLoop` now rejects a partially configured split-store mode, aliased
database connections, and decisions/paper-orders adapters with the wrong
schema roles. This prevents silent fallback of a missing operational write
store to the market-data/read-model adapter.

This is an ownership-boundary guard, not completion of the full three-store
migration. It does not prove process-level authorization, Quack production
integration, crash recovery, cross-process concurrency, backup/restore, or
end-to-end operational acceptance. Legacy single-store mode remains available
for research, replay and compatibility paths; it is not an approved Stage D
paper-loop cutover path. Those remaining criteria must pass before cutover.

## 11. Paper-order lifecycle atomicity and restart recovery (P0)

The paper-orders database is the authoritative lifecycle store. The in-memory
`PaperBroker` is a paper-fill simulator; its in-memory order/position lists are
not used to reconstruct the strategy book. Open strategy positions and their
legs are reloaded from `PositionRepository` on each decision-loop cycle, so a
new process uses persisted state rather than assuming the previous broker
instance survived.

Position lifecycle writes now use repository-owned transactions:

- A simulated fill, its order row, the strategy-position parent and every leg
  are committed as one transaction. A partial leg-write failure rolls back
  the order and the entire position.
- Parent and leg marks are written together. A failed mark update cannot leave
  a subset of legs at a newer valuation than its parent record.
- Parent closure, all leg closures and the post-trade review are committed
  together. A failed review write leaves the persisted position open rather
  than partially closed.
- Nested lifecycle operations share the outer DuckDB transaction; they do not
  independently commit. An inner failure marks the outer transaction rollback-only,
  even if application code catches the inner exception.

The paper-loop entry point now closes already-opened stores and removes its
isolated replay directory if initialization fails partway through. Normal
shutdown attempts all store closes even if the final notification fails, and
the process returns a non-zero exit code after a loop failure.

Focused regression tests cover partial multi-leg fill rollback, partial-mark
rollback, closure rollback, nested rollback-only behavior, and reopening the
dedicated paper-orders database in a fresh store
owner with all open legs and original proposal metadata intact. These tests
are implemented but remain unvalidated until executed in the target
environment. This does not claim external-broker reconciliation, multi-process
paper-loop leader election, or live execution support.

## 12. Paper-loop process ownership and startup reconciliation (P0)

The operational paper loop now acquires an OS-backed, non-blocking process lock
before opening its operational stores. The lock is scoped to the canonical
paper-orders store path, so two processes targeting the same paper book cannot
run concurrently. Isolated replay mode uses temporary databases and does not
claim the operational lock.

The lock file is persistent by design; file existence is not interpreted as
ownership. The kernel lock is authoritative and is automatically released on
normal process exit, termination or crash. A small owner record (PID, host,
owner ID and acquisition time) is diagnostic only. It is not a lease, a
heartbeat, or an authorization token. A subsequent process may acquire the
same lock file after the previous process has exited; no unsafe stale-PID
deletion or timeout-based takeover is used.

After opening the paper-orders database and before starting the decision loop,
startup reconciliation performs a read-only consistency check across:
- every filled paper order and its unique strategy-position parent;
- every strategy-position parent and its filled-order record;
- every leg and its parent identity, proposal, strategy and lifecycle status;
- non-empty leg sets and their count against the retained original proposal;
- the original proposal metadata and its proposal identifier.

Any mismatch blocks startup with explicit reconciliation error codes. The
reconciliation path does not create, delete, repair, infer or re-open records.
This is deliberate: a partial or ambiguous historical book requires operator
investigation against retained evidence, not automatic repair.

Regression coverage includes a second OS process being rejected while the
owner holds the lock, successful reacquisition after normal release and forced
process termination, idempotent release, a complete fill passing reconciliation,
and orphaned filled orders and leg/parent status mismatches failing
reconciliation. Run the target-environment quality gates
before treating this work package as validated. This remains a paper-only
process boundary; live execution is disabled.

## 13. Optional Quack snapshot-serving boundary (P1)

The Quack adapter remains opt-in and is not a replacement for the operational
DuckDB owners or the immutable market-state/Parquet publication contract. Its
current scope is deliberately narrow: a dedicated in-memory DuckDB service
publishes one validated market snapshot slot and exposes it to independent
readers over loopback Quack transport.

The boundary now enforces:
- publisher connection use by the creating process and thread;
- reader-session use by the creating process and thread, with explicit close;
- loopback-only endpoint validation and high-entropy bearer-token shape;
- exact server-side SQL authorization for the single snapshot-read query;
- bounded DuckDB memory and thread settings before Quack service startup;
- transactional snapshot replacement, strict capture-time advancement and
  validation before commit.

The real integration suite is opt-in via `NSE_RUN_QUACK_INTEGRATION=1`. It
starts a temporary Quack server in a spawned process, verifies progress across
multiple concurrent reader processes, rejects unauthorized SQL and wrong
tokens, verifies authorized reads remain available after rejected requests,
and checks orderly service shutdown. It never opens operational database files.

This is adapter-boundary hardening, not operational service cutover. The
integration test must be executed on both supported Windows and Linux
environments with the real installed extension before enabling the service
from any application runner. The actual capture, paper-loop, dashboard and
research entry points still require explicit migration and concurrency
acceptance. If Quack is unavailable, callers must not silently open a
writer-owned DuckDB file as a fallback.

Redis remains optional and non-authoritative. Both `kite_stream` and
`paper_loop` publish an expiring `process_heartbeat_v1` status only when
`REDIS_URL` is configured (install with `uv sync --extra redis`). Heartbeats
include process/run identity, status and UTC update time; they carry no market,
decision, order or position state. Kite uses a 90-second TTL; paper-loop TTL is
derived from its loop and market-closed wait intervals.

RD-02 moves Redis connection setup, PING, SET and client close to a dedicated
process-owned background worker. Application loops submit statuses through a
bounded, non-blocking latest-status queue; slow Redis operations therefore do
not hold up capture or decision evaluation. The worker creates, uses and closes
its client on one thread. Startup or write failure disables telemetry for that
process without changing market capture or paper decisions. Shutdown submits
the terminal status and joins the worker for a bounded interval. The optional
Redis extra remains outside the core dependency set. Redis is not used for
locks, replay, trading state or decision authority.

The real Redis integration test is opt-in and verifies status publication and
TTL against the configured service. Run the Quack and Redis integration suites
explicitly on each supported OS before considering either adapter operational:

    NSE_RUN_QUACK_INTEGRATION=1 uv run pytest -q tests/market_data/test_quack_snapshot_integration.py
    NSE_RUN_REDIS_INTEGRATION=1 uv run pytest -q tests/ops/test_redis_heartbeat_integration.py

On Windows PowerShell, set each environment variable with `$env:NAME="1"`
before invoking its command.

RD-03 adds an operator-invoked, read-only process-health observer at
`src/nse_quant/ops/redis_health.py` and
`scripts/inspect/redis_process_health.py`. It inspects only the existing
heartbeat namespace using SCAN, GET and TTL. It classifies process heartbeats
as HEALTHY, STARTING, STALE, STOPPED or FAILED and aggregates discovered
processes by role. Missing-role reporting requires explicit repeated
`--expected-role` arguments; it never assumes a process inventory. An empty
namespace without expected roles is reported as NO_EXPECTATIONS, not HEALTHY;
scans are capped at 1,000 keys. Redis connection failure is reported as
REDIS_UNAVAILABLE, distinct from missing processes. With no `REDIS_URL`, the
CLI reports DISABLED.

This is operational observability only. It does not mutate Redis, restart
processes, alter heartbeat cadence, or affect strategy/evidence/order
eligibility. Target-environment QA/tests were user-confirmed on 2026-11-30.

RD-04 makes the optional heartbeat worker resilient to Redis outages without
placing Redis on the trading critical path. Connection and heartbeat-write
failures are retried only by the worker thread, using interruptible exponential
backoff from 1 second to a 30-second cap. Backoff resets after a successful
reconnect. The one-item latest-status queue remains bounded; after reconnect
the worker republishes the current process status rather than replaying stale
updates. Worker state, last error type and reconnect-attempt count are exposed
locally, and failure/recovery transitions are logged.

The application threads only enqueue status and never wait for Redis. Redis
failure therefore degrades telemetry, not market capture, decision/risk
evaluation or broker order handling. Shutdown is bounded and terminal status
is best-effort if Redis is unavailable. This is not application-process
restart/failover, order repair, process-lock coordination or trading
eligibility. RD-04 target-environment QA remains pending.

## 14. Quack serving for exact Gold feature bundles (P1)

The first Gold-serving adapter is deliberately limited to the existing
`gold_decision_bundle@1` output of `retrieve_gold_feature()`. It does not
expose arbitrary Gold SQL, all Gold tables, or arbitrary Parquet paths.

The serving flow is explicit:

1. The publisher can call `publish_from_gold()` with a separately opened Gold
   reader connection, underlying and exact decision-time cutoff. This method
   invokes the existing `retrieve_gold_feature()` API itself and fails closed
   when no feature is available. The lower-level receipt method is retained
   for controlled tests and exact receipt hand-off.
2. `GoldFeatureSnapshotPublisher` validates the receipt schema, feature-set
   version, underlying, aware availability timestamps, Bronze/Silver/Gold
   SHA-256 lineage pins, canonical bundle hash and false decision-eligibility
   flags.
3. The validated receipt is copied into a dedicated in-memory DuckDB slot.
   Replacement is transactional and read-back checked; the publisher owns the
   connection in one process and thread.
4. `serve_gold_feature_snapshot()` enables only the exact
   `SELECT payload FROM gold_feature_snapshot_slot WHERE slot = 1` query.
   The existing Quack loopback/token boundary, bounded memory/threads and
   process/thread-owned reader sessions remain in force.
5. A reader revalidates the complete receipt and bundle hash after transport.

The slot is a replaceable serving pointer, not the artifact store. The
hash-pinned Gold bundle remains the immutable evidence object; the Gold owner
database remains authoritative. The adapter never opens or attaches a Gold
writer database, never writes back to Gold, never falls back to a local writer
file, and does not make a candidate into a published or decision-eligible
artifact. The v1 `decision_eligibility_asserted` value remains false.

The adapter is not wired into the paper decision loop, dashboard or research
runners. It is an opt-in serving primitive for independent analytical
consumers. The current Gold quote-price builds remain unpublished candidates
and are not eligible inputs to this adapter. Generic Gold table/Parquet serving
requires a separate, versioned publication manifest and must not be inferred
from this narrow bundle contract.

Focused tests cover exact receipt validation, immutable bundle hash checking,
atomic slot replacement, process/thread ownership and reader revalidation.
The real Quack integration suite now also exercises the Gold query allowlist
and rejects table scans and mutations. Run both focused and real integration
tests locally before treating this slice as accepted.


## 15. Versioned decision-eligibility contract (P0 safety / forward compatibility)

Decision eligibility is an immutable assertion attached to a versioned artifact,
not a mutable property that a serving adapter, consumer, or operator can grant.
The current `option_chain_features@1`, `gold_decision_bundle@1` and
`research_option_chain_observations@1` contracts permanently require
`decision_eligibility_asserted=false`. Historical v1
artifacts and exact replays retain that value; they are never upgraded in place.

The shared validator in `data_platform.decision_eligibility` separates the
version-independent assertion/evidence rules from version-specific policy:

- A false assertion is valid without an eligibility policy and remains the
  default for new/unapproved contract versions.
- A true assertion for any v1 contract is rejected unconditionally, even
  when a future policy object is supplied.
- A future contract version may assert true only when the consumer supplies a
  trusted, independently configured `EligibilityPolicy` whose contract,
  policy ID and policy version match the artifact.
- The policy defines the exact required acceptance gate IDs. Each gate must
  have one evidence record with a stable evidence ID, SHA-256 content pin,
  timezone-aware verification timestamp no later than the assertion time,
  and a verifier identity. A trusted consumer-supplied evidence-verifier callback
  must independently resolve/verify every evidence ID against its SHA-256 pin;
  a missing verifier, false result or verifier exception fails closed. Evidence
  IDs cannot be reused across gates. Duplicate/missing gates, future-dated
  evidence, malformed pins and policy mismatch
  also fail closed.
- The artifact cannot self-register a policy or choose a different policy
  definition. Policy registration/approval remains an explicit trusted-code
  and governance action, not a payload-controlled capability.

This is a forward-compatible validation primitive, not approval of a v2
contract, not evidence that any gate has passed, and not a decision-eligibility
promotion. No v2 policy is registered by this change. The current native IV30
calibration requirement (423 complete sessions), pinned expiry/forward/rate
inputs, replay, freshness, provenance and independent operational acceptance
gates remain unchanged. The configured 7% rate remains a model parameter, not
live market-rate evidence. Paper trading remains the only permitted execution
mode; live order execution remains disabled.

When a future eligible contract is introduced, it must define its own immutable
schema/version, embed the policy identity and evidence manifest in the hashed
artifact, register the trusted policy independently, and add consumer-specific
eligibility enforcement. Quack validates and transports the assertion/evidence;
it does not grant eligibility. Research consumers must explicitly distinguish
exploratory use of non-eligible evidence from decision-authorized use.


## 16. Research Gold historical option-chain observations (P1 foundation)

The historical option-chain research contract is distinct from
`gold_decision_bundle@1` / `option_chain_features@1`. The decision bundle
contains one point-in-time feature record; it is not a historical chain dataset
and must not be passed to the IV-surface/term-structure research functions as
though it contained strike/expiry observations.

`data_platform.research_gold_option_chain` materializes
`research_option_chain_observations@1` from the governed
`silver.option_stream_revisions` and `silver.option_stream_observations`
tables. The artifact preserves the historical observation fields used by
Research (timestamp, underlying, expiry, strike, CE/PE, spot, LTP, bid/ask,
volume/OI, IV and Greeks), plus source ordinal, Silver revision and Bronze
snapshot/capture/envelope/recording/source-label lineage.

Contract and safety properties:

- The Silver input must be an independently opened, file-backed read-only
  connection. The Gold writer must be a distinct file-backed DuckDB database.
  The builder does not attach or write to Silver.
- Artifact identity is deterministic over contract version, underlying,
  requested date range and the exact sorted Silver revision IDs. The payload
  pins every source revision, its context hash, Bronze lineage and recorded
  availability time.
- Only `quality_status='VALID'` observations are included. Quarantined counts
  are retained in the manifest; quarantined rows are not silently repaired,
  imputed or promoted. Missing IV/Greeks remain missing.
- The artifact is canonical JSON, SHA-256 pinned, size bounded, inserted
  transactionally, read-back verified and immutable. Each build has a
  `medallion_audit` job tied to artifact ID and digest; retrieval verifies the
  complete PLANNED → RUNNING → STAGED → VALIDATED → PUBLISHED → SUCCEEDED audit sequence. An exact retry is
  idempotent; a changed payload for the same artifact identity is a conflict.
- Retrieval requires the exact artifact ID and SHA-256 and enforces
  `available_at <= as_of`. It does not select an implicit latest artifact.
- Exact replay rebuilds from the artifact's original Silver revision IDs, not
  from whichever revisions happen to be latest at replay time. A missing or
  changed source revision fails replay.
- Derived IV-surface, term-structure and skew metrics are deliberately not
  embedded in this raw-observation contract. They require a separate immutable
  analytics contract with explicit formula versions and exact replay; this
  prevents formula changes from mutating the historical observation evidence.
- `research_option_chain_observations@1` carries
  `decision_eligibility_asserted=false`. It is an analytical evidence artifact,
  not a decision authorization or publication promotion. A future eligible
  Research contract requires a new immutable version and the trusted,
  version-aware eligibility policy/evidence-verifier mechanism in section 15.

This slice establishes the Research Gold contract, immutable materialized
artifact, point-in-time retrieval, exact replay and a dedicated Quack serving
boundary. The Quack service exposes only the fixed
`SELECT payload FROM research_gold_option_chain_slot WHERE slot = 1` query;
its reader revalidates the artifact, lineage manifest, availability timestamp
and hash after transport. The service is opt-in and is not wired into
`ParquetWarehouse`, the Dash dashboard or the daily research runner. Consumer
migration remains separate acceptance work; no consumer may infer historical
observations from the existing decision feature snapshot.


Research Gold focused validation (from the repository root):

    uv run pytest -q tests/data_platform/test_decision_eligibility.py tests/data_platform/test_research_gold_option_chain.py tests/data_platform/test_research_gold_quack.py

Real Quack authorization acceptance uses only temporary in-memory DuckDB
instances and requires explicit opt-in:

    $env:NSE_RUN_QUACK_INTEGRATION="1"
    uv run pytest -q tests/market_data/test_quack_snapshot_integration.py

Run the full repository quality gates before consumer migration:

    uv run ruff check .
    uv run mypy
    uv run pytest -q


## Research Gold Black-76 analytics integration

The canonical Black-76 implementation already exists in
`src/nse_quant/analytics/constant_maturity_inputs.py` as
`constant_maturity_black76_inputs_v1`. It calculates European option prices,
solves IV from two-sided premiums, derives undiscounted forward delta, and
builds constant-maturity IV30/IV90 and 25-delta risk-reversal inputs. The
native S2 recording path pins calendar, forward and rate artifacts and replays
the resulting surface bundle.

Research Gold analytics must reuse this canonical kernel and evidence bundle;
a parallel Black-76 implementation is prohibited. The Research Gold raw
observation artifact does not itself establish the independent expiry-calendar,
forward or rate evidence needed by the model. A Gold analytics builder must
therefore require exact pinned calendar/forward/rate evidence, preserve source
availability and observation timestamps, and fail closed when evidence is
missing, stale, future-dated, conflicted or not replayable. It must not
substitute spot for forward or configured risk-free-rate parameters for rate
evidence.

The Gold analytics artifact is a separate immutable, audited contract that
pins the exact raw Research Gold artifact and all Black-76 evidence inputs.
Its Quack boundary is read-only and non-authoritative. The existing native IV30
calibration and independent decision-eligibility gates remain unchanged.


The first Research Gold adapter slice is
`data_platform.research_gold_black76`. It takes one exact retrieved raw
Research Gold artifact and one explicitly selected snapshot timestamp, then
reconstructs premium points only from the original retained option-quote
payload. It requires the original exchange/trade timestamp and receipt
timestamp; it does not substitute the Gold row's materialization timestamp.
Calendar, forward and rate artifacts must each be supplied as exact canonical
bytes with SHA-256 pins. The adapter delegates pricing, IV, forward delta,
maturity interpolation and replay to the existing canonical Black-76
`constant_maturity_inputs` and `surface_evidence_bundle` implementations.
Unsupported historical payload shapes, missing clocks, missing expiries,
stale/future evidence, incomplete maturity brackets and mismatched hashes fail
closed. The deterministic adapter is now paired with
`data_platform.research_gold_black76_store`, which initializes a dedicated
`gold.research_black76_surface_artifacts` table in the existing Gold database.
Publication first replays and validates the candidate, then writes the canonical
artifact transactionally with readback verification and the standard
PLANNED → RUNNING → STAGED → VALIDATED → PUBLISHED → SUCCEEDED audit lifecycle.
Artifact identity is immutable; an exact retry is idempotent and a conflicting
payload is rejected. Retrieval requires exact artifact ID and SHA-256, verifies
the publication audit and artifact replay, and enforces
`available_at <= as_of`. Exact analytics replay requires the exact raw Research
Gold source artifact and its SHA-256; calendar, forward and rate evidence are
reconstructed from the retained bundle and checked against their original pins.
The adapter also rejects a raw Research Gold artifact whose own availability
clock is later than the requested surface snapshot.

The durable v1 artifact remains research-only with
`decision_eligibility_asserted=false`. This is not native IV30 calibration
evidence and does not authorize strategy decisions. The Quack serving boundary is implemented in
`data_platform.research_gold_black76_quack`. The publisher retrieves the exact
audited artifact from a separately opened read-only Gold connection using
artifact ID, SHA-256 and `as_of`; it does not accept an arbitrary Gold table
scan or open the Gold writer database. The receipt is revalidated for canonical
serialization, immutable identity, evidence pins, bundle hash and canonical
Black-76 replay before it enters the dedicated in-memory
`research_black76_surface_slot`. Replacement is transactional and readback
verified. The Quack authorization allowlist exposes only
`SELECT payload FROM research_black76_surface_slot WHERE slot = 1`.
Independent readers revalidate the complete receipt and replay the embedded
surface bundle after transport. The slot is a replaceable serving pointer, not
durable authority; the audited Gold artifact remains authoritative.

Focused tests cover receipt validation, tampering rejection, readback rollback,
and publication from the exact Gold retrieval API. The real Quack integration
suite includes a spawned server/reader test for the new allowlist, unauthorized
table scans and mutations, and clean shutdown. It remains opt-in and must be
run on supported Windows and Linux environments before operational use:

    uv run pytest -q tests/data_platform/test_research_gold_black76.py
    $env:NSE_RUN_QUACK_INTEGRATION="1"
    uv run pytest -q tests/market_data/test_quack_snapshot_integration.py

Consumer migration remains separate implementation work; this serving adapter
is not wired into the dashboard, daily research runner or paper decision loop.

The focused durable-store and Quack-boundary regression suite is:

    uv run pytest -q tests/data_platform/test_research_gold_black76.py tests/data_platform/test_surface_evidence_bundle.py

## Research Gold IV-surface consumer migration

The first historical IV-surface consumer is now migrated from the legacy
`option_stream` table to the immutable
`research_option_chain_observations@1` artifact. The projection lives in
`data_platform.research_gold_iv_surface`; it requires a validated receipt,
checks the requested underlying and date range against the artifact manifest,
and retains the Gold artifact ID, SHA-256, Silver revision ID and source ordinal
on every projected row.

`scripts/iv_surface_report.py` requires an explicit Gold database path,
artifact ID, expected SHA-256 and timezone-aware `as_of` timestamp. It calls
the exact audited Gold retrieval API on a read-only connection. It does not
select a latest artifact, open the legacy operational database, read Parquet,
or fall back when the requested artifact is unavailable. The existing
snapshot-level and daily IV-surface formulas remain unchanged; the report is
research-only and the source artifact's
`decision_eligibility_asserted=false` value is surfaced in the output.

Example (replace the identifiers and timestamp with the publication receipt
for the exact artifact being analyzed):

    uv run python scripts/iv_surface_report.py \
      --gold-db data/gold.duckdb \
      --artifact-id <artifact-id> \
      --artifact-sha256 <artifact-sha256> \
      --as-of 2026-11-29T12:00:00+05:30 \
      --underlying NIFTY \
      --from 2026-11-01 \
      --to 2026-11-28

This is the first consumer slice, not completion of the historical research
migration. The IV regime classifier, Milestone 2 workflow, dashboard and
remaining ParquetWarehouse consumers still require separate migration and
acceptance. No consumer may use the legacy store as an implicit fallback.



## 11. Bounded owner pass and source-to-context orchestration

The bounded `MedallionCaptureConsumer.run_once()` path and the continuous
`run_forever()` path share the same source-to-context ordering. A bounded pass:

1. Drains only sealed, audited capture sessions and normalizes admitted candle
   observations into Silver.
2. Reconciles the active instrument registry from successful source lineage.
3. Imports configured India VIX history, evaluates warmup, and runs Spot
   Features, Multi-Timeframe and HAR-RV Gold builders.
4. Migrates and normalizes option-stream observations into Option Chain Gold.
5. During an active governed NSE session, acquires the RBI reference
   observation, freezes the session rate, resolves native reference artifacts
   and records the newest exact native surface cohort. It then runs
   Institutional Regime and VRP Gold builders.
6. Attempts the atomic six-family decision-context publication, then runs Gold
   coverage and decision-context outbox reconciliation.

The native one-shot path opens the separate reference Silver connection only
for an active governed session and closes it in a `finally` block. A failed RBI
assessment cannot be used to create a new surface recording: the recording
requires the exact assessment pin. If the governed calendar is unavailable,
the owner deactivates the previous active-instrument scope before downstream
Gold or context readers can select it. Per-family failures are retained as
explicit failed outcomes and do not prevent later families, context fail-closed
evaluation, coverage, or outbox reconciliation from running.

The six-family context is complete only when these exact members are present:
`spot_features`, `multi_timeframe`, `har_rv`, `vrp`,
`institutional_regime`, and `option_chain`. Context publication verifies
immutable member identities and audit lineage; configured freshness policy is
evaluated before publication. An incomplete or stale set is blocked, never
replaced by a synthetic member. Context publication and every upstream
artifact retain `decision_eligibility_asserted=false`; this work does not
authorize paper or live order execution.

Targeted regression coverage:

```powershell
pytest -q tests/data_platform/test_medallion_instrument_registry.py tests/data_platform/test_medallion_capture_consumer.py tests/data_platform/test_medallion_mtf_policy_review.py tests/data_platform/test_medallion_decision_context_owner_schedule.py tests/data_platform/test_medallion_decision_context.py tests/data_platform/test_medallion_freshness.py
```

The integration tests exercise real journal ingestion and Silver normalization,
the bounded owner cycle's failure isolation, active-session RBI/native-reference/
surface orchestration, and fail-closed context behavior when source-produced
Gold members are incomplete. They do not substitute synthetic schedule rows or
mocked publication receipts for a successful all-six-family production
acceptance run. Production acceptance still requires a controlled NSE-session
replay with complete, independently verified source histories and native
option-surface captures, followed by Windows restart/recovery and relay-receipt
verification. No live execution authorization is implied.


## 12. Decision-context relay event wake-up (Point 3 foundation)

The paper-loop relay receiver now has an opt-in cross-process filesystem
notification path for immutable event files in the relay `events/` directory.
The Medallion owner continues to publish the event by atomically replacing a
temporary file with the final `.json` event; when enabled, the receiver's
filesystem observer wakes its background worker on create/move notifications
instead of waiting for the next poll interval. The constructor flag
`event_wakeup_enabled` defaults to false, so existing runtime behavior remains
poll-based until Point 2 acceptance authorizes activation. The watcher is an
optional runtime capability declared in the project dependencies. Regenerate
`uv.lock` with `uv lock`, then install the locked environment with `uv sync`
before enabling the flag. If the package is unavailable at runtime, the worker
records the watcher startup error and continues with bounded polling.

The receiver retains a bounded poll after every wake and when no notification
arrives. This is a recovery path for missed notifications, observer startup
failure, process downtime and platform/filesystem notification loss. A watcher
failure is recorded in diagnostics and does not disable the durable receiver.
The bounded receive batch, decisions-store transaction, inbox idempotency,
payload digest validation, receipt-after-commit ordering and receipt-gated cache
refresh are unchanged. Diagnostics expose watcher state, last wake source,
fallback poll count and watcher startup errors.

This is only the Point 3 transport foundation. It does not change decision
context publication, does not grant decision eligibility, and does not enable
live execution. Runtime activation/integration remains gated on Point 2's
successful real-source six-family acceptance, including restart/recovery and
receipt reconciliation. The receiver must continue to run outside the
decision-critical thread.

Focused validation:

```powershell
uv run pytest -q tests/data_platform/test_medallion_decision_context_worker.py
uv run ruff check src/nse_quant/data_platform/medallion_decision_context_worker.py tests/data_platform/test_medallion_decision_context_worker.py
uv run mypy src/nse_quant/data_platform/medallion_decision_context_worker.py
```


## 13. Read-only six-family decision-context acceptance verifier

`scripts/inspect/verify_medallion_decision_context.py` is the operator-side
acceptance check for a real published context. It opens the Medallion and
decisions databases read-only and does not initialize schemas, invoke builders,
consume relay events, repair receipts or mutate the outbox.

For the requested symbol, the verifier:
- Resolves the exact published decision-context head and calls the canonical
  context reader, which rechecks immutable bundle identity, all six exact
  member pins, member payload hashes, source manifests, audit jobs, cutoffs
  and publication safety.
- Requires every family to retain
  `decision_eligibility_asserted=false`.
- Requires the matching Medallion outbox row to be `DELIVERED`.
- Resolves the relay event and receipt directly by exact bundle ID (without
  scanning or imposing a history-size limit) and verifies the receipt digest,
  sequence and timestamp against the outbox.
- Requires the exact matching `decisions.duckdb` inbox row, canonical payload,
  receiver identity and receipt timestamp.

Run after a controlled NSE-session replay and after the paper-loop receiver has
consumed the event and the owner has reconciled its receipt:

```powershell
uv run python scripts/inspect/verify_medallion_decision_context.py \\
  --medallion-db "D:\path\to\medallion.duckdb" \\
  --decisions-db "D:\\path\\to\\decisions.duckdb" \\
  --relay-root "D:\\path\\to\\decision_context_relay" \\
  --symbol NIFTY
```

Exit code 0 with `status=ACCEPTED` is the transport-and-context acceptance
result for that symbol and current head. Exit code 2 with `status=BLOCKED`
identifies a missing or inconsistent gate. This verifier does not manufacture
source history or prove that a controlled replay has been run; its success must
be paired with the capture/normalization/Gold build logs and target-environment
restart/recovery evidence. It does not grant decision or execution eligibility.

Focused tests:

```powershell
uv run pytest -q tests/data_platform/test_medallion_decision_context_acceptance.py tests/data_platform/test_medallion_decision_context_relay.py
uv run ruff check scripts/inspect/verify_medallion_decision_context.py src/nse_quant/data_platform/medallion_decision_context_relay.py tests/data_platform/test_medallion_decision_context_acceptance.py tests/data_platform/test_medallion_decision_context_relay.py
uv run mypy scripts/inspect/verify_medallion_decision_context.py
```

## 14. Discovered Medallion database inventory before controlled replay

`scripts/inspect/inspect_medallion_decision_context_sources.py` now discovers
the actual user tables and views in the unified Medallion database. It does not
assume that an inventory table already exists. The generated report includes
all discovered schemas/objects, object type, columns, exact row count,
symbol/underlying-scoped count where available, latest available timestamp,
decision-eligibility assertion counts, and the expected six-family source/Gold
datasets that are absent.

Create and persist a JSON inventory report outside the database:

```powershell
uv run python scripts/inspect/inspect_medallion_decision_context_sources.py \
  --medallion-db "D:\\path\\to\\medallion.duckdb" \
  --symbol NIFTY \
  --output "reports\\medallion-source-inventory.json"
```

If the database has no user tables, the command still creates an inventory
report with an empty `objects` list and an explicit
`missing_expected_datasets` list. This is a real inventory of the current
database state, not synthetic data and not a database schema migration. The
database is opened read-only; the command does not initialize schemas, create
inventory tables, run ingestion/builders, or change source records. The report
is diagnostic only: row presence does not prove complete session grids,
sufficient history, valid audit lineage, freshness, or successful family
publication. It cannot accept Point 2 or grant decision/execution eligibility.

Focused validation:

```powershell
uv run pytest -q tests/data_platform/test_medallion_decision_context_source_inventory.py
uv run ruff check scripts/inspect/inspect_medallion_decision_context_sources.py tests/data_platform/test_medallion_decision_context_source_inventory.py
uv run mypy scripts/inspect/inspect_medallion_decision_context_sources.py
```
## 15. Logical legacy source-family inventory

`scripts/migration/inventory_medallion_sources.py` inventories legacy SQL
tables as explicit logical families while retaining their shared physical
DuckDB identity. The following families are table-scoped aliases of the
configured legacy market-data database:

- `option_stream_historical_bronze` → `main.option_stream`
- `legacy_daily_rv_bronze` and `legacy_daily_rv_observations_bronze` →
  `main.daily_rv_observations`
- `legacy_underlying_iv_observations_bronze` →
  `main.underlying_iv_observations`

These entries are classified `LEGACY_SQL_SOURCE_NOT_BRONZE` and
`LOGICAL_TABLE_ALIAS`. Their presence proves only that the source table was
inspected; it does not claim that its rows have been migrated into canonical
Bronze, replayed, or accepted as market truth. The inventory reports the
table-scoped row counts and columns while preserving the shared database hash.
The option-stream parity verifier excludes this legacy SQL alias from the
native Bronze sidecar path set; it must not be mistaken for a second native
Bronze database.

The configured `native_iv30_silver_sidecar` remains a separate required
source family. A missing configured path is unresolved until an operator
confirms its disposition and the unified Silver lineage is reconciled. Do not
mark it absent merely because the unified Silver target exists.

Ownership, writer, reader and writer-lock metadata remain mandatory. Do not
populate them with guessed process names or use `OPERATOR_DECLARED` as a
substitute for identifying the actual writer and consumers. The acceptance
command remains fail-closed; no inventory result grants writer cutover,
sidecar retirement, decision eligibility or live execution.

Focused validation:

```powershell
uv run pytest -q tests/data_platform/test_medallion_source_inventory.py
uv run ruff check scripts/migration/inventory_medallion_sources.py scripts/migration/accept_medallion_migration.py tests/data_platform/test_medallion_source_inventory.py
uv run mypy scripts/migration/inventory_medallion_sources.py scripts/migration/accept_medallion_migration.py
```

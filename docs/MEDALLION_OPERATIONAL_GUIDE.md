# Medallion Platform Operational Guide

## Purpose

This guide explains how to install, configure, run, monitor, and operate the NSE Quant Decision Platform using the Medallion architecture and the existing paper decision loop.

## Prerequisites

- Windows with Python 3.12+.
- `uv` installed.
- Kite API credentials in `.env` if market data ingestion is required.
- Telegram credentials in `.env` if notifications are required.

## Installation

```powershell
cd C:\Projects\nse_quant_platform
uv sync
```

Verify interpreter:

```powershell
uv run python -c "import sys; print(sys.executable); print(sys.version)"
```

## Configuration

Create `.env` in the repository root:

```env
KITE_API_KEY=your_kite_api_key
KITE_API_SECRET=your_kite_api_secret
TELEGRAM_BOT_TOKEN=your_telegram_bot_token
TELEGRAM_CHAT_ID=your_telegram_chat_id
```

Do not put secrets in YAML.

## Safe defaults

The base configuration is paper-safe:

```yaml
safety:
  dry_run: true
  trading_enabled: false
  paper_trading: true
```

Medallion defaults are also paper-safe:

```yaml
medallion:
  execution:
    mode: paper
    live_enabled: false
```

## Run QA

```powershell
uv run pytest tests/data_platform -q
uv run pytest tests -q
uv run ruff check .
uv run mypy .
git diff --check
```

## Run the paper loop

```powershell
uv run python -m nse_quant
```

Open the dashboard:

```text
http://127.0.0.1:8050
```

## Medallion data flow

```text
Kite / received artifacts
  -> Bronze
  -> Silver
  -> Gold
  -> Publication
  -> Admission
  -> Native decision
  -> Exact replay
```

## Run the Medallion capture store owner

Run the owner in a separate terminal from `kite_stream`. It is the sole
writer of `medallion.root_path/medallion.duckdb` (default:
`data/medallion/medallion.duckdb`). For this unified handoff, `kite_stream`
writes its durable session journal and never opens the target database.

```powershell
$revision = (git rev-parse HEAD).Trim()
uv run python scripts/run_medallion_store_owner.py --code-revision $revision
```

The process polls `medallion.bronze.root_path/journals`, ingests only CLOSED,
sealed and acknowledged sessions whose capture audit job is SUCCEEDED, and
holds an exclusive OS-level owner lock around the complete `run_forever()`
lifecycle, including store initialization and every polling cycle. The lock is
released when the continuous owner exits (including an unhandled failure).
Stop it with Ctrl+C.

Use `--once` for one discovery/import pass. In this mode, the owner lock is
held for the bounded `run_once()` pass and released when that invocation
finishes. Do not run a `--once` invocation alongside the continuous owner:
the non-blocking OS lock makes the competing invocation fail with
`MedallionOwnerAlreadyRunning`.

The lock is an operating-system advisory lock on
`data/medallion/.locks/medallion-store-owner.lock` (resolved from the
configured Medallion database directory). The lock file may remain on disk
after a process exits; its existence or modification time is not evidence that
a process currently holds the lock. Process liveness telemetry and the OS lock
serve different purposes: the lock is authoritative for writer exclusion,
while process/Redis heartbeats are diagnostic only.

Do not start a second Medallion owner. Do not point the transitional
`drain_capture` utility at `medallion.duckdb`. Active, failed, empty or
unaudited capture sessions are not ingested. This owner currently performs
Bronze intake only; it does not imply Silver/Gold readiness, publication,
decision eligibility or production cutover.

Native option-chain Bronze lineage validation also verifies every segment
against the immutable plan manifest belonging to that segment's parent session
attempt. The plan is loaded from
`data/medallion/manifests/capture_ingestion` (resolved beside the active
unified database), checked against its SHA-256 address, and matched on session,
database, actor, code revision, segment filename, segment hash and record
count. This check applies independently to successful, failed and cancelled
recovery attempts. A missing, altered or mismatched attempt manifest rejects
the lineage; the final successful session receipt is not used as a substitute
for an earlier attempt's own plan.

### Kite capture shutdown diagnostics

Each Kite stream run writes a versioned shutdown diagnostic to
`data/market_data/capture_shutdown/<session-id>.json` (resolved beneath the
effective data root). The file is written after capture-worker shutdown and
before its audit connection is closed. It is separate from the latest-stream
heartbeat and is retained per run rather than overwritten by the next run.

The diagnostic keeps two independent outcomes:

- `stream`: final stream status, exit reason, first observed WebSocket fault
  code and timestamp, and whether the socket was connected when shutdown
  began. `SDK_ERROR` and `UNEXPECTED_DISCONNECT` identify callback classes;
  callback payloads are not copied into the diagnostic.
- `capture_intake`: worker status, submitted/durable/pending/rejected counts,
  last worker error, failed/closed flags, close result, close exception class,
  and audit job ID where available.

A disconnected stream with a fully drained and cleanly closed journal is
therefore distinguishable from a writer failure or shutdown timeout. A
missing diagnostic means shutdown observability was not persisted; it is not
proof that the worker succeeded. The diagnostic does not seal, replay, repair
or make a failed session eligible for Medallion ingestion. It never asserts
decision eligibility.

### Run option-stream/native quote reconciliation

The reconciliation command takes a consistent, temporary snapshot of the
unified owner before reading its Bronze, migration receipt and audit lineage.
It uses DuckDB's logical database export/import path and verifies required
schemas, table and column catalogs, base-table row counts, source identity and
the snapshot file hash. It never copies the live database file directly.

If the owner is running, reconciliation fails fast on its OS-level owner lock.
Stop the owner before starting the command. When stderr reports
`RECONCILIATION_OWNER_SNAPSHOT_READY`, the owner may be restarted: all later
owner reads use the immutable, read-only snapshot. A separate reconciliation
lock prevents another run from deleting or replacing that snapshot. Temporary
exports and snapshots live under
`<medallion database directory>/.medallion-reconciliation-snapshots`; the run
removes its files on completion and cleans managed abandoned runs on the next
start. If cleanup, integrity, schema, identity or storage checks fail, the
reconciliation does not produce a passing result.

DuckDB 2.0 export/import does not preserve triggers. The snapshot builder
checks for persistent triggers and refuses to proceed if any are present.

### Owner cycle performance diagnostics

The continuous owner measures the elapsed time of its major sequential stages:
capture ingestion, instrument registry refresh, India VIX history, analytics
warmup, spot and multi-timeframe Gold, HAR/RV Gold, option-stream Bronze,
reference-data acquisition, native-surface work, institutional regime, VRP,
decision context, Gold coverage and the decision-context outbox.

When a full owner cycle takes at least the greater of two seconds or twice
the configured poll interval, the owner emits one `OWNER_CYCLE_TIMING` JSON
record. It includes per-stage elapsed seconds and whether the stage completed
or raised an error. Timing is diagnostic: it does not change scheduling,
writer ownership, data acceptance, decision eligibility or trading
authorization. Use repeated records to identify the dominant stage before
changing cadence or adding concurrency.

### Optional Redis process heartbeat

When `redis.enabled: true` (the default) and `REDIS_URL` is supplied, the
owner publishes a non-authoritative process heartbeat under role
`medallion_store_owner`. It uses the shared
`RedisProcessHeartbeatWorker`: Redis I/O runs on its background thread,
status updates are coalesced, and connection failures retry without blocking
Bronze ingestion. The owner refreshes liveness at the same cadence as its
console process heartbeat (at least every five seconds). Its base TTL and refresh-interval multiplier are controlled by
`redis.heartbeat_ttl_seconds` and `redis.heartbeat_ttl_multiplier`.

Redis is optional telemetry only. It is not a task queue, market-data store,
decision authority, owner lock, or ingestion dependency. If Redis is absent or
unavailable, the Medallion owner continues without Redis telemetry.

Enable Redis in `config/settings.yaml` (or the selected settings file), then
set the endpoint in the owner process environment or root `.env` file:

```powershell
$env:REDIS_URL = "redis://127.0.0.1:6379/0"
# In config/settings.yaml:
# redis:
#   enabled: true
```

Inspect only the roles that should currently be running. For the owner alone:

```powershell
uv run python scripts/inspect/redis_process_health.py --expected-role medallion_store_owner
```

When the owner, Kite stream and paper loop are all running:

```powershell
uv run python scripts/inspect/redis_process_health.py `
  --expected-role medallion_store_owner `
  --expected-role kite_stream `
  --expected-role paper_loop
```

The health inspector's default maximum age is 45 seconds. If the owner is
configured with a refresh interval longer than 15 seconds, raise that bound
with `--max-age-seconds` to match the expected cadence.

Without `--expected-role`, an empty Redis registry reports
`NO_EXPECTATIONS`; that means no role expectations were supplied, not that
Redis is unavailable. A declared role with no live heartbeat is reported as
`MISSING` and makes the overall health `DEGRADED`.


## Storage layout and ownership

This section is the operational path inventory for the current Medallion implementation.
Paths below are expressed relative to the repository data root unless otherwise stated.
With the standard local configuration, `TRADING_DATA_ROOT=data` and
`medallion.root_path=data/medallion`; resolve configured roots from the effective
runtime settings before operating on a deployment with overrides.

### Canonical Medallion owner

| Path | Purpose and ownership | Current disposition |
|---|---|---|
| `data/medallion/medallion.duckdb` | Unified analytical database. The `MedallionCaptureConsumer` owns writes to governed Bronze, Silver and Gold schemas on this connection. | Current target database. |
| `data/medallion/manifests/capture_ingestion` | Content-addressed manifests, ingestion plans and receipts created by the Medallion capture owner. Configured as `settings.root_path / "manifests" / "capture_ingestion"`. | Active ingestion evidence. |
| `data/medallion/bronze/journals` | Durable capture intake root. Live and historical provider capture sessions are written here; the Medallion owner consumes eligible closed, sealed and acknowledged sessions. | Active intake boundary; it is a journal/session tree, not a DuckDB database. |
| `data/medallion/bronze`, `data/medallion/silver`, `data/medallion/gold` | Configured layer roots. Individual workflows may still use separate files under these roots; a configured Gold root does not imply that the owner writes a separate Gold DuckDB file. | Configuration roots, not a promise of one database per layer. |

The current owner is configured with the unified database at
`settings.root_path / "medallion.duckdb"`. Option-stream Silver/Gold builders
and owner-managed native/research Gold publication operate on that unified
connection. Do not infer a separate active Gold database solely from the
existence of `settings.gold.root_path` or a `gold` directory.

### Transitional sidecar stores

| Path | Purpose and ownership | Current disposition |
|---|---|---|
| `data/medallion/bronze/option_stream/option_stream_bronze.duckdb` | Existing enriched live option-stream Bronze source. The unified owner opens it read-only and migrates source events with audit lineage into unified Bronze. | Transitional source; retain read-only until source/target, Silver/Gold replay, backup/restore and rollback acceptance pass. |
| `data/medallion/bronze/native_iv30/option_chain_bronze.duckdb` | Dedicated native raw option-chain Bronze sidecar, still constructed by the dedicated native IV30 store owner. The live capture path also submits native snapshot evidence through the durable journal into unified Bronze. | Transitional duplicate recording path; reconcile exact events and audit provenance before retiring its writer or file. |
| `data/medallion/silver/native_iv30/surface_silver.duckdb` | Dedicated native IV30 surface Silver sidecar used by the transitional native IV30 store implementation. | Transitional; reconcile exact surface records and consumers before retirement. |
| `data/medallion/medallion.duckdb` (`silver.reference_data_assessments`, `silver.reference_data_records`) | Unified reference-data Silver for RBI, NSE expiry-calendar and Kite matched-forward assessments, written through the Medallion owner connection. | Canonical runtime target. |
| `data/medallion/silver/reference_data.duckdb` | Former dedicated reference-data Silver catalog. | Transitional migration source only; inventory as `reference_data_silver_sidecar`, reconcile before retirement. |

The native IV30 and option-stream source stores are not interchangeable:
native raw option-chain observations preserve quote marks and source clocks,
whereas the enriched option-stream contract contains legacy calculated IV/Greeks.
Preserve each source contract and its provenance during reconciliation.

### Legacy market-state publication

The market-state root is resolved by the Kite stream path as the parent of
`settings.medallion.root_path`, followed by `market_state`. For the standard
`data/medallion` root, this resolves to `data/market_state`.

| Path | Purpose and ownership | Current disposition |
|---|---|---|
| `data/market_state/history/manifests` | Immutable history manifests and dataset/file references written by `publish_market_state_history`. | Legacy publication/replay surface; keep until consumers, parity and rollback are accepted. |
| `data/market_state/history/artifacts` | Partitioned Parquet history artifacts referenced by those manifests. | Legacy publication/replay surface; do not delete independently of its manifests and readers. |
| `data/market_state/history/latest.json` | Pointer to the latest immutable history manifest. | Part of the same legacy publication contract. |
| `data/market_state/snapshots` and `data/market_state/latest.json` | Immutable JSON market-state snapshots and latest pointer. | Legacy publication surface; retirement requires the same consumer and rollback gates. |

The Kite stream still invokes the market-state history and snapshot publishers.
This publication is not the canonical Medallion Bronze/Silver/Gold storage path.
The supported non-replay paper-loop path uses receipt-confirmed Medallion decision
context, but replay and compatibility surfaces remain. Do not remove the legacy
writer, Quack publication or history artifacts until every external and internal
consumer has an explicit disposition and migration parity/rollback acceptance
has been recorded. Historical Parquet may contain legacy calculated features,
regimes and RV projections; these are not canonical current Gold inputs.

### Operational status output

| Path | Purpose and ownership | Current disposition |
|---|---|---|
| `data/market_data/latest_stream.json` | Latest Kite stream status output written by `kite_stream` (connection state, tick/expiry coverage and run status). | Operational heartbeat/status file, not market-data Bronze and not a Silver/Gold dataset. Retain while operational monitoring consumes it. |

### Operational rules

- Resolve every path from the effective runtime configuration; do not assume
  that a developer's local `data` root matches another deployment.
- Do not treat a directory root, DuckDB file, journal tree, JSON pointer,
  Parquet artifact set or operational status file as equivalent storage units.
- Keep the unified Medallion owner as the sole writer of
  `medallion.duckdb`. Do not run transitional sidecar workers concurrently
  with the unified owner where they would write overlapping Silver/Gold data.
- Do not delete or stop writing a transitional source solely because its data
  appears in unified Bronze. Require exact source/target identity and payload
  reconciliation, downstream Silver/Gold replay parity where applicable,
  backup/restore verification, consumer disposition and explicit rollback
  acceptance.
- The presence of files or matching row counts is inventory evidence only;
  it does not prove semantic parity, decision eligibility or retirement
  authorization.

### Historical acquisition recovery and migration retirement

Historical candle acquisition is an explicit, opt-in command controlled by
`market_data.historical.enabled`; it is not started by the Medallion owner or
the live stream. It writes sealed journals and a JSON completion checkpoint,
then the ordinary Medallion owner imports those journals into Bronze. The
checkpoint is advanced only after a partition journal is cleanly sealed. A
crash before that point leaves the partition eligible for retry; failed
attempt journals are retained and a retry uses a distinct attempt session ID.
Review unsealed sessions and preserve their audit files during recovery.

Do not retire legacy migration utilities until this one-time gate is accepted:

1. Inventory every required source lineage and record its source identity,
   date/token scope and owning migration utility.
2. Import each required lineage through its authorized writer and retain the
   source manifest, run/audit IDs, hashes and per-partition reconciliation
   evidence in durable storage.
3. Reconcile source and target identities and payloads, and replay applicable
   Silver/Gold outputs for parity; document explicit exclusions.
4. Verify backup/restore and a tested rollback path, then record named
   acceptance of coverage, downstream consumers and retention.
5. Only after acceptance, inventory runtime references again and propose
   removal separately. Keep all migration scripts available until then.

The historical acquisition checkpoint is operational resume state, not the
authoritative migration acceptance evidence. Historical acquisition currently
has no generic provider Bronze codec, shared live-priority quota arbiter, or
OS-level CPU/memory quotas; do not claim those guarantees from the worker
settings.

### HAR-RV Gold scheduler

HAR-RV Gold scheduling requires the registered versioned
`realized_volatility / 1d` policy (`har-rv-1d`). The setting
`medallion.warmup.enabled` governs warmup evaluation; it does not gate HAR-RV
Gold publication scheduling. The scheduler takes its dynamic instrument scope
from eligible pairs in `medallion_audit.instrument_processing_registry`, so
an empty HAR-RV schedule can also result when no pairs are active or due. The
`medallion.warmup.max_instruments_per_cycle` cap limits work per owner cycle;
remaining due pairs can be selected in later cycles. Each attempted pair is
recorded, including `INCOMPLETE_SOURCE_COVERAGE`; that status is not a Gold
build or a successful publication. Inspect owner effective settings, active
registry rows, owner cycle output, and schedule rows before diagnosing an empty
schedule. Do not insert schedule rows for ineligible instruments.

### Related architecture and migration references

- `docs/architecture/medallion-implementation.md` — layer and native IV30 store implementation details.
- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` — option-stream/native-chain migration, legacy market-state publication and source reconciliation gates.
- `docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md` — completed one-off NIFTY historical enriched Bronze import evidence and limitations.
- `docs/NATIVE_OPTION_CHAIN_SILVER_VALIDATION.md` — native option-chain Silver reconciliation queries and acceptance boundary.
- `docs/MARKET_DATA_MIGRATION_PLAN.md` — complete source inventory, migration and retirement acceptance.
- `docs/MD01_OPERATIONAL_ACCEPTANCE.md` — capture/owner backup and restore acceptance.
- `docs/OPERATIONS.md` — operator-facing stream status file.
- `docs/PRODUCTION_OPT_IN_READINESS_REGISTER.md` — five-switch production opt-in evidence, acceptance and authorization register.

## Daily operations

1. Confirm kill switch is clear.
2. Confirm paper mode is active.
3. Confirm market hours enforcement.
4. Confirm Medallion layers are enabled.
5. Run the paper loop.
6. Review dashboard.
7. Review evidence completeness.
8. Review governance status.
9. Review open positions and exits.
10. Run EOD maintenance and warehouse exports.

## Monitoring

The dashboard shows:

- Execution mode.
- Live trading blocked.
- Kill switch.
- Loop status.
- Strategy eligibility.
- Data quality.
- IV history.
- Market metrics.
- IV smile.
- Open positions.

Governance status can be added as a read-only dashboard section.

## Incident response

| Situation | Action |
|---|---|
| Data quality degraded | Do not force eligibility; investigate source. |
| Evidence incomplete | Do not backfill or heal; investigate original obligation. |
| Kill switch active | Stop new order creation; investigate before reset. |
| Admission refused | Do not bypass; review Gold and reconciliation. |
| Execution refused | Do not bypass; review authorization and mode. |
| Live trading requested | Keep disabled unless a separately authorized cutover is approved. |

## Safety rules

- Paper-only by default.
- Live trading structurally disabled.
- Persistent kill switch.
- Market-hours enforcement.
- Data-quality gates.
- Liquidity gates.
- Strategy and portfolio risk limits.
- EOD review and warehouse exports.

## Production cutover

Production cutover remains held. Do not enable live trading, production publication, or decision-loop cutover without a separately authorized governance decision.

## Support

Refer to:

- `docs/MEDALLION_ARCHITECTURE_DESIGN.md`
- `docs/CURRENT_NATIVE_STATUS.md`
- `docs/CONFIGURATION.md`
- `README.md`

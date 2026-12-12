# Configuration

## Precedence

1. Process environment variables — deployment overrides and secrets.
2. `.env` — local secrets and machine-specific overrides.
3. The selected YAML file — version-controlled, non-secret parameters.
4. Typed Pydantic defaults — safe fallbacks for omitted optional settings.

The explicit `load_settings(path)` argument selects the YAML file ahead of
`NSE_QUANT_SETTINGS`; when neither is supplied, `config/settings.yaml` is used.
Environment and dotenv values override YAML values. Nested settings use
`SECTION__FIELD`, for example
`MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS`.

## Placement and ownership

| Value type | Canonical owner | Rule |
|---|---|---|
| Credentials and tokens | Environment / `.env` | Never commit credentials or tokens. |
| Deployment parameters | YAML + typed settings model | One typed owner, validation and runtime consumer. |
| Domain invariants | Domain contract / `core/constants.py` | Do not expose immutable invariants as deployment knobs. |
| Strategy parameters | Versioned `strategies` configuration / Strategy Catalog | Keep strategy-specific risk, exits and eligibility with the strategy. |
| Per-run controls | CLI | Invocation scope such as `--seconds`, `--once`, and `--config`. |
| Derived values | Owning component | Calculate from canonical settings; do not duplicate in YAML. |

## Runtime wiring contract

- Every runtime-affecting deployment parameter must have a typed owner, validation rule, documented default and runtime consumer.
- Components receive typed settings through construction boundaries; runtime components must not independently parse YAML.
- Environment overrides must pass through Pydantic validation. Reconciliation
resource controls are nested under `MEDALLION__RECONCILIATION__*`, including
`DUCKDB_THREADS`, `DUCKDB_MEMORY_LIMIT`, `PROGRESS_INTERVAL` and
`RECEIPT_BATCH_SIZE`. The receipt batch size bounds the set-based receipt and
target-event verification query fan-out; it does not change parity semantics.
- Native quote reconciliation builds a temporary, verified snapshot of the
  unified owner database before scanning. Snapshot files are run-scoped under
  `.medallion-reconciliation-snapshots` beside the owner database, one
  reconciliation may run at a time, and managed abandoned runs are cleaned
  before starting. The snapshot preflights free space at four times the source
  database plus WAL size and fails closed when that space is unavailable.
  Snapshot retention and storage behavior are lifecycle invariants, not extra
  tuning settings.
- Secrets must be excluded from logs, effective-configuration fingerprints and durable evidence payloads.
- Critical missing or invalid settings fail at startup. Optional capabilities remain disabled unless explicitly enabled; the native-surface Quack endpoint requires an explicit deployment opt-in and its local authentication token.
- Configuration identity must be attached to durable evidence when settings affect ingestion, analytics, publication or decisions.
- Do not turn immutable domain invariants or strategy-versioned parameters into global deployment knobs.
- Unknown keys are rejected by the root settings model and all YAML-backed nested settings models, including the India VIX input model. Dynamic registries (for example symbol maps, timeframe maps and evidence role maps) retain typed arbitrary keys by design.

## Environment and secret-key inventory

The supported flat `.env` keys are owned by `KiteSecrets`:

| Key | Typed owner | Runtime consumer |
|---|---|---|
| `KITE_API_KEY`, `KITE_API_SECRET` | `Settings.secrets` | Kite Connect session creation |
| `KITE_USER_ID`, `KITE_PASSWORD`, `KITE_TOTP_SECRET` | `Settings.secrets` | Headless Kite authentication and account validation |
| `KITE_AUTH_MODE`, `KITE_ACCESS_TOKEN` | `Settings.secrets` | Kite authentication mode and existing-session reuse |
| `KITE_REDIRECT_URI` | `Settings.secrets` | Manual callback listener port |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | `Settings.secrets` | Telegram notifier |

The `KiteSecrets` namespace also rejects unknown keys. Unrelated entries in a shared `.env` are filtered before credential validation; they are not silently treated as supported settings. The notifier and Kite authentication code consume these typed secret values;
they must not independently parse `.env`. Secret fields are excluded from
settings representations to prevent accidental disclosure in logs.

Use nested, typed environment names for non-secret settings, for example
`ANALYTICS__RISK_FREE_RATE=0.07`. The former flat `RISK_FREE_RATE` is not
supported. `GOOGLE_SHEET_TITLE` and `GOOGLE_CREDS_FILE` have no current typed
owner or runtime consumer and should be removed from local `.env` files.

`.env.example` is the maintained key inventory. Keep real credentials only
in the untracked local `.env`; never copy actual values into the example.
## Special environment overrides

| Variable | Purpose | Behavior |
|---|---|---|
| `NSE_QUANT_SETTINGS` | Select settings YAML | Used only when no explicit path is passed to `load_settings`. |
| `TRADING_DATA_ROOT` | Relocate data roots | Rebases Medallion layer roots and the Parquet root; the legacy monolithic DB path is deliberately not rebased. |
| `NSE_INDIA_VIX_HISTORY_CSV` | Optional historical India VIX CSV | Parsed into typed `Settings.india_vix_history_csv` and passed to the Medallion owner. |
| `REDIS_URL` | Redis connection URL | Secret endpoint consumed only when `redis.enabled: true`; never stored in YAML. |
| `REDIS__*` | Redis telemetry overrides | Nested typed overrides for the `RedisSettings` fields. |
| `MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS` | Segment preparation concurrency | Overrides YAML and is validated as an integer from 1 through 8. |
| `MARKET_DATA__ACQUISITION__MAX_IN_FLIGHT_REQUESTS` | Shared provider request admission | Overrides YAML and is validated from 1 through 16; default is serial (1). |
| `MARKET_DATA__REFERENCE__RBI_HTTP_TIMEOUT_SECONDS` | RBI reference HTTP timeout | Overrides YAML; 1–120 seconds. |
| `MARKET_DATA__REFERENCE__NSE_HTTP_TIMEOUT_SECONDS` | NSE contract-master HTTP timeout | Overrides YAML; 1–120 seconds. |
| `MARKET_DATA__REFERENCE__KITE_FORWARD_MAX_QUOTE_AGE_SECONDS` | Matched-futures quote freshness | Overrides YAML; 1–3,600 seconds. |

## Optional Redis telemetry

Redis is used only for expiring process-liveness heartbeats and read-only
health inspection. It is not a market-data store, queue, owner lock, decision
authority, or trading dependency. The feature is inactive until `REDIS_URL` is supplied; `redis.enabled: false` is an explicit kill switch.

Set `redis.enabled: true` in the selected YAML configuration and provide the
connection URL through the untracked local `.env` or process environment:

```env
REDIS_URL=redis://127.0.0.1:6379/0
```

The typed `redis` section controls heartbeat TTL (with a multiplier for
longer owner polling intervals), connection/socket timeouts, Redis health
checks, bounded retry backoff, worker shutdown wait, and health-inspection
age/scan limits. Every value is validated by `RedisSettings`; override
non-secret values with nested names such as
`REDIS__HEALTH_MAX_AGE_SECONDS=60`. Keep the URL out of YAML, logs and
committed examples.

The Medallion owner and Kite stream use the same Redis settings. Redis
connection and publish failures remain non-fatal to capture/ingestion. The
health inspector reads the same settings; its
`--max-age-seconds` argument, when supplied, overrides the configured
`redis.health_max_age_seconds`.

## Native-surface Quack endpoint

`native_surface_quack.enabled` is disabled by default in `config/settings.yaml`. To opt in for an accepted deployment, set `NATIVE_SURFACE_QUACK__ENABLED=true` and configure `NATIVE_SURFACE_QUACK__TOKEN` in the untracked local `.env` before starting the owner and paper-loop reader. Keep the token identical at both ends. Do not put the token in YAML or commit it. This transport exposes only replay-verified native Black-76 IV30 receipts and does not grant decision eligibility or live-execution authority.

### Quack authorization scope

DuckDB's `quack_authorization_function` is global to the DuckDB instance,
not scoped to an individual listener. The unified Medallion owner therefore
installs one stable authorization macro containing the exact read-only SQL
allowlist for all governed snapshot slots. Starting or restarting one listener
cannot replace the policy with a narrower per-service callback and disable
another listener.

This is a shared authorization scope, not per-endpoint data isolation: a
client authenticated to one listener can issue any query in the shared
governed-snapshot allowlist. The allowlist does not authorize arbitrary SQL,
Bronze/Silver table access, writes, or decision eligibility. If a future
deployment requires service-specific query isolation, those services must run
in separate DuckDB instances/processes with independent global authorization
settings; separate ports or tokens on one instance do not provide that
isolation.

## Medallion ingestion

`medallion.ingestion.segment_prepare_workers` controls bounded segment
read/checksum/parse/validation workers. It defaults to 2 and accepts integers
from 1 through 8. Workers prepare immutable segment payloads only; ordered
Bronze persistence remains serialized through the single Medallion owner/writer.

## Historical candle acquisition

`market_data.historical.enabled` gates the explicit backfill command and defaults
to `false`. When enabled, `scripts/acquire_historical_candles.py` uses a
historical-only thread pool. `workers` (1–8), `max_in_flight_segments` (1–16),
and `queue_capacity` (1–64) bound concurrent work; validation requires the
in-flight limit to fit both queue capacity and twice the worker count. `retries`
(0–10) controls per-partition retry attempts, `partition_days` (1–2000) defines
deterministic non-overlapping date windows, and `max_candles_per_segment`
(1–500000) limits returned record count per worker task. A completed partition
is atomically recorded in the JSON checkpoint after its sealed capture journal
is durable. Re-running with the same checkpoint skips completed partitions.

These are thread and returned-record bounds, not OS-enforced CPU or memory
quotas. Historical API calls use the provider's existing limiter/pacer. The
current Kite limiter is process-local and has no live-priority scheduling, so
this command does not establish shared provider-quota isolation from
`kite_stream`. The current Bronze/Silver candle codec supports Kite only; other
registry adapters cannot yet be persisted by this coordinator.

## HAR-RV Gold scheduling and warmup

The versioned `realized_volatility / 1d` policy (`har-rv-1d`) is required for
the owner to enter the HAR-RV Gold scheduling path. `medallion.warmup.enabled`
controls analytics warmup evaluation only; leaving it `false` does not disable
HAR-RV Gold publication scheduling. The scheduler selects instruments from the
active instrument-processing registry, rather than a manually configured
symbol list, and `medallion.warmup.max_instruments_per_cycle` bounds the number
attempted in each owner cycle. Incomplete source coverage is persisted as an
incomplete attempt and does not imply a successful Gold build.

## Removed stale configuration

The following YAML entries were not connected to typed runtime settings and
were removed rather than retained as misleading knobs:

- `risk.event_policy` — no `RiskSettings` field or runtime consumer.
- `research.event_risk`, `research.event_ingestion`,
  `research.news_enrichment`, and `research.llm_enrichment_links` — not
  members of the current `ResearchSettings` contract. Current event evidence
  is configured under `evidence.plugins`.
- Root `llm_enrichment` — no current top-level settings owner or consumer.
- Root `backtest_readiness` — moved to its typed owner,
  `research.backtest_readiness`.
- `notifier.researchalerts` — corrected to `notifier.research_alerts`.
- Obsolete `strategy` singular example structure — replaced with
  `strategies.<strategy_id>`.
- `medallion.warmup.instruments` — removed; the warmup instrument scope is
  discovered from the audited Silver registry, not manually configured.

The unused `LLMEnrichmentSettings` model was removed with the orphan
configuration. Historical DuckDB tables are not dropped by this settings
cleanup; data/schema retirement requires its own migration and retention review.

## Retired live exit compatibility settings

`theta_decay_target_pct` and `iv_collapse_pct` were removed from the live
`ExitSettings` and strategy-exit configuration. The live Iron Condor exit
contract uses elapsed holding-day time stops, price-based target/stop levels,
expected-move violations and data-quality/risk controls; theta-decay and IV-rank
thresholds are not live exit triggers. The separate research/backtest
`iv_collapse_pct` parameter remains owned by the backtest configuration and is
not a live deployment setting.

## Compatibility settings retained pending migration acceptance

These settings are not dead configuration: each still has a runtime consumer and
must remain until the corresponding legacy path is retired and its migration
has passed parity and rollback acceptance.

| Setting | Current consumer | Retirement condition |
|---|---|---|
| `storage.db_path` | Legacy `DuckDBStore` default path and regime-policy evaluation reader | All remaining readers/writers use governed named stores; legacy DB parity and rollback accepted. |
| `storage.db_memory_limit`, `storage.db_threads` | `DuckDBStore` connection initialization | Retire the legacy DuckDB connection path. |
| `storage.parquet_dir` | Warehouse load, validation and backtest scripts | Warehouse consumers move to the governed analytical storage path. |
| `storage.dashboard_host`, `storage.dashboard_port` | Platform and Dash dashboard launchers | Dashboard deployment contract replaces these settings. |
| `market_data.index_instrument_tokens` | Provider instrument resolution and index quote/capture consumers | Provider-neutral instrument registry fully owns index token resolution. |

Do not remove these fields solely because they are associated with the legacy
monolithic store or older launchers. Their consumers remain present in this
branch. The P2 cleanup is complete for settings with no active consumer; these
remaining compatibility fields are explicitly deferred behind migration gates.

## Canonical risk-free rate

`analytics.risk_free_rate` is the single application-level rate for option
analytics and the legacy DuckDB compatibility path. The duplicate
`market_data.risk_free_rate` model default was removed; consumers now read the
analytics setting.

## Change rules

- Add or update the typed field, canonical YAML entry, runtime propagation, validation tests and documentation together.
- Preserve fail-closed safety constraints; configuration must not enable live order execution in the current project milestone.
- Never put credentials in YAML or commit a real .env.


## Production opt-in readiness

The five optional runtime capabilities and their separate implementation,
integration, operational-acceptance and enablement-authorization states are
tracked in [PRODUCTION_OPT_IN_READINESS_REGISTER.md](PRODUCTION_OPT_IN_READINESS_REGISTER.md).
Do not infer readiness from a YAML value or a passing unit test. The register
is an evidence index; this configuration document remains authoritative for
the settings wiring contract.

## Offline Medallion reconciliation workers

`medallion.reconciliation.workers` defaults to `1`; increase it only for an
explicit parity and benchmark run. The CLI `--workers` flag overrides the
setting, and `MEDALLION__RECONCILIATION__WORKERS` is the environment override.
The configured `duckdb_threads` and `duckdb_memory_limit` are total budgets:
threads are divided evenly (floor, with at least one per worker), and memory is
divided evenly in MB. Validation rejects workers that exceed the total thread
budget or leave less than 256 MB per worker. Each worker opens a separate
read-only connection to the same verified snapshot. `--verify-worker-parity`
runs one-worker and configured-worker scans against that exact snapshot and
compares evidence hashes. Its peak-memory diagnostic covers Python allocations;
it does not measure native DuckDB allocations or establish a performance gain.

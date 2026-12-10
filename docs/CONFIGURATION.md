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
- Environment overrides must pass through Pydantic validation.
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
| `MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS` | Segment preparation concurrency | Overrides YAML and is validated as an integer from 1 through 8. |
| `MARKET_DATA__ACQUISITION__MAX_IN_FLIGHT_REQUESTS` | Shared provider request admission | Overrides YAML and is validated from 1 through 16; default is serial (1). |
| `MARKET_DATA__REFERENCE__RBI_HTTP_TIMEOUT_SECONDS` | RBI reference HTTP timeout | Overrides YAML; 1–120 seconds. |
| `MARKET_DATA__REFERENCE__NSE_HTTP_TIMEOUT_SECONDS` | NSE contract-master HTTP timeout | Overrides YAML; 1–120 seconds. |
| `MARKET_DATA__REFERENCE__KITE_FORWARD_MAX_QUOTE_AGE_SECONDS` | Matched-futures quote freshness | Overrides YAML; 1–3,600 seconds. |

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

- Update the typed model, canonical YAML, runtime propagation, tests and this
  document together.
- Preserve fail-closed safety constraints. Live order execution remains
  prohibited in this milestone.
- Never put credentials in YAML or commit a real `.env`.

## Provider-neutral acquisition admission

`market_data.acquisition.max_in_flight_requests` is the shared concurrency
ceiling for synchronous provider data request/response calls. It defaults to 1 and
is bounded from 1 through 16. The shared `ProviderRequestLimiter` is wired
into Kite instrument, quote and historical-data REST calls, India VIX instrument
and quote calls, NSE contract-master downloads, RBI reference downloads and
Kite matched-futures reference calls; authentication requests remain governed
by the separate Kite authentication timeout. Additional
provider adapters must use the same
contract rather than introducing independent global concurrency settings. The first
adapter binds the process-wide limit; a later adapter with a conflicting value
fails at construction instead of silently creating a second concurrency pool.
The live WebSocket connection is a long-lived streaming transport and is not
counted as an in-flight request by this limiter.

This setting is an admission ceiling, not a worker-count setting. Raising it
does not create threads or increase acquisition concurrency by itself; it
permits up to the configured number of concurrent calls when callers already
execute concurrently. Keep the default at 1 until provider-specific rate-limit,
memory, ordering and durability QA justifies a change.

Retries, exponential backoff, request timeouts, provider quotas, chunk sizes,
authentication and transport heartbeat/reconnect semantics are not universal:
they remain owned by each provider's typed configuration. The capability
registry selects providers and validates supported datasets; it is not a
scheduler or retry engine. Do not add provider-neutral settings for semantics
that the shared acquisition layer cannot enforce.

## Kite provider acquisition policy

Provider-neutral request admission is owned by `market_data.acquisition`.
Provider-specific pacing, partitioning, authentication and transport lifecycle
controls remain under `market_data.kite`. They are loaded through the canonical settings loader and validated before
runtime use. Process environment overrides use nested MARKET_DATA__KITE__...
names; an explicit CLI value takes precedence over the configured polling cadence.

| Setting | Default | Bounds / purpose |
| --- | ---: | --- |
| authentication_timeout_seconds | 10 | 1–120 seconds for Kite authentication HTTP and manual callback waits |
| websocket_connect_timeout_seconds | 30 | 1–300 seconds for WebSocket connection establishment |
| websocket_reconnect_max_tries | 50 | 0–1,000 reconnect attempts |
| websocket_reconnect_max_delay_seconds | 60 | 1–300 seconds maximum reconnect delay |
| historical_request_min_interval_seconds | 0.34 | 0–60 seconds between historical REST requests |
| historical_1m_chunk_days | 60 | 1–60 days per 1-minute historical request |
| historical_day_chunk_days | 2000 | 1–2,000 days per daily historical request |
| candle_poll_seconds | 60 | 30–3,600 seconds for live 1-minute poll cadence and close grace |

The Kite provider enforces the configured historical chunk limit and shared
minimum start-to-start request interval inside `get_historical_candles`, so
scripts and runtime callers cannot bypass those controls by requesting a larger
range. The `capture_historical_candles.py` CLI writes provider-returned 1m and
daily records to audited Bronze journals; the capture consumer is the sole
Bronze-to-Silver writer. The compatibility `backfill_candles.py` and
`import_candle.py` commands delegate to this path and must not write legacy
`DuckDBStore`/ `spot_candles` storage. The daily rolling refresh remains owned by
`capture_daily_candles.py`. The kite_stream --candle-poll-seconds argument is an explicit runtime
override; when omitted, the typed configuration value is used. These settings
control acquisition load and request partitioning only. They do not alter
candle validation, source provenance, publication status, evidence readiness,
decision eligibility, or execution authority. Higher timeframes remain derived
from canonical 1-minute inputs according to the existing resampling contract.

## Reference-provider acquisition policy

`market_data.reference` owns provider-specific reference-feed transport and
freshness controls. RBI archive/result/notice requests use the configured HTTP
timeout; NSE's exact-session F&O contract-master download uses its own timeout;
and the Kite matched-futures forward adapter uses its configured maximum quote
age. India VIX, RBI, NSE and Kite reference REST calls share the process-wide
`ProviderRequestLimiter` configured under `market_data.acquisition`. The
reference adapters do not create independent concurrency pools. Provider
selection, source authority, expiry/session semantics and the existing
fail-closed freshness checks remain unchanged.

## Medallion store-owner observability

The `scripts/run_medallion_store_owner.py` launcher writes stdout and stderr to
both the console and a rotating UTF-8 log. By default the log is
`logs/medallion-store-owner.log` relative to the working directory; override
it with `--log-file <path>`. Rotation occurs at 20 MiB with five backup files.
The launcher emits a startup record (including PID, revision, mode and log
path), and continuous mode emits an `OWNER_PROCESS_ALIVE` heartbeat at least
every five seconds (or at the configured polling interval when longer).

The heartbeat proves only that the launcher heartbeat thread is alive; it does
not prove that a Medallion ingestion cycle completed or that the database is
making progress. Capture ingestion emits session-started and per-segment
started/ingested events, including record counts, payload bytes and elapsed
append time. These events make a slow segment distinguishable from a stalled
owner. The launcher persists unhandled exception details and tracebacks before
closing the log stream.

The owner is intentionally continuous unless `--once` is supplied. Stop it
with Ctrl+C; the launcher records the stop and exit events. Do not start a
second owner while the first holds the governed store lock.

## Medallion owner run reports

Every owner invocation writes a durable report beneath
`reports/medallion/owner-runs/<run_id>/` by default. Override the root with
`--report-dir <path>`. Each run directory contains:

- `summary.json` — canonical machine-readable outcome records, status counts,
  ingestion totals, run identity, revision, timestamps, duration, warnings and
  failures.
- `summary.md` — an operator-readable rendering of the same summary.

Both files are written through temporary files followed by atomic replacement.
Run IDs combine a UTC timestamp and random suffix so reports from separate
invocations do not overwrite one another. Reports are append-only by run ID;
retention and archival are operator-managed.

The report status is independent of process exit status. `SUCCESS` means no
known failure or warning outcome was returned. `PARTIAL` means the owner
completed its pass but one or more returned outcomes were blocked, rejected,
not ingested, or failed. `FAILED` means the invocation raised an unhandled
exception. `INTERRUPTED` records an operator interruption. A one-shot owner
returns exit code 2 for `PARTIAL` or `FAILED`, zero for `SUCCESS`, and 130
for an interruption.

Continuous mode writes a terminal invocation report when it stops or fails;
its current report contains process lifecycle metadata rather than a complete
history of every polling cycle. The rotating owner log remains the detailed
live telemetry source. Do not interpret a successful process exit or report
write as proof of publication, decision eligibility, or live execution
authority.


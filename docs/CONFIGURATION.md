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

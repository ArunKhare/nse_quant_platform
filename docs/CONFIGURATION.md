# Configuration

## Precedence

1. Process environment variables — deployment overrides and secrets.
2. .env — local secrets and machine-specific overrides.
3. config/settings.yaml — version-controlled, non-secret global parameters.
4. Pydantic defaults — documented safe fallbacks for optional settings.

The explicit load_settings(path) argument overrides NSE_QUANT_SETTINGS for the YAML file path. Nested environment overrides use SECTION__FIELD (for example, MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS). Environment and dotenv values override YAML values.

## Placement and ownership

| Value type | Canonical owner | Examples / rule |
|---|---|---|
| Credentials and tokens | Environment / .env | Kite, Telegram and authenticated loopback tokens; never commit values |
| Deployment parameters | config/settings.yaml and typed Pydantic model | Runtime intervals, paths, resource limits, feature enablement and policy thresholds |
| Domain invariants | core/constants.py or domain contract | Market-session definitions, annualisation and solver bounds; do not expose immutable invariants as deployment knobs |
| Strategy parameters | Versioned strategies configuration / Strategy Catalog | Strategy-specific risk, exits, eligibility and evidence policy |
| Per-run controls | CLI | Explicit invocation scope such as --seconds, --once or --config; do not silently persist as global defaults |
| Derived values | Owning component | Values calculated from canonical settings; do not duplicate in YAML |

## Wiring contract

- Every runtime-affecting deployment parameter must have one typed owner, a validated range or domain rule, a documented default, and a runtime consumer.
- Components receive typed settings through their construction boundary. Runtime components must not independently parse YAML.
- Environment overrides use the existing Pydantic nested delimiter (__) and must not bypass model validation.
- Secrets are excluded from effective-configuration logs and configuration fingerprints.
- Critical missing or invalid settings fail at startup. Optional capabilities remain explicitly disabled unless enabled by governed configuration.
- Record the effective configuration identity with durable evidence when configuration can affect ingestion, analytics, publication or decisions.
- Do not expose strategy-versioned parameters as global application settings, and do not turn immutable domain invariants into tunable settings.
- A setting is not considered wired merely because it appears in YAML or a model; tests must prove propagation to its runtime consumer.

## Medallion ingestion

medallion.ingestion.segment_prepare_workers controls bounded segment read/checksum/parse/validation workers. It defaults to 2 and accepts integers from 1 through 8. Workers prepare immutable segment payloads only; ordered Bronze persistence remains serialized through the single Medallion owner/writer. Environment override: MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS.

## Configuration audit status

This file defines the wiring standard. Repository-wide completion is incremental: each domain must be inventoried for YAML fields, Pydantic fields, environment reads, constructor defaults, CLI overrides and runtime consumers. Do not claim complete configuration coverage until that inventory has no unexplained orphan, duplicate or unvalidated runtime parameter and its propagation tests pass.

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

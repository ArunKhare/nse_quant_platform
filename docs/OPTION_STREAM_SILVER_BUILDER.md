> **ARCHIVED — 2026-12-12:** This guide describes the retired enriched option-stream Silver/Gold builder and commands. The builder modules, scripts, tests and standalone worker are no longer present or supported. Do not run the historical commands below. The operator waived enriched-sidecar historical reconciliation/backfill. Current source and analytical boundaries are documented in `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` and `docs/LEGACY_ANALYTICS_RETIREMENT_AUDIT.md`.

# Option Stream Silver Builder

Builds Silver option-stream observations strictly from dedicated Medallion Bronze.

## Commands

Dry run:

```powershell
uv run python scripts/migration/build_option_stream_silver.py `
  --bronze-db .\data\medallion_bronze.duckdb `
  --silver-db .\data\medallion_silver.duckdb `
  --underlying NIFTY `
  --start-date 2026-10-18 `
  --end-date 2026-11-18 `
  --code-revision <git-sha> `
  --mode dry-run
```

Apply:

```powershell
uv run python scripts/migration/build_option_stream_silver.py `
  --bronze-db .\data\medallion_bronze.duckdb `
  --silver-db .\data\medallion_silver.duckdb `
  --underlying NIFTY `
  --start-date 2026-10-18 `
  --end-date 2026-11-18 `
  --code-revision <git-sha> `
  --mode apply
```

## Safety

- Reads Bronze read-only.
- Writes only to dedicated Silver DB.
- Preserves Bronze lineage pins.
- Preserves missing values.
- Quarantines invalid rows; does not repair them.
- No trading, live acquisition, decision eligibility, or production cutover.


## Live processing

The same Silver normalizer now accepts the explicit live-provider artifact
`live-option-stream-snapshot@2` in addition to historical
`legacy-option-stream-snapshot@1` artifacts. Live snapshots are partitioned
by underlying, capture timestamp, and expiry, so one Silver revision and one
Gold feature set never aggregate option contracts from different expiries. It
retains the Bronze snapshot, event, envelope, batch recording fingerprint,
and source label on every observation and revision. Silver writes are versioned as
`option-stream-silver@2`, audited through `medallion_audit`, and recorded
in `silver.option_stream_attempts`.

For continuous live processing, run the independent worker:

```powershell
uv run python scripts/run_option_stream_medallion.py
```

The worker owns only the dedicated option-stream Silver and Gold databases.
It opens Bronze read-only for bounded payload retrieval and closes it before
writing Silver. It processes at most 100 new Bronze snapshots per poll. The
existing `option_chain_features@1` Gold builder is reused; it now verifies
the audited Silver job when the Silver revision carries one.

Gold remains analytical and has
`decision_eligibility_asserted=false`. This tranche does not make the current
Gold feature set a published decision-ready artifact and does not wire it into
the paper-loop hot path. The paper loop continues to consume validated
operational market-state snapshots. A future decision-ready Gold publication
requires its own point-in-time contract, publication/freshness policy, and
consumer acceptance tests.

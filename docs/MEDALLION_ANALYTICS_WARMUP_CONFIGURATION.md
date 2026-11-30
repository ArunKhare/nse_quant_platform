# Medallion Analytics Warmup Configuration

## Purpose

This configuration governs which NSE instruments and analytics-family/timeframe
scopes may be evaluated by the Medallion warmup runtime. It is separate from
strategy universes, research evidence plugin settings, and
`market_data.index_instrument_tokens`.

The instrument scope is an explicit list of canonical NSE symbols and Kite
instrument tokens. No index list, strategy underlying list, or discovered
market-data symbol is implicitly promoted into this scope.

## Runtime implementation status

The typed settings model, validation, and owner integration are implemented.
The existing `MedallionCaptureConsumer` invokes warmup after each capture
ingestion pass, using the same open `medallion.duckdb` connection and the
existing exclusive owner lock. No second writer, scheduler process, or
database is introduced.

Execution remains disabled by default. Enabling requires both a non-empty
explicit instrument list and a non-empty versioned policy registry. The
production YAML intentionally leaves both lists empty and `enabled: false`.

When enabled:

- Only explicitly configured instruments and family/timeframe policies run.
- At most `max_instruments_per_cycle` instruments are evaluated per owner
  cycle; due instruments are ordered by oldest evaluation time so a larger
  universe is serviced fairly.
- Per-instrument cadence is persisted in
  `analytics_warmup.runtime_schedule`, surviving owner restarts.
- The current checkpoint head is hash-, scope-, and audit-verified before it
  is used as the expected CAS predecessor.
- New source-backed checkpoints use the existing immutable audited checkpoint
  store. Empty-source results are reported but are not persisted as checkpoints,
  because the store requires exact non-empty source lineage.
- The adapters currently recompute their bounded history windows on each due
  evaluation. The checkpoint is used for lineage and CAS continuity; it is
  not yet an incremental calculation cache.
- A warmup exception is isolated to that instrument for the cycle and recorded
  as a failed schedule attempt; the owner continues with other due instruments.

## Configuration shape

The default configuration is deliberately inert:

```yaml
medallion:
  warmup:
    enabled: false
    evaluation_interval_seconds: 60
    max_instruments_per_cycle: 5
    instruments: []
    policies: []
```

An explicitly configured scope has this shape (illustrative identity only;
policy thresholds must be reviewed and approved before use):

```yaml
medallion:
  warmup:
    enabled: false
    evaluation_interval_seconds: 60
    max_instruments_per_cycle: 5
    instruments:
      - symbol: NIFTY
        instrument_token: 256265
    policies:
      - policy_id: reviewed-har-rv-nifty
        policy_version: "1.0.0"
        analytics_family: realized_volatility
        timeframe: 1d
        minimum_observations: 274
        minimum_window_seconds: 20000000
        maximum_age_seconds: 86400
        maximum_gap_seconds: 172800
      - policy_id: reviewed-mtf-60m-nifty
        policy_version: "1.0.0"
        analytics_family: multi_timeframe_trend
        timeframe: 60m
        minimum_observations: 61
        minimum_window_seconds: 3600
        maximum_age_seconds: 7200
        maximum_gap_seconds: 0
```

The sample values are schema illustrations, not approved production policies.
The setting remains `enabled: false`.

## Validation contract

- Instrument symbols must be canonical uppercase strings without whitespace.
- Instrument tokens must be positive integers.
- Symbols and tokens must each be unique within the configured scope.
- Every policy must have a non-empty policy ID and version.
- A family/timeframe pair may have only one active policy entry in this registry.
- Policy IDs must be unique.
- `realized_volatility` supports only `1d` and requires at least 274
  observations, matching the HAR-RV adapter's minimum daily RV sample.
- `multi_timeframe_trend` supports only `1m`, `15m`, and `60m`, with
  minimum observations of 60, 16, and 61 respectively, matching the adapter.
- Freshness, gap, history-window, and dependency requirements are explicit
  policy fields; the settings layer does not silently choose thresholds.
- Enabling without both explicit instruments and policies is rejected.

## Runtime ownership and safety

Runtime execution runs inside the existing `MedallionCaptureConsumer`
owner process, using its already-open `medallion.duckdb` connection while the
existing exclusive owner lock is held. It introduces no second writer,
scheduler process, database, or cross-store side effect.

The runtime evaluates only configured instruments and policy scopes, persists
source-backed checkpoints through the existing audited compare-and-swap store,
and applies bounded work per owner cycle. It does not run once per captured tick.

Warmup state is an analytics-initialization signal only. It does not publish
Gold, create a point-in-time decision context, or grant decision eligibility.
All warmup results retain `decision_eligible=false`.

## Remaining acceptance gates and operational validation

1. Disabled configuration performs no warmup evaluation or checkpoint writes.
2. Enabled configuration evaluates only explicitly listed symbol/token pairs.
3. Only configured family/timeframe policies are evaluated; no timeframe is
   inferred or added.
4. A policy change changes its canonical policy hash; checkpoint restore rejects
   a prior checkpoint under a different policy hash.
5. Evaluation remains bounded by configured instrument limits and cadence,
   including fair service across restarts.
6. Checkpoint heads, hashes, scope identity, and successful audit lineage are
   verified before advancing the CAS head.
7. Exact source pins, CAS conflict handling, idempotent retry, and fail-closed
   behavior remain intact.
8. Warmup never asserts publication or decision eligibility.
9. Operational acceptance covers sustained multi-instrument runtime, restart,
   disk-full, process termination, and Medallion database restoration.

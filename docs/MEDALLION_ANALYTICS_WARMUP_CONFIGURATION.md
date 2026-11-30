# Medallion Analytics Warmup Configuration

## Purpose

This configuration governs which NSE instruments and analytics-family/timeframe
scopes may be evaluated by the Medallion warmup runtime. It is separate from
strategy universes, research evidence plugin settings, and
`market_data.index_instrument_tokens`.

The instrument scope is an explicit list of canonical NSE symbols and Kite
instrument tokens. No index list, strategy underlying list, or discovered
market-data symbol is implicitly promoted into this scope.

## Current implementation boundary

The typed settings model and validation are implemented under
`medallion.warmup`. Runtime scheduling and adapter invocation are not yet
connected to the Medallion owner. The setting is therefore disabled by default
and remains configuration-only in this tranche.

Do not enable warmup until the runtime integration tranche is implemented and
accepted. Enabling requires both a non-empty explicit instrument list and a
non-empty versioned policy registry.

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

The next integration step must run inside the existing
`MedallionCaptureConsumer` owner process, using its already-open
`medallion.duckdb` connection while the existing exclusive owner lock is held.
It must not introduce a second writer, scheduler process, database, or
cross-store side effect.

The runtime must evaluate only configured instruments and policy scopes,
persist checkpoints through the existing audited compare-and-swap warmup store,
and apply bounded work per owner cycle. It must not run once per captured tick.

Warmup state is an analytics-initialization signal only. It does not publish
Gold, create a point-in-time decision context, or grant decision eligibility.
All warmup results retain `decision_eligible=false`.

## Acceptance gates for runtime integration

1. Disabled configuration performs no warmup evaluation or checkpoint writes.
2. Enabled configuration evaluates only explicitly listed symbol/token pairs.
3. Only configured family/timeframe policies are evaluated; no timeframe is
   inferred or added.
4. A policy change changes its canonical policy hash and invalidates reuse of
   prior checkpoints under the changed policy.
5. Evaluation is bounded by configured instrument limits and cadence.
6. Restart recovery uses the existing checkpoint head and exact source pins.
7. Audit lineage, CAS conflict handling, idempotent retry, and fail-closed
   behavior remain intact.
8. Warmup never asserts publication or decision eligibility.

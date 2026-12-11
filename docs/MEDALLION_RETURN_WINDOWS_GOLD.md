# Medallion-native return-window Gold

## Purpose and boundary

`medallion-return-windows-gold@1` is the native analytical replacement foundation for the retained legacy fixed-elapsed return-window calculation. It reads canonical provider-candle Silver directly and has no imports from legacy market geometry, candle-return, return-window, bundle, publication or admission modules.

This is a research Gold dataset only. Every build and observation keeps
`publication_asserted=false` and `decision_eligibility_asserted=false`. It does not create a strategy input, admission, paper-loop decision, risk result or execution permission.

## Source contract

The builder reads `silver.market_candles_1m` for the requested symbol/token and:
- uses only completed 1-minute candles whose candle end is strictly before `as_of`;
- uses only rows with `origin_kind='historical_import'`, non-null provider identity, and both publication/eligibility flags false;
- selects the latest recorded revision per stable source observation identity, with `recorded_at <= as_of`;
- validates source identity hashes, retained source-payload hash, aware source clocks, and normalized OHLCV domain constraints;
- records exact observation/revision/event/envelope/payload/capture/source/time/job lineage in the source manifest.

The builder is provider-neutral at the Silver boundary: it does not parse Kite-specific source payload fields or assume a provider name. Source payload bytes are retained and hash-checked; normalized Silver columns are the analytical inputs. This does not certify provider authenticity or independent availability.

## Explicit calculation policy

The caller supplies `ReturnWindowPolicy(window_returns, cadence_microseconds)`:
- `window_returns` is bounded to 2..256 and requires N+1 consecutive retained observations.
- `cadence_microseconds` is bounded to 1..86,400,000,000 and must match every adjacent timestamp in a complete window.

The kernel emits one output for every retained source observation, including warmup and unavailable windows. It never bridges gaps, skips invalid observations, imputes, forward-fills, pads, or silently drops unavailable rows.

For each complete window it calculates exact rational:
- `sum_squared_simple_returns = sum(r_i * r_i)`
- `mean_squared_simple_returns = sum_squared_simple_returns / N`

The result is not log-return realized variance, sample variance, standard deviation, annualized volatility, conventional realized volatility, or a session/calendar coverage assertion. Exact rational arithmetic is based on the stored binary64 close values. Rational growth, row count, and serialized payload have explicit bounds; overflow rejects the build.

The cadence policy is a reviewed research assumption. It does not infer an exchange calendar or make a continuous window across overnight/session breaks. Those rows remain unavailable when their elapsed timestamp gap violates the supplied cadence.

## APIs

Module: `src/nse_quant/data_platform/medallion_return_windows_gold.py`

- `ReturnWindowPolicy(window_returns, cadence_microseconds)`
- `initialize_return_windows_gold(conn)`
- `publish_return_windows_gold(conn, symbol, instrument_token, policy, as_of, evaluated_at, actor_id, code_revision)`
- `read_return_windows_gold(conn, build_id)`
- `replay_return_windows_gold(conn, build_id, actor_id, code_revision)`

Build identity binds the version, symbol/token, policy, as-of clock, exact source manifest and complete output payload. Persistence uses the Medallion `AuditLedger` and immutable build identity. Reader integrity checks verify payload, source manifest, policy, schema version and recomputed build ID. Replay re-reads Silver at the original as-of clock and requires exact build/payload/manifest equality.

## Acceptance still required

This first tranche establishes the native Silver-to-Gold calculation and immutable build/replay boundary. It does NOT yet replace the existing native window-refusal v1 evidence contract.

Next implementation stages:
1. Add native Gold current-observation/read validation suitable for a refusal consumer, including independently bracketed reads of the same immutable build and full recording metadata.
2. Define a separately versioned refusal-evidence v2 codec/recording that retains two complete native observations, compares full bytes and supports exact frozen replay.
3. Add v1 compatibility replay and migration tests before switching fresh refusal assessment to v2.
4. Re-run import/call-site inventory; retire legacy calculation/publication/admission modules only after no supported refusal or archive replay path imports them.

No legacy source database, original source rows, existing refusal receipts, publication/admission records, audit history, manifests or rollback evidence may be deleted by this work.

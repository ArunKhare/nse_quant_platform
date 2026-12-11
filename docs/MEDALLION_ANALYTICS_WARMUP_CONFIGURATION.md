# Medallion Analytics Warmup and Active Instrument Scope

## Purpose

> **Current-state reconciliation — 2026-12-11**  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`  
> Base inspected HEAD: `252c5929c5b41778b83f9ead6be3750d25601350`  
> The checked-in `config/settings.yaml` now sets `medallion.warmup.enabled: false`. The four versioned MTF policy definitions (1m, 15m, 60m and 4h), 60-second evaluation interval and five-instrument cycle limit are retained unchanged for review. The owner warmup scheduler therefore remains inactive under the checked-in configuration until empirical Silver-coverage review and explicit threshold approval are complete. No realized-volatility warmup policy is configured.  
>  
> Warmup evaluation/checkpointing is distinct from Gold feature construction and paper-loop decision-context cache warmup. Environment variables and `.env` values override YAML; deployments must not set `MEDALLION__WARMUP__ENABLED=true` before approval.  
>  
> The legacy enriched option-stream Bronze-to-Silver/Gold path remains present in the owner, and the decision-context option-chain resolver still has a legacy cohort fallback. Native-only resolution and legacy producer retirement are not yet complete.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized.
  
> Inspected branch: `chore/legacy-analytics-retirement-20261210`  
> Inspected HEAD: `d19f71d9421ccc52778dc1cf1fc8b4008bf8b691`  
> This addendum supersedes older "current status" statements below; dated implementation checkpoints remain historical evidence.  
>  
> The checked-in `config/settings.yaml` currently sets `medallion.warmup.enabled: true`, with four versioned `multi_timeframe_trend` policies (1m, 15m, 60m and 4h), a 60-second evaluation interval and a five-instrument cycle limit. The MTF policy review still identifies those thresholds as candidates pending empirical coverage review. This is a configuration/governance mismatch, not evidence of policy approval or strategy readiness. No configuration change is made by this documentation correction. Warmup evaluation/checkpointing is distinct from Gold feature construction and paper-loop context-cache warmup; no realized-volatility warmup policy is configured.  
>  
> The legacy enriched option-stream Bronze-to-Silver/Gold path remains present in the owner, and the decision-context option-chain resolver still has a legacy cohort fallback. Native Research Black-76 Gold scheduling is implemented, but `medallion_audit.option_chain_gold_schedule` remains shared with the legacy cohort path. Native-only resolution and legacy producer retirement are not yet complete.  
>  
> The supported paper runner remains paper-only; live order execution and positive decision eligibility are not authorized.

Warmup policies are applied to instruments discovered from active Medallion
processing inputs. The runtime does not require a manually maintained
symbol/token list in `config/settings.yaml`.

The active processing scope is an operational projection derived from
`silver.market_candles_1m`. A pair is admitted only when:

- It has a 1m candle in the latest completed regular NSE session.
- The source is `kite_rest_historical` with origin `historical_import`.
- The Silver row remains a source observation, not a published or
  decision-eligible record.
- Its exact normalization job and sealed-session ingestion parent both have
  successful terminal audit states.
- Its symbol/token pair is unambiguous within the admitted session and agrees
  with the latest known mapping for that symbol and token. Token remaps require
  explicit identity review; they are not silently accepted.

The owner-maintained projection is
`medallion_audit.instrument_processing_registry`. It records first-seen and
last-seen session metadata and deactivates pairs absent from the latest
completed regular session. It does not rewrite source observations.

## Identity and admission boundaries

The native Kite instrument-reference pipeline is not treated as a canonical
instrument identity service. Its current consumer provides pinned provider-token
row references, not globally stable contract identity or an underlying mapping.
No underlying is inferred from provider names, expiry, symbols or token
heuristics.

Live `silver.market_observations` rows contain instrument tokens but do not
provide a verified symbol/token binding in the current Medallion contract.
Tick-only tokens therefore remain outside this analytics registry until a
separately governed identity binding exists.

Historical candle rows are eligible because their normalizer verifies the
symbol/token pair against the exact source payload and the owner admits only
sealed, audited capture sessions. Older-only historical imports do not keep an
instrument active: the pair must have a candle in the latest completed regular
NSE session.

This is a current processing-scope rule, not a claim of timeless instrument
identity, historical validity, publication or decision eligibility.

## Canonical candle warm-up contract

The canonical candle inputs are deliberately limited to two independently
captured Kite intervals:

- `1m` — provider historical candles captured into Bronze and normalized to
  `silver.market_candles_1m`. This is the only intraday source interval.
- `day` — provider daily candles captured in a separate sealed session and
  normalized to `silver.market_candles_1d`. Daily bars are never synthesized
  from 1m bars for the institutional-regime daily price-action input.

The governed NSE-session resampler derives 15m, 60m (1h) and 4h bars from the
validated 1m source. It anchors buckets to the exchange session open, rejects
missing/duplicate/conflicting source minutes, and never emits truncated
higher-timeframe buckets. Do not fetch 15m, 60m or 4h independently as canonical
sources.

The institutional-regime assembler consumes the exact Kite daily observations
from `silver.market_candles_1d`, pins their source revisions in
`daily_candle_manifest`, and fails closed when any of the required consecutive
daily sessions is absent. The existing 1m-derived daily aggregates remain
separate inputs for intraday-derived spot-feature calculations; they are not a
fallback for the institutional-regime daily source.

### Kite acquisition bounds

- Kite minute history supports up to 60 calendar days per request, not a 60-day
  total-history limit. The runner fetches the requested 1m range in consecutive
  60-day chunks, subject to instrument-specific historical availability.
- Daily history is requested independently and can be fetched in chunks of up
  to 2,000 calendar days per request. Daily requests use exchange-local
  date-only bounds; minute requests retain exchange-local date-time bounds.
- Historical requests are paced below three requests per second to stay within
  Kite's documented/community-published historical API rate guidance.
- When `--warmup-from` and `--warmup-to` are supplied without daily range
  flags, the runner also requests 900 calendar days of daily history ending at
  `--warmup-to`. This is intended to cover the 268 consecutive sessions
  required by institutional-regime price-action history.
- Daily range can be controlled independently with
  `--daily-warmup-from` and `--daily-warmup-to`.
- Only completed 1m bars and completed NSE daily sessions are journaled.
- Each interval is captured in its own sealed journal session and normalized by
  the single Medallion owner. Capture acknowledgements do not imply Silver
  completion, Gold publication or decision eligibility.

Example capture-only warm-up requesting all available history from a broad 2015
start date (the actual earliest returned candle depends on the instrument):

```powershell
python -m nse_quant.market_data.kite_stream --capture-only --seconds 60 --warmup-from 2015-01-01T00:00:00+05:30 --warmup-to 2026-12-08T15:30:00+05:30 --daily-warmup-from 2015-01-01T00:00:00+05:30 --daily-warmup-to 2026-12-08T15:30:00+05:30
```

For a shorter daily warm-up, omit the daily flags; the runner defaults to 900
calendar days ending at `--warmup-to`. For a different daily range, supply both
daily flags. The two intervals have different maximum request windows, so they
are chunked independently.

## Runtime behavior

- Registry reconciliation occurs at owner startup and after successful
  historical candle-session ingestion, not on each captured tick or decision.
- Spot Features, MTF, HAR-RV and analytics warmup consume the active registry.
- VRP remains restricted to configured native-surface underlyings and exact
  IV30/HAR-RV pins.
- Six-family decision-context publication and Gold coverage are restricted to
  enabled strategy underlyings intersected with the active registry. Every
  family pin remains mandatory.
- Due work is selected in SQL with persisted family schedules, an oldest-due
  ordering and a hard batch limit; the owner does not materialize the complete
  schedule or active universe in Python for each family cycle.
- Registry reconciliation runs at startup, after a successful candle-session
  ingestion, and when the latest completed regular session date changes.
- Discovery and Gold production run in the Medallion owner; the paper decision
  loop does not perform instrument discovery.

The legacy `medallion.warmup.instruments` setting remains parseable for
configuration compatibility but is ignored by runtime discovery. Policies
remain explicit, versioned and reviewed; no thresholds or timeframes are
inferred from the instrument universe.

## Configuration

```yaml
medallion:
  warmup:
    enabled: false
    evaluation_interval_seconds: 60
    max_instruments_per_cycle: 5
    instruments: []  # legacy compatibility only; ignored
    policies:
      - policy_id: mtf-1m
        policy_version: "1.0.0"
        analytics_family: multi_timeframe_trend
        timeframe: 1m
        minimum_observations: 60
        minimum_window_seconds: 3600
        maximum_age_seconds: 1800
        maximum_gap_seconds: 0
      - policy_id: mtf-15m
        policy_version: "1.0.0"
        analytics_family: multi_timeframe_trend
        timeframe: 15m
        minimum_observations: 16
        minimum_window_seconds: 3600
        maximum_age_seconds: 7200
        maximum_gap_seconds: 0
      - policy_id: mtf-60m
        policy_version: "1.0.0"
        analytics_family: multi_timeframe_trend
        timeframe: 60m
        minimum_observations: 61
        minimum_window_seconds: 3600
        maximum_age_seconds: 7200
        maximum_gap_seconds: 0
      - policy_id: mtf-4h
        policy_version: "1.0.0"
        analytics_family: multi_timeframe_trend
        timeframe: 4h
        minimum_observations: 16
        minimum_window_seconds: 1296000
        maximum_age_seconds: 259200
        maximum_gap_seconds: 0
```

Enabling warmup requires a non-empty versioned policy registry, not an
instrument list. The checked-in configuration keeps the owner scheduler
disabled while retaining the four candidate MTF policy records below. Their
thresholds remain pending the empirical review in
`docs/MTF_4H_POLICY_REVIEW.md`. No realized-volatility warmup policy is
configured. The runtime does not invent HAR-RV or MTF policy thresholds.

Configuration file resolution is deterministic:
- An explicit runner `--config` path takes precedence.
- Otherwise, `NSE_QUANT_SETTINGS` selects the YAML file when set in the process environment.
- Otherwise, `config/settings.yaml` is used.
- Process environment variables and `.env` values override YAML values; process
  environment values take precedence over `.env`.

The checked-in YAML keeps warmup disabled until empirical Silver coverage and
explicit threshold approval are complete. Environment and `.env` overrides can
still change the effective runtime configuration; verify that neither
`MEDALLION__WARMUP__ENABLED` nor an alternate `NSE_QUANT_SETTINGS` file enables
warmup before starting the owner. Do not interpret a READY checkpoint as
policy approval, Gold publication, strategy readiness or decision eligibility.

## Safety

Warmup state is an analytics-initialization signal only. It does not publish
Gold, create a point-in-time decision context, or grant decision eligibility.
All warmup results retain `decision_eligible=false`. Missing, ambiguous,
stale or incomplete source evidence remains fail-closed.

## Acceptance gates

1. Only exact admitted latest-session Silver candle pairs enter the registry.
2. Historical-only stale pairs are deactivated; failed/incomplete audit jobs
   are excluded.
3. Duplicate or remapped symbol/token identity blocks reconciliation and
   deactivates the prior active scope rather than selecting an arbitrary row.
4. Registry state survives owner restart and is reconciled at startup.
5. Warmup policies apply to every active processing pair, subject to bounded
   scheduling and cadence.
6. Decision-context scope is distinct from the wider analytics warmup scope
   and requires all six exact family pins for enabled strategy underlyings.
7. Tick-only tokens and native reference rows are not promoted without a
   governed symbol/token identity binding.
8. No discovery, relay I/O or Gold computation is introduced into the
   decision-critical thread.
9. Warmup never asserts publication or decision eligibility.
10. Sustained multi-instrument runtime, restart, disk-full, process termination,
    memory and latency tests remain required before production acceptance.

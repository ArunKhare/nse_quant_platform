# Medallion Analytics Warmup and Active Instrument Scope

## Purpose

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
    policies: []
```

Enabling warmup requires a non-empty versioned policy registry, not an
instrument list. The production configuration remains disabled until policy
definitions and thresholds are explicitly approved. The runtime does not
invent HAR-RV or MTF policy thresholds.

Configuration file resolution is deterministic:
- An explicit runner `--config` path takes precedence.
- Otherwise, `NSE_QUANT_SETTINGS` selects the YAML file when set in the process environment.
- Otherwise, `config/settings.yaml` is used.
- Process environment variables and `.env` values override YAML values; process
  environment values take precedence over `.env`.

The production YAML keeps warmup disabled with an empty policy registry. Do not
enable it through an environment override until the versioned policy definitions
and thresholds have been explicitly reviewed and approved.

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

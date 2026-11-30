# Native intraday IV30 source and rate policy

**Status:** Approved provisional research policy, 2026-11-30. This decision approves initial source selection and a provisional rate methodology only. It does not approve decision eligibility, paper-loop cutover, live execution, or retirement of the existing daily IV30 implementation.

## Decision

Use the existing provider-neutral acquisition and reference-data architecture. Begin with the currently available free/public sources and the existing Kite integration. Keep provider selection explicit and extensible; adding a provider must not require changing canonical dataset semantics or creating another writer/owner.

| Input | Initial source | Authority / use |
|---|---|---|
| Expiry and contract rules | NSE official contract specifications, circulars and holiday notices | Primary authority for exchange rules |
| Currently listed contracts and tradable instrument identity | Kite daily instrument master, reconciled against NSE rules | Operational contract discovery; not the authority for expiry rules |
| Live underlying spot and option quotes | Kite | Intraday observations |
| Matched forward | Kite NFO future matching underlying and expiry | Independently observed forward; no synthetic parity substitution |
| Initial risk-free proxy | Latest RBI-published 91-day T-bill primary auction cut-off YTM | Session-frozen, flat, provisional research proxy |

No automatic cross-provider fallback, source mixing, or provider selection by registration order is permitted. Conflicting source observations are quarantined for review.

## RBI 91-day T-bill proxy

### Source selection

The selected observation is the latest RBI-published **91-day Treasury Bill primary auction cut-off yield-to-maturity (YTM)** available at the start of the NSE trading session. Preserve the RBI auction result itself as the source observation, including the auction date, RBI publication date/time where available, cut-off price, quoted YTM, tenor, source URL/identifier and exact raw response bytes.

The RBI Weekly Statistical Supplement's 91-Day Treasury Bill (Primary) Yield series is an independent reconciliation/reference series. It is not to be silently substituted for a missing auction result. RBI DBIE historical series may be used for research/backfill only after its exact observation date, unit and publication metadata are verified.

Official source references:
- RBI T-bill auction result archive: https://www.rbi.org.in/Scripts/BS_PressReleaseDisplay.aspx
- RBI Weekly Statistical Supplement: https://www.rbi.org.in/scripts/WSSView.aspx
- RBI DBIE: https://data.rbi.org.in/DBIE/

As inspected on 2026-11-30, the RBI WSS dated 2026-11-27 displays the 91-day primary yield series and weekly observation dates. The RBI auction result dated 2026-11-25 reports a 91-day cut-off YTM of 5.8846%. These are source examples, not hardcoded values.

### Session freeze and freshness

- Resolve the latest published RBI auction result whose publication/availability time is no later than the NSE session start.
- Freeze that exact observation for the entire NSE trading session. Do not refresh or switch the rate during the session.
- Retain exact source record identity, raw-payload hash, auction date, publication/availability time, receipt time and session identifier.
- The observation must be no more than 10 calendar days old at session start. This permits one missed weekly auction cycle; the threshold is part of this methodology version and may only change through a new reviewed version.
- Missing, future-dated, malformed, non-finite, unit-ambiguous or stale observations make the intraday surface unavailable. Do not use zero, a hardcoded rate, a stale prior session value, or a non-RBI fallback.

### Conversion to the surface convention

The RBI cut-off YTM is retained as quoted in source units (percent per annum). Convert to decimal annualized simple yield (y), then derive the equivalent continuously compounded annual rate over the 91-day reference tenor using ACT/365:

`T = 91 / 365`

`r_cc = ln(1 + y * T) / T`

This conversion preserves the discount factor over the 91-day reference tenor: `exp(-r_cc * T) = 1 / (1 + y * T)`. It is a platform methodology conversion, not a claim that RBI publishes a continuously compounded rate. Apply the same resulting `r_cc` to every expiry in the intraday IV30 surface: no tenor interpolation, curve splice, expiry-specific claim or parity-derived rate is implied.

The methodology identifier is **`rbi-91d-tbill-flat-proxy@1`**. Persist the source YTM, source tenor, ACT/365 convention, conversion formula/version, derived continuous rate, source timestamps and exact source pins together. A change in source series, tenor, conversion, freshness threshold or freeze semantics requires a new methodology version.

## Silver and resolver design consequence

The existing `RiskFreeRateNormalizer` models a directly supplied expiry-specific continuously compounded rate. It must not be misused to label the RBI auction observation as if it were an observed expiry-specific rate.

Add a separate provider-neutral dataset/normalizer for the single RBI 91-day auction observation (for example, `risk_free_rate_proxy`). Bronze retains the exact RBI source payload. Silver validates the auction observation and preserves its native YTM convention and clocks. The exact-pinned native-surface resolver then consumes the pinned Silver observation plus the explicit methodology version and session freeze context, derives one flat continuous rate, and materializes the per-expiry rate map required by the existing surface artifact contract. Every derived expiry entry must link to the same exact source record and methodology version.

This keeps raw source evidence distinct from the derived valuation input and avoids duplicating the RBI observation as multiple fictitious expiry-specific source records. The existing direct expiry-specific `risk_free_rate` normalizer remains available for future providers that genuinely supply expiry-specific rates.

## Surface quality and eligibility

Every surface using this proxy must expose:
- `quality_status=PROVISIONAL_RBI_91D_FLAT_PROXY`
- `rate_methodology_id=rbi-91d-tbill-flat-proxy@1`
- RBI source auction date, publication/availability clock and source-record ID
- Session-frozen timestamp/session ID
- Source YTM and derived continuously compounded rate
- Exact Bronze batch/manifest and Silver revision/context pins
- `decision_eligibility_asserted=false`

The proxy is approved for provisional research/monitoring only. It does not establish institutional-grade risk-free curve accuracy and must not make an otherwise ineligible surface decision-eligible.

## Other source and provider rules

### NSE expiry calendar

NSE official contract specifications, circulars and holiday notices govern expiry rules. Kite's daily instrument master is used to discover currently listed contracts and cross-check actual listed expiries. Do not hardcode a weekday rule as a substitute for current NSE notices. If NSE and Kite disagree, quarantine the discrepancy; do not silently rewrite either source.

### Kite matched forward

Use the Kite NFO future for the same underlying and expiry as the option surface. Prefer a quality-validated bid/ask midpoint. Validate quote freshness, spread, depth and timestamp alignment against explicit, versioned thresholds. Do not synthesize a matched forward from spot plus the RBI proxy or silently substitute put-call parity. Thresholds must be calibrated against captured Kite distributions before production use.

### Provider extensibility

The existing `MarketDataProviderRegistry`, `ProviderCapability`, `ProviderRequest`, `ReferenceDataProvider` and `ProviderPayload` contracts remain the extension points. Each provider adapter owns vendor-specific transport, authentication, throttling, retries and native decoding. Canonical Bronze/Silver schemas, source authority, quality policy, Gold analytics and decision eligibility remain platform-owned.

Future providers (for example, other broker APIs or licensed data vendors) must be added as explicit adapters with declared capabilities and independent source-policy review. No automatic failover or cross-vendor blending is introduced.

## Ownership and exclusions

- `kite_stream` remains the sole live market-data capture owner/writer.
- It must not open or write `medallion.duckdb` as a competing writer.
- The existing Medallion owner remains the sole Medallion writer and consumes only verified capture sessions.
- Bronze preserves source observations; IV, Greeks, IV30 and converted rates are derived analytics, not Bronze source fields.
- Existing daily IV30 behaviour and its implementation are unchanged.
- The native intraday surface sidecar remains available until the unified Medallion path is separately accepted.
- No decision, paper-loop, broker execution or eligibility changes are included.

## Data rights gate

Public availability is not equivalent to unrestricted data rights. Before enabling durable Kite raw-data retention or displaying/redistributing derived outputs outside the private platform, confirm the applicable Kite Connect terms and obtain written clarification where necessary. This gate is separate from provider-neutral code and test work.

## Implementation sequence

1. Record and preserve this source/methodology decision.
2. Add RBI 91-day auction observation Bronze/Silver support using the existing provider-neutral reference pipeline; do not alter the existing direct expiry-rate normalizer.
3. Extend the exact-pinned resolver to consume the pinned RBI proxy observation and session freeze context and derive the flat per-expiry continuous-rate artifact.
4. Add Kite matched-forward and NSE/Kite expiry reconciliation adapters using existing registry/ingestion contracts.
5. Add source freshness, quote-quality, replay, session-freeze, provenance and provisional-quality tests.
6. Validate daily/intraday surface equivalence and retain the daily IV30 path and sidecar until separately accepted.

## Acceptance criteria for the provisional rate path

- The source is an exact RBI 91-day auction observation available no later than the recorded session-freeze timestamp.
- The selected observation is at most 10 calendar days old.
- The rate is frozen for the full session and cannot change on subsequent intraday refreshes.
- Raw source bytes and source/receipt clocks are preserved in Bronze.
- Silver replay verifies the exact source record and normalizer version.
- The conversion formula and methodology version are explicit and deterministic.
- Every expiry uses the same derived flat rate and links to the same exact RBI source record.
- Missing/stale/invalid input fails closed.
- Surface quality is provisional and decision eligibility remains false.
- Existing daily IV30 tests and behaviour remain unchanged.

## External evidence checked

- RBI Weekly Statistical Supplement dated 2026-11-27: 91-Day Treasury Bill (Primary) Yield row and weekly observation dates.
- RBI 91-day T-bill auction result dated 2026-11-25: cut-off YTM reported as 5.8846%.
- RBI DBIE catalogue exposes the 91-Day Treasury Bill Yield indicator; observation-date metadata must be checked before using it as a historical source.


## Implementation status — 2026-11-30

The feature branch now contains:
- `RBI91DayTBillAuctionProvider`: official RBI archive discovery, 91-day
  auction-result parsing and cross-check against the linked auction notice;
- `RBI91DayTBillYieldNormalizer`: a separate
  `risk_free_rate_proxy` Silver contract retaining native YTM semantics,
  exact response hashes and source/receipt clocks;
- `resolve_rbi_91day_flat_proxy_artifact`: exact Silver-pin/source-record
  selection, session-start freshness checks, ACT/365 conversion, flat
  per-expiry rate artifact and provisional metadata;
- focused parser, normalizer, conversion, stale-input and session-boundary
  tests.

The RBI page exposes a date-only publication date, not a precise publication
timestamp. The adapter therefore records its own `first_seen_at` when it
successfully captures the result and corresponding auction notice. This is
the point-in-time availability clock used by the resolver. It is not a claim
about the exact time RBI published the page.

The continuous Medallion owner now schedules the RBI acquisition and Silver
normalization, obtains exact NSE calendar and Kite matched-forward assessments,
calls the combined resolver and persists the immutable session freeze. The
session freeze timestamp is the receipt time of the matched-forward snapshot;
the RBI source must have been available by that timestamp. The integration
remains opt-in, provisional and not decision eligible. The paper loop is
unchanged, and live order execution remains out of scope.


## Owner-side immutable session freeze — implementation status

The RBI proxy resolver now has an owner persistence boundary in
`MedallionCaptureConsumer`. The existing unified Medallion database stores
the exact session-frozen rate artifact and provenance in
`silver.rbi_session_rate_freezes`, keyed by underlying and NSE session.
The single-writer owner lock is reused; no second database or competing
writer is introduced.

- First write is append-only and audited.
- Exact retries verify record bytes and successful audit history.
- A different source or artifact for the same underlying/session is rejected.
- Restart recovery replays the exact stored artifact and metadata; it never
  selects a newer auction observation.
- Freshness, 91-day tenor, ACT/365 methodology result, artifact hash and
  provisional quality are revalidated at persistence.
- `decision_eligibility_asserted` must remain false.

The configured continuous owner now schedules the initial reference
acquisition and session freeze, then replays that exact freeze for subsequent
surface evaluations. On every owner store open, all retained freezes are
replay-verified before the owner processes work. The public one-shot owner API
remains for controlled operations and tests; it cannot acquire the owner lock
while a separate long-running owner process already holds it. The paper loop
and live execution remain unchanged.


## Continuous owner acquisition and Silver normalization — implemented on feature branch

The configured Medallion capture owner now opens two independently governed
stores while holding its existing exclusive process lock:

- unified Medallion database: Bronze reference observations and the immutable
  `silver.rbi_session_rate_freezes` owner ledger;
- `medallion.silver.root_path / "reference_data.duckdb"`: provider-reference
  Silver assessments, isolated from Bronze and the owner freeze ledger.

The owner registers `RBI91DayTBillAuctionProvider` explicitly and runs the
RBI reference cycle once at startup and once when the NSE-local calendar date
changes in `run_forever`. The one-shot `run_once` API remains limited to its
existing bounded session-consumption and warmup contract; it does not acquire
external RBI data.
The daily request scope is deterministic: UTC midnight ten calendar days
before the NSE-local date through the end of that date. The same request scope
always produces the same Bronze batch key.

Recovery behavior:
- If the daily Bronze batch already exists, the owner verifies its exact
  manifest, event bytes, audit lineage and batch fingerprint, then resumes
  Silver normalization without fetching RBI again.
- Before current-day acquisition, the owner scans earlier RBI Bronze batches
  and normalizes any batch that lacks the current RBI normalizer assessment.
- Silver normalization is idempotent for the exact batch, manifest and
  normalizer version.
- A malformed, conflicting, missing or unaudited Bronze batch fails closed.
  Provider/normalization errors are surfaced as a failed owner-cycle outcome;
  the owner does not claim a successful assessment.

The collector's `first_seen_at` remains the availability clock. The owner
uses the matched-forward receipt time as the session-freeze timestamp; the
RBI observation must have been first seen and received no later than that
timestamp and must satisfy the ten-calendar-day auction-age limit. This does
not assert that RBI published the page at the collector's first-seen time.

The continuous Medallion owner now invokes the exact-pinned
calendar/forward/RBI resolver and persists the returned immutable session rate
freeze. The owner uses its existing write connection for the freeze ledger and
the separate reference-data Silver connection for reference assessments.
A previously persisted freeze is replayed and never recalculated.

The session freeze is timestamped from the received Kite forward snapshot.
The exact RBI observation must already be available at that timestamp and
pass the ten-calendar-day age limit. The selected calendar, forward and RBI
assessments and source-record IDs are explicit; duplicate/ambiguous accepted
records fail closed. The provisional flat rate remains
PROVISIONAL_RBI_91D_FLAT_PROXY with decision_eligibility_asserted=false.

The new owner cycle is opt-in through medallion.native_surface.enabled and
requires a pre-authenticated Kite access token. NSE acquisition downloads
only the exact session-date F&O-MII contract file; it does not fall back to a
previous date. The EOD bootstrap script and direct expiry-specific rate
normalizer remain unchanged. The paper loop is not modified, decision
eligibility is not asserted, and live order execution remains disabled.

Focused QA (PowerShell):

```powershell
uv run pytest tests/data_platform/test_rbi_reference_pipeline.py tests/data_platform/test_rbi_session_freeze_store.py tests/data_platform/test_medallion_capture_consumer.py tests/market_data/test_rbi_tbill_auction_provider.py tests/data_platform/test_rbi_91day_tbill_proxy.py -q
uv run ruff check src/nse_quant/data_platform/rbi_reference_pipeline.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_rbi_reference_pipeline.py
uv run mypy src/nse_quant/data_platform/rbi_reference_pipeline.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_rbi_reference_pipeline.py
```


## NSE calendar and Kite matched-forward adapters — owner-integrated

The feature branch now contains explicit reference-data adapters in
`nse_quant.market_data.native_surface_reference_providers`:

- `NSEExpiryCalendarProvider` retains the exact injected official NSE
  F&O-MII contract-master bytes in Bronze. The dedicated
  `NSEExpiryCalendarNormalizer` decodes the MII/UDiFF contract fields,
  filters the exact underlying and emits the ordered 15:30 IST expiry-close
  snapshot. The transport provides file bytes, release identity and collector
  first-seen clock.
- `KiteMatchedFuturesForwardProvider` resolves exact-underlying NFO FUT
  instruments and captures each futures contract's observed last price and
  last-trade timestamp. The default maximum quote age is five minutes.
  Missing/stale observations fail closed; no spot/parity-derived forward is
  substituted.
- Both adapters emit the existing `ProviderPayload` envelope and are
  compatible with the current provider-neutral Bronze ingestion and Silver
  normalizers. They are not globally registered.

The continuous owner explicitly constructs and selects these providers when
the native-surface setting is enabled, verifies the exact Silver assessment
pins, invokes the combined resolver and writes the immutable session freeze.
No automatic source precedence, fallback, or decision eligibility is
introduced.


## Native Kite snapshot to audited S2 surface — owner-integrated

The existing Kite stream already emits native option-chain snapshot payloads
into its bounded, durable capture journal. The Medallion capture owner imports
those sealed sessions into unified Bronze and verifies the capture session,
segment, source-envelope and audit lineage before a snapshot can be used.

The owner-side surface cycle now:
- selects the newest timestamp cohort for one underlying from committed
  kite_websocket native option-chain observations for the NSE session date;
- verifies each snapshot through the exact Medallion Bronze reader and
  retains its source label, snapshot hash, capture event ID, envelope hash
  and recording fingerprint as explicit pins;
- obtains a new matched-forward observation batch for that snapshot cohort,
  with a distinct acquisition ID derived from the snapshot timestamp;
- reuses the immutable session-frozen RBI rate artifact and refuses any
  change to that rate artifact or its expiry coverage;
- builds the S2 evidence bundle only from the exact pinned snapshots and
  calendar/forward/rate artifacts, then persists an audited immutable variant
  in silver.s2_surface_variants in the unified Medallion database;
- embeds the exact RBI session-freeze ID and record hash, underlying/session
  scope, rate artifact hash, source-record ID, methodology version and
  provisional quality status in the S2 recording. The recording verifies that
  the frozen rate is RBI-sourced, flat across expiries and not decision eligible.

The forward observation is refreshed per surface evaluation; it is not
reused as a session-long forward. The RBI 91-day proxy remains frozen for the
underlying/session. Missing, stale, ambiguous or conflicting inputs fail
closed. Each surface result retains decision_eligibility_asserted=false.

The owner checks for new committed snapshot cohorts on a 30-second retry
cadence while the governed NSE session is open. Kite's capture journal is
imported only after a capture session is closed and audited, so surface
availability is bounded by capture-session closure and Medallion ingestion
lag; this is not a sub-second streaming surface feed. Raw native snapshots
remain retained in Bronze even when surface construction fails.

This completes owner-side S2 surface recording, not paper-loop cutover. The
paper loop, operational decision stores and live execution path remain
unchanged. The existing daily IV30 path and sidecar remain in place pending
separate validation and promotion approval.

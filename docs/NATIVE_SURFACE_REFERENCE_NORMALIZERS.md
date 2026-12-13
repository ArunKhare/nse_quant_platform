# Native surface reference normalizers

**Status:** The direct-input Silver normalizers, exact-pinned native-surface resolver, RBI auction provider and 91-day proxy resolver, continuous Medallion reference acquisition, immutable session freeze, and owner-side audited S2 recording from exact Kite snapshot cohorts are implemented on the feature branch. The user reported QA passed for the prior reference-owner and typing tranche on 2026-11-30; the new S2 owner-recording tranche still requires focused and repository-wide QA. No paper-loop or decision-eligibility cutover is included.

## Scope and ownership

Module: `nse_quant.data_platform.native_surface_reference_normalizers`

The module implements three explicit `ReferenceDataNormalizer` contracts over the existing exact-pinned provider-reference Bronze/Silver pipeline:

| Dataset | Normalizer ID / version | Canonical meaning |
|---|---|---|
| `expiry_calendar` | `native_expiry_calendar` / `native-expiry-calendar@1` | One complete, timestamped expiry-close snapshot |
| `risk_free_rate` | `native_risk_free_rate` / `native-risk-free-rate@1` | One continuously compounded annual rate for one expiry |
| `forward_observation` | `native_matched_forward` / `native-matched-forward@1` | One independently observed underlying forward for one expiry |

The generic Silver service retains source batch/manifest pins, payload hashes, normalizer identity/version, immutable assessment revisions and audit lineage. `read_reference_data_silver` re-reads the exact Bronze batch and recomputes the normalizer output before returning the assessment.

The normalizers do **not** select providers, certify an exchange/source as authoritative, reconcile competing sources, build the final pinned artifact set, publish Gold, or assert eligibility. No provider is registered or selected by this implementation.

## Raw provider payload contracts

All payloads are UTF-8 JSON objects, bounded by the normalizer, with duplicate JSON keys and non-finite JSON constants rejected. All clocks are ISO-8601 timestamps with explicit UTC offsets. Payload source clocks must match the Bronze `source_available_at`; receipt clocks must match the Bronze receipt clock where represented.

### Expiry calendar

Dataset: `expiry_calendar`; subject: calendar scope (for example, `NSE`).

```json
{
  "source": "provider-defined-source-label",
  "available_at": "2026-11-30T09:00:00+00:00",
  "closes": [
    "2026-12-31T10:00:00+05:30",
    "2027-01-28T10:00:00+05:30"
  ]
}
```

The snapshot must contain 1–512 ordered closes. Instants and India-local expiry dates must both be unique. The normalized Silver payload is canonical JSON with UTC-normalized closes and availability clock. It is a calendar observation, not an assertion that the provider is authoritative.

### Risk-free rate

Dataset: `risk_free_rate`; subject: underlying/reference curve scope.

```json
{
  "expiry_close": "2026-12-31T10:00:00+05:30",
  "annual_rate": 0.0625,
  "convention": "annual_continuously_compounded",
  "source": "provider-defined-source-label",
  "available_at": "2026-11-30T09:00:00+00:00"
}
```

The annual rate must be finite, numeric (not boolean), and within [-1, 1]. Only the explicit continuously compounded annual convention is accepted. Expiry and availability clocks are normalized to UTC. The canonical payload has the exact rate-evidence fields consumed by the surface bundle: `expiry_close`, `annual_rate`, `convention`, `source`, and `available_at`. Subject identity remains in Silver assessment context/record key rather than being added to the rate object.

### Matched forward observation

Dataset: `forward_observation`; subject must equal the underlying.

```json
{
  "expiry_close": "2026-12-31T10:00:00+05:30",
  "underlying": "NIFTY",
  "forward": 26250.0,
  "source": "provider-defined-source-label",
  "source_time": "2026-11-30T09:00:00+00:00",
  "received_at": "2026-11-30T09:01:00+00:00"
}
```

Forward must be finite and strictly positive. Source time must equal Bronze source availability, receipt time must equal Bronze receipt, and source time cannot follow receipt. Normalized output uses `kind=matched_forward_observation` and the exact evidence fields required by the surface bundle. This normalizer does not derive a forward from spot or silently substitute put-call parity. Synthetic parity remains a separate, explicit analytics construction using exact option-token pins.

## Quarantine and replay

Malformed payloads, schema mismatches, unsupported conventions, duplicate calendar dates, invalid numeric values, source/receipt clock mismatches and underlying mismatches produce a `QUARANTINED` Silver row with a stable reason code. They are not coerced, imputed or repaired. Dataset identity mismatches are configuration errors and fail the normalization call.

Accepted and quarantined outputs both preserve one-to-one source-record coverage. Silver replay requires the same normalizer ID/version and exact original Bronze batch/manifest pins. A normalizer version must never change its output semantics; changes require a new version and a new append-only assessment revision.

All outputs retain `decision_eligibility_asserted=false`.

## Approved provisional RBI 91-day flat proxy

The initial source and methodology decision is recorded in
`docs/NATIVE_INTRADAY_IV30_SOURCE_POLICY.md`. The RBI input is the latest
published 91-day T-bill primary auction cut-off YTM available at NSE session
start, frozen for that session. It is not an expiry-specific observed rate.

Do not route this raw auction observation through `RiskFreeRateNormalizer`,
which represents direct expiry-specific continuously compounded rates.
Implement a separate proxy-observation dataset/normalizer preserving the
native YTM, auction date, publication/availability and receipt clocks. The
exact-pinned resolver must apply `rbi-91d-tbill-flat-proxy@1`, derive the
continuous equivalent using the documented ACT/365 conversion, and emit a
flat per-expiry rate map with shared source-record lineage. Output quality is
`PROVISIONAL_RBI_91D_FLAT_PROXY`; decision eligibility remains false.
Missing or stale inputs fail closed. The existing direct-rate normalizer
remains available for future providers that supply genuine expiry-specific
rates.

## Exact-pinned surface reference resolver — implementation; QA accepted 2026-11-30

Module: `nse_quant.data_platform.native_surface_reference_resolver`.

The resolver accepts three exact `SilverAssessmentPin` values (revision ID
and context SHA-256): calendar, matched-forward and risk-free-rate. It invokes
the existing `read_reference_data_silver` replay path for each assessment,
therefore rechecking the exact Bronze batch, normalizer version, record hashes,
audit lineage and active supersession state before using any normalized row.

The caller must explicitly select the calendar source-record ID and provide
expiry-close-to-source-record-ID mappings for both forwards and rates. Forward
and rate expiry selections must match and each expiry must be present in the
pinned calendar. This deliberately avoids selecting a latest row, inferring
source precedence, or resolving competing providers. Quarantined/unselected
records cannot be promoted. All source clocks must be at or before the explicit
aware `as_of` cutoff; forward source/receipt ordering and underlying identity
are checked again at the artifact boundary.

The output is the three canonical artifact tuples consumed by
`native_surface_recording.assemble`: calendar, forward list and per-expiry
rate map. Rate entries contain only `annual_rate`, `convention`, `source`
and `available_at`. Artifact bytes and SHA-256 are returned together.
The resolver is read-only, does not initialize or write any database, does not
schedule owner work, and returns no decision eligibility.

Focused tests:
- exact assessment revision/context pins are passed to the existing replay API;
- surface-compatible canonical artifact shapes and hashes;
- mismatched expiry selections rejected before assessment reads;
- quarantined selected observations rejected;
- observations published after the explicit as-of cutoff rejected;
- malformed assessment pins rejected.

**Focused QA (PowerShell):**

```powershell
uv run pytest tests/data_platform/test_native_surface_reference_resolver.py tests/data_platform/test_native_surface_reference_normalizers.py tests/data_platform/test_reference_data_silver.py tests/data_platform/test_native_surface_recording.py -q
uv run ruff check src/nse_quant/data_platform/native_surface_reference_resolver.py tests/data_platform/test_native_surface_reference_resolver.py
uv run mypy src/nse_quant/data_platform/native_surface_reference_resolver.py tests/data_platform/test_native_surface_reference_resolver.py
```

Then run the repository-wide quality gates in the implementation plan.
Provider/source authority review, operational acceptance of the enabled
runtime, paper-loop cutover and sidecar retirement remain separate gates.
Same-database freeze persistence and continuous owner scheduling are now
implemented on this feature branch.

## Resolver-to-owner persistence integration — implementation; QA pending

The unified native surface integration test now creates three real provider-neutral
reference Bronze batches, normalizes them into append-only Silver assessments,
and invokes the production exact-pinned resolver using the persisted revision
and context hashes plus explicit source-record IDs. The resulting artifact
bytes—not test-assembled substitute dictionaries—are supplied to both the
sidecar comparison path and the existing Medallion owner connection.

The test then verifies that the owner-only persistence path produces the
same analytical result as the sidecar path (excluding the intentionally
different transport-derived batch identity), that exact retry is immutable,
and that read-only Medallion replay/provider output matches the retained
result. No new owner, writer, database table family or lifecycle scheduling
is introduced. Decision eligibility remains false.

Focused QA is pending:

```powershell
uv run pytest tests/data_platform/test_native_surface_recording.py tests/data_platform/test_native_surface_reference_resolver.py tests/data_platform/test_native_surface_reference_normalizers.py tests/data_platform/test_reference_data_silver.py -q
uv run ruff check src/nse_quant/data_platform/native_surface_reference_resolver.py src/nse_quant/data_platform/native_surface_recording.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_native_surface_reference_resolver.py
uv run mypy src/nse_quant/data_platform/native_surface_reference_resolver.py src/nse_quant/data_platform/native_surface_recording.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_native_surface_reference_resolver.py
```

After focused QA, run the repository-wide gates in Section 11. This test
acceptance is not source-authority approval, continuous owner orchestration,
paper-loop cutover or sidecar retirement.

## Next gates

1. Complete focused and repository-wide QA for the owner wiring and session-scoped Bronze replay changes.
2. Review provider licensing, source authority, precedence, coverage, revision behavior and source-clock semantics independently for each dataset.
3. Enable the opt-in runtime only after confirming the Kite access token and NSE archive access in the deployment environment.
4. Separately review paper-loop consumption and sidecar retirement; this tranche does not grant decision eligibility or alter those boundaries.

The normalizers alone do not authorize any provider cutover, Gold publication, paper-loop wiring, decision eligibility, live execution, historical backfill or sidecar retirement.


## Immutable RBI session-freeze persistence — implementation on feature branch

The Medallion single-writer owner initializes
`silver.rbi_session_rate_freezes` in the existing single-database Medallion store.
The table stores the session/underlying identity, methodology, freeze clock,
exact rate artifact bytes and hash, full canonical metadata/provenance,
record hash, audit job ID and recorded-at clock. A unique constraint on
`(underlying, session_id)` prevents a second methodology/source selection
from being inserted for the same underlying/session.

Owner API:
- `MedallionCaptureConsumer.persist_rbi_session_rate_freeze(metadata=..., rate=...)`
- `MedallionCaptureConsumer.replay_rbi_session_rate_freeze(underlying=..., session_id=...)`

Both APIs acquire the existing Medallion owner lock and open the existing
unified store. They do not create another database or writer process.
Persistence validates the deterministic session key, methodology and
provisional quality, false eligibility assertion, source/Silver/artifact pins,
and exact rate-artifact content. The insert is transactional and linked to
an append-only audit job. An exact retry returns the existing record only
after verifying its bytes and successful audit history. Any different
observation for the same underlying/session fails with
`RBI_SESSION_FREEZE_SESSION_CONFLICT`.

On every owner store open, `verify_all` replays every retained session freeze
before the owner starts consuming work. Explicit replay retrieves the exact
retained rate artifact and metadata, recomputes the record and artifact hashes,
verifies the audit job's complete PLANNED → RUNNING → SUCCEEDED history, and
fails closed for missing, conflicted, tampered or unaudited records. The store
does not select a new observation during replay.

Focused tests:
- first persistence and exact retry through separate owner instances;
- restart recovery of identical metadata and rate artifact;
- conflicting source selection for an already frozen session rejected;
- tampered record bytes rejected on replay;
- missing freeze rejected;
- any decision-eligibility assertion rejected.

**Operational boundary:** these owner-controlled persistence and recovery
APIs are now called by the opt-in native-surface cycle in `run_forever`.
The cycle supplies exact resolver output through the connection-scoped owner
method. Paper-loop inputs and live-order execution remain unchanged.

Reference-data Silver is initialized and maintained in the current
single-database Medallion store, using the active owner connection. The configured
owner sets `reference_silver_db` to the same
`medallion.duckdb` path as `medallion_db`; the consumer rejects a different
path and requires the supplied owner connection. Reference assessments,
provider Bronze records, option-chain Bronze/Silver, and the immutable
session-freeze ledger therefore share the current database while retaining
their schema and ownership boundaries.

Focused QA (PowerShell):

```powershell
uv run pytest tests/data_platform/test_rbi_session_freeze_store.py tests/data_platform/test_medallion_capture_consumer.py -q
uv run ruff check src/nse_quant/data_platform/rbi_session_freeze_store.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_rbi_session_freeze_store.py
uv run mypy src/nse_quant/data_platform/rbi_session_freeze_store.py src/nse_quant/data_platform/medallion_capture_consumer.py tests/data_platform/test_rbi_session_freeze_store.py
```

## RBI 91-day auction proxy — implementation on feature branch

Modules:
- `nse_quant.market_data.rbi_tbill_auction_provider.RBI91DayTBillAuctionProvider`
- `nse_quant.data_platform.rbi_91day_tbill_proxy.RBI91DayTBillYieldNormalizer`
- `nse_quant.data_platform.rbi_91day_tbill_proxy.resolve_rbi_91day_flat_proxy_artifact`
- `nse_quant.data_platform.native_surface_reference_resolver.resolve_native_surface_reference_artifacts_with_rbi_proxy`

The provider uses the RBI Government Securities Auction press-release archive
(`FS_PressRelease.aspx?fn=2757`). It discovers 91/182/364-day T-bill cut-off
result releases and requires a matching official auction notice whose
91-day auction date matches the result publication date. The result and notice
HTML responses are retained together in the original Bronze payload envelope;
their hashes and separate release identities are carried into Silver. The
provider does not rely on RSS `pubDate`. The collector's `first_seen_at` is
the source-availability clock for point-in-time eligibility; it is not
misrepresented as the publisher's exact publication timestamp.

Dataset: `risk_free_rate_proxy`; subject: `INR`.
Normalizer ID/version: `rbi_91day_tbill_yield` /
`rbi-91day-tbill-yield@1`.

The normalizer rejects non-91-day tenors, invalid/non-finite YTM or price,
invalid RBI URLs, missing/malformed source and receipt clocks, inconsistent
Bronze source-availability clocks, duplicate release IDs and mismatched
original-response SHA-256. It preserves the native YTM percentage and does
not emit an expiry-specific `annual_rate`.

After ingesting the provider payload with the existing
`ingest_reference_data` function and normalizing the exact Bronze batch with
`normalize_reference_data_batch`, use
`resolve_native_surface_reference_artifacts_with_rbi_proxy` to combine exact
calendar and matched-forward Silver pins with the RBI proxy pin. The lower-level
`resolve_rbi_91day_flat_proxy_artifact` can also be used independently. The
combined resolver accepts the exact RBI Silver assessment pin,
source-record ID, NSE session start, session ID, underlying and selected
expiry closes. The resolver enforces:
- exact Silver revision/context and source-record selection;
- auction tenor 91 days and auction/publication/first-seen clocks no later
  than the session freeze;
- auction age no greater than 10 calendar days at session start;
- one deterministic ACT/365 continuously compounded rate for every expiry;
- `quality_status=PROVISIONAL_RBI_91D_FLAT_PROXY`;
- `rate_methodology_id=rbi-91d-tbill-flat-proxy@1`;
- `decision_eligibility_asserted=false`.

Use the returned `rate` artifact as the existing native surface rate
artifact, and merge the returned `metadata` into the surface `policy`
document so the recorded surface retains the source, Silver and methodology
pins. The returned `session_freeze_id` is a deterministic key scoped by
methodology, underlying and session.

**Owner-side call sequence (illustrative; execute inside the configured Bronze/Silver owner):**

```python
registry = MarketDataProviderRegistry()
registry.register(RBI91DayTBillAuctionProvider())

bronze_receipt = ingest_reference_data(
    registry,
    bronze_writer,
    provider_id="rbi_tbill_auction",
    dataset="risk_free_rate_proxy",
    subject="INR",
    from_dt=session_start - timedelta(days=10),
    to_dt=session_start,
    actor_id=actor_id,
    code_revision=code_revision,
)
silver_receipt = normalize_reference_data_batch(
    bronze_reader,
    silver_writer,
    batch_key=bronze_receipt["batch_key"],
    manifest_sha256=bronze_receipt["manifest_sha256"],
    normalizer=RBI91DayTBillYieldNormalizer(),
    actor_id=actor_id,
    code_revision=code_revision,
    initialize=True,
)
```

Use `SilverAssessmentPin(silver_receipt["revision_id"],
silver_receipt["context_sha256"])` with the combined resolver and the exact
calendar/forward pins. The ingestion window deliberately reaches back ten
calendar days so a weekly auction result remains discoverable at the next
session start. The Bronze writer must remain the designated owner; do not run
this as a competing process against the single-database Medallion store.

**Operational boundary (current status):** the opt-in continuous Medallion
owner now imports audited native Kite option-chain capture sessions, selects
the newest exact-pinned snapshot cohort, refreshes matched forwards for each
surface evaluation, reuses the immutable session-frozen RBI rate, and persists
an audited S2 result in the existing single-database Medallion store. This is
owner-side surface recording only; it does not wire the result into paper-loop
decisions. No decision eligibility, live execution, existing daily IV30 path
or `bootstrap_nse_eod_iv.py` behavior is changed.

Focused QA:

```powershell
uv run pytest tests/market_data/test_rbi_tbill_auction_provider.py tests/data_platform/test_rbi_91day_tbill_proxy.py tests/data_platform/test_native_surface_rbi_proxy_resolver.py tests/data_platform/test_native_surface_reference_normalizers.py tests/data_platform/test_native_surface_reference_resolver.py -q
uv run ruff check src/nse_quant/market_data/rbi_tbill_auction_provider.py src/nse_quant/data_platform/rbi_91day_tbill_proxy.py src/nse_quant/data_platform/native_surface_reference_resolver.py tests/market_data/test_rbi_tbill_auction_provider.py tests/data_platform/test_rbi_91day_tbill_proxy.py tests/data_platform/test_native_surface_rbi_proxy_resolver.py
uv run mypy src/nse_quant/market_data/rbi_tbill_auction_provider.py src/nse_quant/data_platform/rbi_91day_tbill_proxy.py src/nse_quant/data_platform/native_surface_reference_resolver.py tests/market_data/test_rbi_tbill_auction_provider.py tests/data_platform/test_rbi_91day_tbill_proxy.py tests/data_platform/test_native_surface_rbi_proxy_resolver.py
```


## Daily RBI provider acquisition and Silver normalization — implementation on feature branch

The configured Medallion owner explicitly registers the RBI 91-day auction
adapter and runs its reference-data ingestion cycle at startup and once per
NSE-local date. It writes the exact provider response into the current Unified
Medallion Bronze schema and normalizes into the reference-data Silver tables
within the same `medallion.duckdb` database, through the active owner
connection.

The request scope is deterministic for each NSE-local date. If the Bronze
batch already exists, the owner verifies its exact manifest and event lineage
and resumes normalization without re-fetching. Before acquiring the current
date's batch, it also recovers earlier committed RBI batches that lack the
current normalizer assessment. The generic Silver service retains immutable
assessment, normalizer-version and audit lineage. Every output continues to
carry `decision_eligibility_asserted=false`.

The continuous owner now invokes the combined resolver with exact calendar,
matched-forward and RBI Silver pins and persists the immutable session rate
freeze. The paper loop, decision eligibility and live execution remain
unchanged.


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

## Continuous Medallion owner integration — implemented on feature branch

The continuous owner now has an opt-in native-surface reference cycle. Set
medallion.native_surface.enabled=true and configure the explicit underlying
scope. The owner requires a pre-authenticated KITE_API_KEY and
KITE_ACCESS_TOKEN; it does not initiate browser or headless login.

For each configured underlying during a governed NSE session, the owner:
1. Replays an existing immutable session freeze first. A valid freeze is never
   recalculated or overwritten.
2. Downloads only the exact session-date
   NSE_FO_contract_ddmmyyyy.csv.gz file from the official NSE archive path.
   There is no previous-date fallback. The raw contract master is retained in
   Bronze with a dedicated 16 MB reference-payload bound; the general Bronze
   capture payload limit is unchanged.
3. Acquires Kite NFO FUT quotes for the initial session freeze. Each later
   surface evaluation obtains a separate acquisition identity derived from the
   native snapshot timestamp, so matched forwards are refreshed rather than
   reused for the whole session. Exact Silver assessment pins, source/receipt
   clocks and the five-minute quote-age check remain mandatory.
4. Reads and replay-verifies the exact NSE, Kite and RBI Silver assessments,
   selects one accepted calendar record, one accepted RBI record and one
   accepted Kite forward record per expiry. Ambiguous source records fail
   closed; no latest-row selection or fallback is inferred.
5. Calls the RBI-proxy resolver with the exact pins and source-record IDs, then
   persists the returned flat rate artifact and provenance through the
   existing Medallion owner connection into the immutable session-freeze
   ledger.

Reference ingestion now supports an optional acquisition_id in the Bronze
scope and manifest. It distinguishes session-scoped observations while
preserving the previous deterministic scope when acquisition_id is omitted.
The Bronze reader verifies this identity during replay. The forward request
range is anchored to the session date so the same session acquisition can be
recovered after restart.

The freeze timestamp is the receipt time of the acquired forward snapshot,
not a claimed NSE publication timestamp. The RBI source must have been
available by that timestamp and must satisfy the ten-calendar-day auction-age
guard. All outputs retain decision_eligibility_asserted=false. The owner
integration does not change the paper loop, enable live orders, or grant
decision eligibility. The new cycle runs in run_forever; run_once remains the
bounded capture/warmup pass and does not perform external reference acquisition.

The setting is disabled by default. This avoids breaking existing owner
deployments that do not yet have a valid Kite access token.


## Native Kite snapshot to audited S2 surface — owner-integrated

Kite stream's existing bounded capture journal already records native
option-chain snapshot payloads. The Medallion owner imports only closed,
audited capture sessions into unified Bronze. It then selects the newest
same-timestamp cohort for the configured underlying and verifies the exact
capture event, envelope, payload, session receipt, segment audit and recording
fingerprint pins.

For each new cohort, the owner resolves a fresh matched-forward assessment
using a cohort-specific acquisition ID, while keeping the RBI 91-day rate
artifact frozen to the underlying and NSE session. It checks that the rate
artifact and expiry coverage still match the immutable session freeze, then
builds and persists the S2 bundle through
native_surface_recording.persist_medallion into silver.s2_surface_variants.
The stored observation includes the exact snapshot pins, reference artifact
bytes/hashes, policy, computed bundle and successful audit lineage.

The owner checks for new cohorts on a 30-second retry cadence during the
governed NSE session. Since the source journal is imported only after a
capture session closes and passes audit, actual surface availability includes
capture-session closure and Medallion ingestion lag. This is not a sub-second
feed. Stale, incomplete, ambiguous or conflicting evidence fails closed.

Each S2 recording embeds the exact RBI session-freeze ID and record hash,
underlying/session scope, rate artifact hash, RBI source-record ID, methodology
version and provisional quality status. Recording validation confirms the
flat rate map is RBI-sourced, matches the immutable freeze artifact and
remains decision-ineligible. Paper-loop consumption and live execution remain
separate approval gates.

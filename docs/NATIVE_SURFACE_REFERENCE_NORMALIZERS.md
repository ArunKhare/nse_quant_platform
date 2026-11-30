# Native surface reference normalizers

**Status:** Three deterministic Silver normalizers, the exact-pinned native-surface reference resolver and the resolver-backed same-database owner persistence/replay integration are implemented and user-QA-accepted on 2026-11-30. Initial NSE/Kite/RBI source policy is approved for provisional intraday IV30 research. Source adapters, RBI 91-day proxy observation normalizer, session-freeze resolver extension and continuous owner-loop consumption remain unimplemented.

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
Provider/source authority review, same-database owner persistence/replay,
continuous owner scheduling, paper-loop cutover and sidecar retirement remain
separate gates.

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

1. Review provider licensing, source authority, precedence, coverage, revision behavior and source-clock semantics independently for each dataset.
2. Implement an explicit, reviewed adapter for each approved provider; keep registry configuration disabled until approval.
3. Prove same-database owner-only persistence/replay from the exact-pinned resolved assessment artifacts.
4. Only then consider scheduling the resolver/recorder in the continuous Medallion owner. Keep the sidecar as fallback until cutover review and operational acceptance.

The normalizers alone do not authorize any provider cutover, Gold publication, paper-loop wiring, decision eligibility, live execution, historical backfill or sidecar retirement.

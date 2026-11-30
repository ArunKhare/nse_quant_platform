# Native surface reference normalizers

**Status:** Three deterministic Silver normalizers implemented; focused and full QA pending. Provider selection, source authority and owner-loop consumption remain unconfigured.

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

## Next gates

1. Review provider licensing, source authority, precedence, coverage, revision behavior and source-clock semantics independently for each dataset.
2. Implement an explicit, reviewed adapter for each approved provider; keep registry configuration disabled until approval.
3. Add a governed resolver that accepts only exact active Silver assessment revision/context pins and constructs the three native-surface artifact bytes without latest-row discovery.
4. Prove same-database owner-only persistence/replay from those pinned assessments.
5. Only then consider scheduling the resolver/recorder in the continuous Medallion owner. Keep the sidecar as fallback until cutover review and operational acceptance.

The normalizers alone do not authorize any provider cutover, Gold publication, paper-loop wiring, decision eligibility, live execution, historical backfill or sidecar retirement.

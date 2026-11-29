# Native internal constant-maturity IV30 — VRP decision integration

Status: replay provider and decision-loop contract implemented; production owner-service
wiring and operator acceptance remain pending. No promotion or trading authority is asserted.

## Authoritative input

The iron-condor VRP evaluator accepts only the native Black-76
30-calendar-day constant-maturity option-surface observation:

- Source: `internal_cm`
- Kernel: `constant_maturity_black76_inputs_v1`
- Tenor: exactly 30 calendar days, interpolated in total variance by the
  existing native surface engine.
- Evidence: exact native option-chain Bronze snapshot pins, reviewed calendar,
  forward and rate artifact pins, and the immutable audited Silver surface
  recording.
- Replay: `native_surface_recording.replay` must reconstruct the exact result
  from the retained Bronze and Silver evidence before the decision provider
  returns it.

India VIX is not an alternate source and is never used as a fallback.

## Decision-loop contract

`DecisionLoop` accepts an optional `surface_iv30_provider` dependency. The
provider is called with the decision underlying and decision timestamp. It must
return an envelope containing:

- `result`: the exact result from native surface replay.
- `replayed: true`: asserted only after exact Bronze/Silver replay succeeds.
- `observation_id` and `surface_sha256`: exact 64-character SHA-256 pins.
- `recording_job_id`: the original audited Silver recording job.

`analytics.internal_cm_iv30_contract.resolve_replayed_internal_iv30`
validates the source identity, kernel version, 30-day tenor, finite IV,
underlying, replay envelope, audit identity, causal timestamps, 300-second
freshness, expiry bracket and interpolation weight. Any missing, stale,
incompatible, or invalid evidence returns no IV30 value and an explicit reason.

The VRP evaluator receives only the validated `internal_cm` value. The
near-expiry `features.atm_iv` remains in decision evidence as a diagnostic
with `used_for_gate: false`. The existing calibrated HAR-RV estimator,
forecast-error margin and configured minimum-VRP threshold are unchanged.

Provider exceptions are contained as unavailable evidence and do not abort the
paper loop. The VRP hard gate remains closed when IV30 is unavailable.

## Operational boundary / remaining work

`NativeSurfaceIV30Provider` now implements the exact replay adapter. It accepts
Bronze and Silver reader factories plus an explicit observation ID and SHA-256
pin. On each request it reads the audited recording metadata, replays the exact
recording against Bronze and Silver, verifies that the replayed result matches
the retained bundle, and checks the requested underlying. It never discovers a
latest row or accepts a caller-supplied IV.

The provider intentionally accepts owner-managed connection factories rather
than opening paths itself. The paper-loop runner does not yet construct and pass
a production provider: the native Bronze/Silver database ownership and
cross-process reader transport must be wired through their owning services.
Directly opening an active writer's DuckDB file from the paper-loop process is
not an accepted substitute. Therefore, until
an operator-approved provider is wired to the actual native Bronze/Silver
stores and exact observation pins, the production paper loop remains
fail-closed and cannot pass the IV30 component of the VRP gate.

Before enabling the provider in the runner:

1. Define and validate the native surface store ownership/path and connection
   lifecycle without violating the one-writer-per-database boundary.
2. Define how the exact observation ID and digest are selected from a
   point-in-time publication/pointer; do not silently choose an arbitrary
   latest row or resolve conflicts.
3. Replay the exact recording against read-only Bronze/Silver connections.
4. Verify original successful audit, all retained artifact pins, source clocks,
   calendar/forward/rate provenance and decision-time freshness.
5. Add cross-process and restart/recovery tests plus live capture integration
   tests. Do not claim atomic cross-store snapshot semantics.
6. Wire the provider through an approved owner-service/reader transport; do not
   add a second writer or bypass the capture owner.
7. Run replay-equivalence and paper-loop acceptance before any Stage D
   progression.

No India VIX fallback, ATM-IV substitution, eligibility weakening, strategy
promotion, or live-trading permission is introduced.

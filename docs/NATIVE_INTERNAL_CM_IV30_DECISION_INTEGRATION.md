# Native internal constant-maturity IV30 — VRP decision integration

**Status:** Exact-pinned native IV30 replay provider and paper-loop wiring implemented; combined P0 QA pending; data migration and live operational acceptance deferred.
**Authority:** `docs/IMPLEMENTATION_CHARTER.md`, Section 7, and `docs/P0_IMPLEMENTATION_CLOSURE.md`.

## 1. Authoritative input

The iron-condor VRP evaluator accepts only the native Black-76 30-calendar-day constant-maturity option-surface observation:

- Source: `internal_cm`.
- Kernel: `constant_maturity_black76_inputs_v1`.
- Tenor: exactly 30 calendar days, interpolated in total variance by the native surface engine.
- Evidence: exact native option-chain Bronze snapshot pins, reviewed calendar, forward and rate artifact pins, and the immutable audited Silver surface recording.
- Replay: `native_surface_recording.replay` reconstructs the exact result from retained Bronze and Silver evidence before the decision provider returns it.

India VIX is not an alternate source and is never used as a fallback.

## 2. Decision-loop contract

`DecisionLoop` accepts an optional `surface_iv30_provider` dependency. The provider returns an envelope containing the exact replay result, `replayed: true`, the observation ID and surface SHA-256, and the original audited Silver recording job ID.

`analytics.internal_cm_iv30_contract.resolve_replayed_internal_iv30` validates source identity, kernel version, 30-day tenor, finite IV, underlying, replay envelope, audit identity, causal timestamps, 300-second freshness, expiry bracket and interpolation weight. Missing, stale, incompatible or invalid evidence returns no IV30 value with an explicit reason.

The paper-loop runner constructs the provider only when both `native_iv30.observation_id` and `native_iv30.expected_sha256` are configured. `NativeIV30StoreOwner` resolves the dedicated Bronze and Silver paths, opens exact-pin replay readers read-only, and does not initialize missing stores or discover a latest recording. Both pins are mandatory and must be rotated together. Provider errors become unavailable evidence; they do not abort the paper loop or open the VRP gate.

The VRP evaluator receives only the validated `internal_cm` value. Near-expiry `features.atm_iv` remains separate diagnostic evidence with `used_for_gate: false`. The calibrated HAR-RV estimator, forecast-error margin and configured minimum-VRP threshold remain unchanged.

With no pin pair, missing stores, file-lock conflict, replay failure, stale data or contract mismatch, IV30 is unavailable and the mandatory VRP gate remains closed. No ATM-IV, India VIX or EOD fallback is allowed.

## 3. Store ownership and reader lifecycle

The dedicated native IV30 stores are separate from the three operational DuckDB stores:

- Bronze: `medallion.bronze.root_path/native_iv30/option_chain_bronze.duckdb`.
- Silver: `medallion.silver.root_path/native_iv30/surface_silver.duckdb`.

The store owner creates process-local connections and closes each connection at the end of its reader/writer context. It serializes access within the owner process. DuckDB's native file lock remains the cross-process guard; a read-only connection does not bypass an active writer lock. A read conflict is treated as unavailable IV30 and therefore fails closed.

This implementation is not a claim of atomic cross-store snapshot semantics or a concurrent multi-process reader service. Do not introduce a second writer, bypass a live writer lock, or add a silent fallback to another IV source.

## 4. Deferred operational acceptance

The following are intentionally deferred with the wider P0 migration/live-data acceptance:

1. Migration or backfill of existing native option-chain Bronze and native surface Silver evidence.
2. Controlled live Kite capture to create fresh, complete native per-expiry Bronze snapshots.
3. Rebuilding and auditing Silver surface recordings from the migrated Bronze and reviewed calendar/forward/rate pins.
4. Provisioning and rotating the exact observation ID and SHA-256 pair for the operational paper loop.
5. Running the paper loop alongside the actual capture and Medallion writer processes with live data, verifying writer progress, freshness, lock behavior, restarts and fail-closed behavior.
6. Cross-platform operational acceptance on each supported OS.

Until those activities are completed, native IV30 implementation is present but production readiness is not asserted. The VRP gate remains fail-closed whenever a valid exact-pinned observation cannot be replayed at decision time.

## 5. Safety invariants

- No latest-row discovery or unpinned observation selection.
- No caller-supplied IV value.
- No India VIX or near-expiry ATM-IV substitution.
- No weakening of HAR-RV calibration, forecast-error margin, VRP threshold or freshness.
- No decision eligibility from the native surface artifact alone.
- No change to paper-only execution or live-trading authorization.

See `docs/P0_IMPLEMENTATION_CLOSURE.md` for the full P0 implementation and deferred acceptance matrix.

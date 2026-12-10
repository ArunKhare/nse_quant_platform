> **Retired (2026-12-10):** This describes a legacy-derived RV/IV preservation adapter that has been removed from the application. It is retained as historical contract documentation only. Do not execute, recreate, or use it as a target Medallion migration input. The original source database remains unchanged for audit/rollback. Option-stream-time captured-RV lineage is separate and remains governed by `docs/CAPTURED_RV_SOURCE_GAP.md`.

# Legacy underlying IV observations Silver

Persisted Silver derived only from the new-series `underlying-iv-observations` Bronze recording.

## Contract

- Recording: `legacy-underlying-iv-observations-silver-recording@1`
- Command: `persist.legacy_underlying_iv_observations_silver@1`
- Each Silver revision is bound to the exact reviewed Bronze recording fingerprint and context hash.

## Native path

`observe_underlying_iv_observations_bronze` reads Bronze records through the public Bronze reader and derives a bounded context. `persist_underlying_iv_observations_silver` requires two identical Bronze observations, then writes one Silver set, one observation per Bronze record, and one attempt, all inside one transaction with a separate audit job.

The public reader verifies the Silver context hash, recording fingerprint, and per-record coverage. Current Bronze equality remains separate from persisted Silver replay.

This Silver layer does not interpret IV or spot, prove validity, replay execution, or grant decision eligibility.

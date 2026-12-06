# Medallion decision-context relay

**Implementation status (2026-12-06):** Filesystem-event wake-up is enabled in
the live `paper_loop` relay receiver. The bounded polling path remains active
as the recovery mechanism. Worker-level event and watcher-failure fallback
tests exist; local Windows QA of the runtime integration remains required.
Real-source six-family context acceptance is tracked separately and requires
market-session data. This implementation does not assert that acceptance.

## Ownership and transport

- The Medallion store owner is the sole writer of `medallion.duckdb` and
  publishes immutable decision-context events from its transactional outbox.
- `publish_pending()` writes immutable event documents under
  `decision_context_relay/events` using an atomic same-volume replacement.
- The `paper_loop` process is the sole writer of `decisions.duckdb`.
  Its `MedallionDecisionContextRelayWorker` consumes event documents and
  persists the payload in the durable Decisions inbox before writing a
  receipt document.
- The Medallion owner reconciles those receipt documents against its outbox.
  The outbox becomes `DELIVERED` only after the durable receiver receipt
  matches the published event and payload digest.
- The paper-loop cache reads receipt-confirmed immutable context records. It
  does not open the Medallion database or read Bronze/Silver.

The file spool is a transport/recovery boundary, not a fourth primary
database, a second analytical store, or a decision authority.

## Event wake-up and recovery

The live paper-loop runtime enables `event_wakeup_enabled=True`. The worker
starts a filesystem observer on the relay `events` directory. A created or
atomically moved JSON event wakes the worker for an immediate bounded
`consume_pending()` pass.

The bounded poll remains mandatory. It recovers events when:

- The observer misses or coalesces a filesystem notification.
- The watcher cannot start or later becomes unavailable.
- An event is published while `paper_loop` is stopped.
- The receiver restarts after an interrupted delivery.

A watcher startup exception is recorded in worker diagnostics and does not
disable the polling loop. Each receive pass is bounded by the configured batch
limit. Notifications are hints only; the receiver always scans and validates
the durable event spool before writing the inbox.

The worker runs relay I/O on its own thread, separate from the decision-critical
loop. It refreshes the cache only after a receipt is written or a prior cache
refresh error needs recovery. Worker diagnostics expose watcher state, the
last wake-up source, fallback-poll count, last outcome count and watcher error.

## Safety invariants

- The event spool and receipt documents are immutable and digest-verified.
- The Decisions inbox commit precedes receipt creation.
- A receipt without its matching durable inbox row is rejected.
- An existing receipt must match the inbox payload, digest, receiver identity
  and receive clock exactly.
- Outbox reconciliation does not mark a record delivered without a matching
  durable receiver receipt.
- All six context members retain exact build pins and point-in-time cutoffs.
- `decision_eligibility_asserted=False` remains invariant. Relay receipt,
  cache availability, or event delivery never grants strategy eligibility,
  execution authorization, or live-order permission.

## Verification

Worker-level tests:

```powershell
uv run pytest -q tests/data_platform/test_medallion_decision_context_worker.py tests/data_platform/test_medallion_decision_context_relay.py
```

The event test requires the installed `watchdog` dependency. It verifies
cross-process-style atomic file publication wakes the receiver without waiting
for the long fallback interval. A separate test verifies that watcher startup
failure leaves bounded polling operational.

Run the complete repository quality gates after the focused tests. Confirm
runtime diagnostics show `event_wakeup_enabled=True` and
`event_watcher_active=True` on Windows; if the watcher cannot start,
`watcher_error` must be visible and `fallback_poll_count` must advance.

## Acceptance boundary

The real-source six-family decision-context acceptance is a separate gate.
It requires live market-session source observations, published Gold artifacts,
freshness assessment, an atomic context bundle, delivered outbox event, durable
relay receipt, exact Decisions inbox row and restart/recovery reconciliation.
That session-dependent proof remains open until the next NSE market session.

This relay implementation is transport readiness only. It does not close the
real-source acceptance gate and does not authorize a data cutover, decision
eligibility, strategy promotion, or live execution.

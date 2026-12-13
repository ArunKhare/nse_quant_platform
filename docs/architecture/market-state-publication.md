# Market-State Snapshot Publication and Reader Contract

## Purpose

The market-state file publication path provides an immutable snapshot plus a single latest-version pointer for cross-process consumers. The payload is observational capture state only; it cannot assert decision eligibility.

## Publication contract

The publisher:
1. Validates the observational payload contract and timestamps.
2. Assigns a unique snapshot identity.
3. Writes the immutable payload under `snapshots/<snapshot_id>.json`.
4. Flushes and fsyncs the temporary file.
5. Atomically replaces the final immutable snapshot path.
6. Writes `latest.json` through a same-directory temporary file and atomic replacement.

The latest pointer includes the schema version, snapshot identity, relative snapshot path, publication timestamp, and completeness value. The reader verifies that each pointer field agrees with the referenced immutable snapshot.

## Cross-process reader behavior

The reader opens and parses `latest.json`. On Windows, a concurrent process or external file scanner can briefly deny access during file replacement. The reader therefore performs a small bounded retry for transient filesystem read errors and JSON parse failures.

The retry is deliberately limited:
- five read attempts maximum;
- short increasing delays between attempts;
- a missing pointer remains a distinct `latest_snapshot_pointer_missing` error;
- a pointer that remains unreadable or malformed raises `latest_snapshot_pointer_invalid`;
- pointer identity, path containment, schema, timestamp, completeness, and freshness checks remain mandatory.

The reader does not fall back to an older snapshot. A persistent invalid pointer remains fail-closed.

## Regression coverage

The publication tests cover:
- immutable snapshot creation and latest-pointer advancement;
- missing and malformed pointers;
- transient pointer read contention followed by a successful read;
- persistent invalid pointer rejection;
- path traversal rejection;
- stale and incomplete snapshot rejection;
- observational-only decision eligibility semantics.

The cross-process integration test additionally verifies that a separate process can consume advancing publications and that a restarted publisher advances the pointer to a new immutable snapshot.

## Operational interpretation

A valid latest pointer proves that a consumer can resolve a structurally consistent published snapshot. It does not establish provider freshness beyond the configured age check, exchange-session validity, Silver/Gold completeness, strategy eligibility, or permission to trade.

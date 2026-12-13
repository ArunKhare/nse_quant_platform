# FS1c: native capture health, recovery planning and drain gating

Status: source-preserving diagnostics and planning. No automatic source repair.
Requires QA-passed A1/A2, corrected FS1a and FS1b native capture. Silver decoding is
intentionally a separate subsequent package, not hidden inside recovery.

## Purpose

Make incomplete/failed evidence inspectable without truncating it, deleting records,
rewriting seals or declaring failed capture successful. Identify contiguous valid
prefixes for human review. A recovery candidate is not automatically ingestible data.

## Implemented

capture_health.py: bounded file/envelope/seal/audit inspection and evidence fingerprint.
capture_health_cli.py: stdout inspection; optional audited plan export outside source.
scripts/inspect/inspect_capture_health.py: thin CLI.
drain_capture.py: replaces native drainer with a health-gated version 2, retaining
stable segment batch identities and FS1a idempotency. No legacy execution path.

Health states include CLOSED_VERIFIED, EMPTY_CLOSED_VERIFIED, FAILED_WITH_EVIDENCE,
CLOSED_REQUIRES_REVIEW, INCOMPLETE_REQUIRES_REVIEW and UNSTABLE_OBSERVATION.
Only a nonempty, closed, structurally verified, successfully audited session is
eligible for normal draining. This is capture-integrity eligibility, not quote quality
or research/trading eligibility. An empty clean session is not useful market data.

## Inspection contract

Read original source using normal read-only file operations and read-only DuckDB.
Never initialize source schemas, update audit events, truncate a tail, skip a corrupt
middle record, regenerate a seal or change original receipt identities/timestamps.

Checks include:
- start/final version and source/session identity;
- capture audit state for capture.kite_raw@1, capture.kite_decoded_ticks@1 or
capture.kite_source_observations@1, not an unrelated successful job;
- segment filename order and local receipt sequence;
- bounded UTF-8 JSON envelope parsing, base64 and aware receipt timestamps;
- payload representation and native origin contract, including canonical
  native option-chain snapshot replay validation for the live WebSocket contract;
- checksums, bytes, record counts and listed/orphan seals;

The inspector supports two distinct source contracts and does not conflate them:
- `kite_websocket` / `live_provider`: WebSocket frame bytes, text payloads,
  decoded tick JSON, or `native-option-chain-snapshot@1` artifacts. The native
  snapshot representation is accepted only under this exact source/origin pair.
  Its decoded bytes are checked by the canonical
  `native_option_chain_snapshot.replay_snapshot()` codec using the computed
  SHA-256 payload digest. The codec validates the snapshot structure and the
  inspector additionally requires a `kite_live_option_chain:` source label whose
  run ID, aware timestamp and expiry agree with the snapshot body and envelope
  instrument reference. Invalid source labels, malformed bodies and checksum
  mismatches deny automatic ingestion. Existing raw WebSocket and decoded-tick
  validation remains unchanged.
- `kite_rest_historical` / `historical_import`: provider-returned
  `kite_historical_candle_json@1` records with symbol, instrument token, interval,
  timestamp, OHLCV and matching NSE instrument reference.

Historical candle journals use the same durable envelope, sequence, acknowledgement
and seal format, but their source/origin/payload semantics differ. A WebSocket-only
validator must not be used to diagnose historical candle sessions. A clean historical
capture inspection proves journal integrity and candle-record shape; it does not prove
historical coverage, gap-free exchange publication, or Bronze/Silver parity.
- partial/unterminated tails and first invalid offsets;
- source size/mtime and metadata changes during inspection;
- explicit per-line, segment-count, segment-size and total-byte budgets.

No raw payload, decoded account message or base64 payload is included in reports.
The source path and session identity remain business metadata; secure report access.
A busy/unreadable audit DB is not called corrupt. A RUNNING job does not prove its
process is alive, and a missing final file does not distinguish active vs crashed.
This is an offline evidence inspector, not a heartbeat/failover service.

Default budgets: 4096 segments, 8 MiB per segment, 1 GiB total data, 2 MiB per line,
1 MiB metadata file. Budget exhaustion explicitly denies automatic ingestion.
Directory enumeration is bounded. A limited evidence fingerprint describes inspected
coverage and limits; it is not a cryptographic proof about uninspected files.

## Prefix semantics

valid_prefix_bytes and complete_records describe only the contiguous validated prefix
up to the first bad/unterminated record. Later plausible records are not silently
skipped into a repaired stream. A newline-terminated record is required even if an
unterminated tail happens to parse as JSON. The native writer acknowledges complete
newline envelopes, so tail completeness is not inferred.

An unsealed stable segment may produce REVIEW_PREFIX_AS_NEW_EVIDENCE_ONLY. Every
candidate has auto_ingest=False. No candidates are proposed from an unstable observation
or from a sealed file whose contents disagree with its seal. Preserve the source first;
any future approved copy is a separate artifact with recovery provenance, not a rewrite.

## Commands

Read-only report:

    uv run python scripts/inspect/inspect_capture_health.py --session-dir data/bronze/journals/SESSION_ID

Add --require-clean for exit 2 when ordinary draining is not eligible. Default exit 0
means inspection completed, not that capture was healthy.

Publish a review plan (does not execute recovery):

    uv run python scripts/inspect/inspect_capture_health.py --session-dir data/bronze/journals/SESSION_ID --publish-plan --output-root data/capture_reviews --code-revision YOUR_COMMIT

Publication creates a UUID-named output directory, separate inspection audit DB,
content-addressed manifest, health JSON, nonexecuting recovery plan and receipt. It
rechecks the observed evidence fingerprint before publication. It does not lock/freeze
an externally changing source or make a multi-file atomic snapshot. Every actual
recovery operation must revalidate its input fingerprint again.

A failed review publication may leave partial outputs in its own failed run. Verify
its audit state and receipt before treating it as a completed review. No original
capture state changes because a review job succeeds.

## Source-to-Bronze reconciliation

`scripts/inspect/reconcile_capture_bronze.py` is a read-only acceptance check for
one closed session. It verifies capture-health/audit state, exact sealed segment
hashes, each deterministic `kite:<session>:<segment>:<sha256>` batch receipt,
the stored input artifact hash, first-write/retry/conflict counts, the session-level
ingestion receipt and its content-addressed manifest, the parent ingestion audit
outcome and Bronze event identity counts.

    uv run python scripts/inspect/reconcile_capture_bronze.py --session-dir data/medallion/bronze/journals/SESSION_ID

Run this after the owner has completed ingestion and released its DuckDB writer lock;
do not open the database read-only while the owner is actively writing. The command
defaults to the configured unified Medallion DB and capture-ingestion manifest root.
The reconciler validates Bronze `source` and `origin_kind` against the immutable
`session_start.json` contract: `kite_websocket` / `live_provider` or
`kite_rest_historical` / `historical_import`. It does not relabel historical rows as
live WebSocket observations. Unsupported source/origin pairs fail closed.
It never opens a writer connection. PASS means the inspected journal
and committed Bronze receipts reconcile; it does not prove that the provider emitted
every expected market event or that Silver/Gold/decision readiness is satisfied.

## Drain update

Native drainer now requires the health gate before planning or opening a target writer.
It includes evidence fingerprint and inspection limits in its audit plan. Existing
raw-buffer checksum validation and per-segment atomic idempotent appends remain.
The operation version changes to ingest.kite_segments@2 / ingest.kite_segment@2.
The stable batch identity is unchanged, so an already committed segment is not reinserted.

Use --max-inspection-bytes / --max-inspection-segments only after explicit capacity
review when capture budgets legitimately exceed defaults. Failed, incomplete, empty,
resource-limited or audit-unverified sessions are not made ingestible by a flag.
There is no --force-clean or --ignore-corruption escape hatch.

## Limits and next work

Contiguous locally assigned receipt IDs do not prove the broker/network delivered
every market event. Integrity hashes are not signatures/WORM protection against an
attacker who can edit all metadata and hashes. Permissions and off-host preservation
remain operational requirements. No feature freshness/liquidity/expiry coverage grade
is inferred from a clean journal.

Actual recovery execution, source snapshot preservation workflow, operator approval,
auto-resume and capture crash reconciliation are not implemented here. Silver decoding
needs an independently versioned raw packet codec plus instrument metadata and event/
receipt/availability semantics. Do not normalize partial evidence as if it were complete.

## Validation

18 unit/fixture cases passed here with real temporary source files and minimal real
DuckDB audit fixtures. Covered no source changes, positive gating, truncation, corrupt
middle records, checksum failure, missing final/audit states, empty capture, resource
limits, orphan seals, source changes, busy DB, CLI return semantics and output exclusion.
An actual A1/FS1b integration case is included for local execution, not run here.

Native option-chain snapshot regression coverage has since been added for mixed tick/snapshot
sessions, segment rotation, malformed snapshot bodies, invalid live source labels, source/origin
mismatch and payload checksum failures. These new cases are committed but remain pending local
execution; the earlier 18-case result does not include them.

    uv run pytest tests/data_platform -q
    uv run pytest tests -q
    uv run ruff check src/nse_quant/data_platform scripts/inspect scripts/ingest tests/data_platform
    uv run mypy
    git diff --check

Full native drain integration, review publication integration, Windows filesystem
behavior, process-crash, sustained volume, adversarial filesystem and production
acceptance remain local validation. No broker connection or Git commit was performed.

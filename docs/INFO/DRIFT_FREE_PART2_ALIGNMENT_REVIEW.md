# Drift-free implementation Part 2 — architecture alignment review

**Status:** Review note; non-normative  
**Source reviewed:** `docs/INFO/Drift-free implementation-Part2`  
**Review baseline:** `chore/legacy-analytics-retirement-20261210` at `a7f6a722c7a575272ba4a829df62b91d101183cb`  
**Authority:** `docs/IMPLEMENTATION_CHARTER.md` and the governed configuration/readiness documents remain authoritative.

This note extracts potentially useful ideas from Part 2 so they can be reviewed later. It does not amend the implementation charter, create production requirements, authorize a cutover, or enable a production capability. Part 2 is treated as a technical reference, not an implementation specification.

## 1. Executive disposition

Retain Part 2 as a source of design prompts, but do not adopt its proposed storage topology or execution authority model. The current platform already has a governed Medallion implementation direction: one owner for the unified `medallion.duckdb`, Bronze/Silver/Gold schemas, separate operational stores, and an event-driven operational path. Redis is optional telemetry/cache infrastructure, not authoritative market-data storage or decision state. Quack remains an optional, authenticated snapshot transport whose production opt-in is separately gated.

The best near-term work to pair with option-stream/native-quote reconciliation is **measurement-first reconciliation optimization**: instrument stage timings, row counts, cache hits/misses and query/resource settings; then optimize only the measured hot stage while preserving exact source pins, migration receipts, quote-field parity, and fail-closed results. Do not change writer ownership or reconciliation acceptance criteria to improve speed.

## 2. Proposal disposition

| Part 2 proposal | Disposition | Alignment / action |
|---|---|---|
| Dynamic instrument-token resolution from the provider instrument master | **Retain / verify existing implementation** | Dynamic identifiers and point-in-time instrument metadata are useful. Verify the current canonical instrument-master path and expiry/session handling; do not add a second token registry. |
| Three sockets and the proposed 3,200-token universe, including NIFTY 500 and stock options | **Future work / not approved** | Universe expansion is outside the initial NIFTY decision scope. The numeric token allocation is an estimate, not a verified provider limit or approved subscription policy. |
| Preserve source timestamps, receipt timestamps, payload identity and immutable capture lineage | **Retain** | Align with existing Bronze event identity, envelope hashes, source pins, capture-session receipts and immutable ingestion batches. Preserve what the provider actually supplies; do not describe normalized decoded tick JSON as original wire bytes. |
| Redis Streams or Kafka as the authoritative hot Bronze bus | **Reject as the default architecture** | Do not introduce a second authoritative capture transport. Use the currently governed capture owner and bounded operational event/capture handoff. Redis observability/cache remains optional. |
| 60-second Parquet/Delta cold Bronze flush | **Reject as a replacement for governed Bronze** | The target is unified Medallion DuckDB Bronze with audited ingestion receipts. Parquet may be considered later for a separately approved export/archive use case, not as a parallel source of truth. |
| Delta Lake / Iceberg as Silver storage and independent normalizer writer | **Reject for current implementation** | Silver is a schema in the unified Medallion store, owned by the Medallion writer. Do not create another Silver writer or an alternate persistence lineage. |
| Point-in-time corporate actions, stable asset identity, timestamp-aligned spot/options observations | **Retain as analytical requirements** | These are valid data-quality and research concerns. Implement through the existing governed reference-data and Silver lineage, with explicit source/revision/session pins. |
| Black-76 / Black-Scholes Greeks and option-chain features | **Retain only within governed analytics** | Derived analytics belong in the relevant Silver/Gold build path with versioned inputs and reproducible evidence. Do not place expensive calculations in the event receiver or execution hot path. |
| Redis Gold hashes as the execution engine's strict read source | **Reject** | Redis must not become decision authority. Decision context must be published, versioned and evidence-pinned through the governed Gold/approved snapshot boundary. |
| Strict stale-data checks and fail-closed entry controls | **Retain / map to existing policy** | Preserve governed freshness, evidence and risk gates. Do not copy the Part 2 thresholds without calibration and explicit policy review. |
| Proposed order-rate limits, modification count, VIX thresholds and event rules | **Requires external/provider evidence and policy approval** | These are not established by the reference. Validate against current Kite documentation/account limits and approved risk policy before configuring them. |
| Four independent ingestor/normalizer/publisher/execution processes | **Reject as a target topology** | It creates multiple writers and a second data plane. Preserve the existing sole-writer Medallion ownership and explicit operational boundaries. Isolate research workloads without creating competing operational owners. |
| Replay Redis Streams from 09:15 after a crash | **Requires evidence / rewrite** | Recovery must be demonstrated from durable, acknowledged capture records and immutable receipts. A bounded or trimmed Redis stream alone is not proof of lossless replay. |
| Parquet partitioning, immutable finalized files and atomic same-volume writes | **Retain as conditional engineering guidance** | Relevant only if a separately approved export/archive artifact is introduced. Path containment, no-overwrite semantics, fsync/durability and Windows file-lock behavior require tests; the sample writer is not production-ready as written. |
| Windows/Linux portability via configured data roots and `pathlib` | **Retain / map to current configuration** | Use the platform's governed Medallion root and settings. Do not introduce a parallel `TRADING_DATA_ROOT` namespace or duplicate configuration surface. |
| Resource estimates (RAM, SSD, Redis caps, throughput) | **Requires measurement** | Treat as planning assumptions only. Benchmark on the target machine with representative sessions and concurrent research load before setting resource limits. |
| 2017–2026 coverage, option-chain history, minimum trade counts and latency SLAs | **Research acceptance candidates; not approved gates** | Convert into explicit research/validation criteria only after data availability, survivorship treatment, sample-size methodology and measurement protocol are agreed. |

## 3. Architecture conflicts to preserve during review

1. **Single Medallion writer:** Bronze, Silver and Gold are schemas in the unified `medallion.duckdb`; do not create separate live Silver/Gold writers.
2. **Operational and analytical planes remain distinct:** decisions and paper orders retain their governed operational stores. Analytical publication does not replace operational state.
3. **Redis is not authority:** heartbeat/health telemetry and optional cache functions do not establish market-data truth, writer leases, decision eligibility, publication authority or trading permission.
4. **Gold publication is evidence-pinned:** strategy/risk consumers must use validated published context or the approved immutable snapshot boundary, not arbitrary Redis keys or mutable Bronze/Silver reads.
5. **Hot path remains bounded:** no heavy Pandas/Polars rolling work, full reconciliation, or Silver/Gold rebuild in the event callback or decision-critical path.
6. **Initial scope and safety remain unchanged:** NIFTY is the initial tradable underlying and the initial strategy is `iron_condor_monitor`; stock options, broad universe expansion, spreads and multi-leg strategies remain disabled unless separately approved. Paper-only operation remains the default; live execution is not authorized.
7. **Migration is evidence-gated:** do not remove the option-stream sidecar, legacy `kite_stream` dependency or market-state publication until exact parity, operational recovery and rollback acceptance are documented.

## 4. Useful ideas to carry forward

- Stable instrument identity and explicit instrument-master revision pins.
- Exchange/source time separated from server receipt/recording time.
- Exact spot/options timestamp alignment, with explicit tolerance and missing-data outcomes.
- Point-in-time corporate-action and reference-data revisions.
- Immutable, versioned Gold artifacts with source lineage and freshness metadata.
- Fail-closed behavior when required evidence is missing, stale, ambiguous or inconsistent.
- Cross-platform path handling through the existing configuration layer.
- Resource and latency claims backed by reproducible measurements rather than assumed targets.

## 5. Reconciliation optimization — recommended sequence

The reconciliation utility is a read-only acceptance check. Performance work must preserve that property and must not weaken parity.

### R0 — Add measurement before changing algorithms

**Implementation status (2026-12-12): instrumented with a verified owner snapshot; target-environment baseline still pending.** The native quote reconciliation report schema is now `option-stream-native-quote-reconciliation@7`. It records monotonic elapsed timings for legacy scan/payload verification, native query/lineage validation, inventory matching, migration receipt verification, quote comparison and total runtime. It also reports source/verification counts and session/segment validation-cache hits and misses. Before reading owner data, reconciliation takes the writer's OS lock, exports/imports through DuckDB into a run-unique temporary database, verifies the unchanged source identity, required schemas, table/column catalog, table row counts and snapshot hash, then releases the owner lock. All reconciliation reads are read-only against that verified snapshot. A separate process lock protects the snapshot lifecycle; incomplete managed runs are cleaned on the next start, and storage is preflighted at four times the owner database plus WAL size. The DuckDB 2.0 export/import path omits triggers, so a source with persistent triggers is rejected. These checks fail closed and do not affect parity or authorization flags.

No batching or parity algorithm has been changed in this R0 step. Run the focused tests and capture a representative report on the target Windows environment before selecting R1.

Record per-stage elapsed time and counts in the JSON report:
- legacy Bronze scan and payload verification;
- native Bronze scan and recording validation;
- session/segment validation cache hits and misses;
- migration receipt and target-event verification;
- snapshot comparison;
- total elapsed time and configured DuckDB thread/memory settings.

Use monotonic elapsed-time measurement. Keep timings diagnostic (not part of parity decisions or deterministic evidence hashes unless the report schema explicitly defines them). Progress output should report work completed, not imply owner liveness is ingestion progress.

### R1 — Optimize the measured bottleneck

**Implementation status (2026-12-12): snapshot, deterministic shard, and bounded-worker tranches implemented; full-suite QA and representative-data benchmark pending.**

The reconciliation path batches migration-receipt and target Bronze event lookups. Instead of issuing two queries for every matched snapshot, it issues two parameterized set-based queries per bounded batch (default 250 pins). The batch size is governed by `medallion.reconciliation.receipt_batch_size` and can be overridden with `--receipt-batch-size`. Exact one-to-one receipt/target cardinality, status, source lineage, payload bytes, envelope JSON, target batch/job/fingerprint, source/format and live-provider origin checks remain required. Batch query counts are included in the report.

A second tranche now reuses the initial set-based native Bronze event scan rows during per-recording verification. It removes the repeated `SELECT ... WHERE capture_event_id = ?` round trip for each native event. The verifier still checks the exact event identity, envelope, payload hash, codec, source clocks, session receipt/counts, parent/child audit jobs, segment batch, full batch event membership, input artifact hash and lineage fingerprint. Duplicate event IDs in the scan are explicitly rejected as ambiguous. Session and segment validation caches remain run-local. The report records preloaded native event rows, per-event lookup queries avoided, and ambiguous event-ID count.

The verified snapshot handoff uses the owner lock and DuckDB logical export/import, then validates source identity, snapshot hash, required catalog and row counts before use. Snapshots are unique, bounded, and cleaned under a separate reconciliation lock. Persistent DuckDB triggers are rejected because the selected DuckDB export/import path does not preserve them.

Native recordings are assigned deterministically by `(capture_session_id, first_batch_key)` and globally ordered before assignment. Each configured worker has its own read-only connection to the same verified snapshot and a run-local lineage cache. Worker count defaults to one. Total threads and memory are divided across workers; worker failure or timeout interrupts active connections and fails the reconciliation closed. The report evidence hash excludes timing/resource/worker diagnostics. `--verify-worker-parity` runs both modes against one snapshot and reports wall time, Python allocation peak, query-family count, workers and per-worker resource limits.

Focused snapshot, sharding, resource-setting, worker-isolation and empty-inventory parity tests pass in the current Windows environment. Representative data parity and performance benchmarking, full-suite QA and static checks remain pending. No performance improvement is claimed.

Owner-cycle review found a strict serialized sequence, with conditional instrument-registry refresh, daily/retry-gated RBI reference refresh, market-session-gated native surface stages, and downstream Gold/decision stages. Stage elapsed/status/error telemetry is already emitted for cycles exceeding the existing reporting threshold. The available checkout contains no representative `OWNER_CYCLE_TIMING` samples to justify changing due conditions or stage cadence. Scheduling changes are therefore deferred rather than inferred from source order alone; this tranche preserves existing ordering, retry behavior and the single writer.

Next candidates, subject to target profiling:
- Avoid repeated decoding/materialization of immutable source artifacts with a bounded run-local cache keyed by verified immutable hashes.
- Reduce Python object retention only if duplicate detection and complete mismatch reporting remain equivalent.
- Benchmark DuckDB thread/memory settings and local worker counts against representative source sizes; do not assume more threads are faster or increase global acquisition/owner worker counts.

### R2 — Prove semantic equivalence

For each optimization:
- Compare old and new reports on the same immutable database snapshots.
- Require identical status, source/native/matched counts, missing/native-only sets, migration receipt errors, native recording errors, and quote mismatch set.
- Add adversarial tests for duplicate pins, missing/ambiguous receipts, corrupted payload/envelope hashes, cache reuse across multiple events in one segment, and read-only operation.
- Capture wall time, peak memory and query counts for before/after runs.
- Keep sidecar retirement and producer cutover authorization false until separate parity and rollback acceptance.

## 6. Part 2 sample-code review notes

The illustrative `storage_bridge.py` must not be copied into production without redesign and tests:
- A caller-controlled relative path must be resolved and proven to remain under the configured base directory.
- Finalized immutable artifacts must not be silently overwritten.
- Atomic rename alone does not establish complete crash durability on every filesystem/platform.
- Redis stream consumers need a durable acknowledgement/reclaim/replay contract; a trimmed stream cannot guarantee recovery.
- Redis Gold keys need immutable artifact identity and source/evidence pins; a timestamp/TTL check alone is insufficient.
- The sample's batch timestamping and reader checks do not establish exact per-record source clocks or the complete platform evidence contract.

## 7. Review checklist

- [ ] Confirm each retained item is already implemented or assign an owner/work item.
- [ ] Validate provider limits and all numeric thresholds from authoritative sources.
- [ ] Agree which research-history and statistical criteria are actual acceptance gates.
- [ ] Review reconciliation profiling results before selecting R1 optimization.
- [ ] Require report equivalence and adversarial tests for every performance change.
- [ ] Reconfirm parity, rollback and operational recovery before any source retirement or producer cutover.

## 8. Source documents

- `docs/INFO/Drift-free implementation-Part2` — source proposal reviewed.
- `docs/IMPLEMENTATION_CHARTER.md` — governing architecture and scope.
- `docs/MEDALLION_OPERATIONAL_GUIDE.md` — Medallion ownership and operational procedures.
- `docs/PRODUCTION_OPT_IN_READINESS_REGISTER.md` — production opt-in and acceptance evidence.
- `docs/OPERATIONS.md` — operational configuration and health procedures.
- `config/settings.yaml` — current governed configuration, including dedicated read-only reconciliation resource limits.

# Production Opt-In Readiness Register

**Audit date:** 2026-12-10  
**Audited branch:** `fix/dec10-medallion-qa-legacy-retirement-v2`  
**Authority:** This register is the consolidated evidence index for the five optional runtime capabilities listed below. It does not replace their implementation contracts, operational procedures, or governance approval.

## 1. Purpose and decision rule

This register answers four different questions for each opt-in:

1. **Implemented** — are the typed settings, validation, implementation and focused tests present?
2. **Integrated** — is the capability wired to its intended process owner and downstream consumer?
3. **Operationally accepted** — has the target Windows runtime been exercised for restart/recovery, sustained load, backup/restore and failure behavior, with evidence recorded?
4. **Authorized to enable** — has a separate governance decision approved enabling this capability in the intended environment?

These states are not interchangeable. A passing unit test does not establish operational acceptance; operational acceptance does not itself grant authorization.

### Status vocabulary

| Status | Meaning |
|---|---|
| `IMPLEMENTED` | The relevant typed configuration, code path and focused regression coverage exist. |
| `PARTIAL` | Some implementation or integration exists, but an identified code, consumer, or evidence boundary remains open. |
| `OPEN` | Required acceptance evidence or an authoritative decision is not present. |
| `BLOCKED` | A known dependency, contradiction, or failed gate prevents a safe readiness claim. |
| `NOT AUTHORIZED` | No explicit governance approval to enable the capability has been recorded. |

**No switch is authorized by this register.** No live order execution, live trading, production cutover, sidecar deletion, or new-entry eligibility is authorized here. Existing fail-closed behavior remains mandatory.

## 2. Current configuration snapshot

The checked-in `config/settings.yaml` on the audited branch contains the following values. They are repository configuration, not proof of the effective process configuration: environment variables and `.env` override YAML under the precedence contract in `docs/CONFIGURATION.md`.

| Capability | Canonical key | Checked-in value | Meaning |
|---|---|---:|---|
| Native IV30 surface Quack | `native_surface_quack.enabled` | `false` | Publisher/reader endpoint remains off by default. |
| Decision event transport | `decision_event_transport.enabled` | `false` | Authenticated loopback event channel remains off by default. |
| Market-state Quack | `quack.enabled` | `false` | Generic market-state Quack endpoint remains off by default. |
| Decision-context relay retention | `medallion.decision_context_relay_retention.enabled` | `false` | Archive/compaction remains off by default. |
| Native reference acquisition | `medallion.native_surface.enabled` | `true` | **This capability is already configured on in the checked-in YAML for NIFTY.** It must not be mistaken for evidence that provider acquisition, reference Silver reconciliation, session freeze, native surface recording, or operational acceptance succeeded. |

For the enabled native-reference setting, the YAML scope is `underlyings: [NIFTY]` and `max_forward_quote_age_seconds: 300`. The typed model validates a non-empty unique uppercase underlying list and a bounded forward-quote age. The operator must inspect the actual effective settings and process arguments before treating the YAML value as the runtime state.

## 3. Five-switch readiness summary

| # | Opt-in | Implementation | Integration | Operational acceptance | Authorization |
|---:|---|---|---|---|---|
| 1 | `native_surface_quack.enabled` | IMPLEMENTED | PARTIAL — owner publisher and provider/reader code exist; end-to-end paper-loop consumption and operational evidence still need proof | OPEN | NOT AUTHORIZED |
| 2 | `decision_event_transport.enabled` | IMPLEMENTED | PARTIAL — authenticated transport and inbox exist; live capture publisher and paper-loop receiver lifecycle must be proven together | OPEN | NOT AUTHORIZED |
| 3 | `quack.enabled` | IMPLEMENTED | PARTIAL — authenticated snapshot boundary exists; production owner/consumer wiring and exact-state acceptance remain open | OPEN | NOT AUTHORIZED |
| 4 | `medallion.decision_context_relay_retention.enabled` | IMPLEMENTED | PARTIAL — owner cycle is wired; archive location and recovery/restore acceptance remain open | OPEN | NOT AUTHORIZED |
| 5 | `medallion.native_surface.enabled` | IMPLEMENTED | PARTIAL — owner-side RBI/NSE/Kite acquisition and exact-pinned session-freeze path exist; actual source reconciliation and successful runtime evidence are absent from this repository audit | BLOCKED on evidence and documentation reconciliation | NOT AUTHORIZED |

The overall production opt-in state is **NOT READY**. Do not enable the four disabled switches or change the already-enabled native-reference configuration as part of closing this register.

---

## 4. Capability records

### 4.1 Native IV30 surface Quack

**Canonical setting:** `native_surface_quack.enabled`  
**Typed owner:** `NativeSurfaceQuackSettings` in `src/nse_quant/core/settings.py`  
**Default:** `false`  
**Checked-in value:** `false`  
**Secret:** `NATIVE_SURFACE_QUACK__TOKEN`; 43-character URL-safe token. Token is excluded from model representation.

**Implementation evidence**

- `src/nse_quant/data_platform/native_surface_quack.py` implements the owner-side publisher, exact Medallion replay before publication, receipt validation, authenticated serving, reader connection and native IV30 provider.
- `src/nse_quant/data_platform/medallion_capture_consumer.py` accepts the typed setting, initializes the publisher only when enabled, and starts the separate native-surface Quack endpoint.
- The owner rejects an enabled Quack service without a configured native-surface underlying scope. The native-surface and generic Quack endpoints must not share a port.
- `tests/core/test_quack_settings.py` verifies disabled-by-default behavior, token requirements, token format and nested environment propagation.
- `tests/data_platform/test_native_surface_quack.py` exercises receipt validation, publication/replay and provider behavior.

**Still required before operational acceptance**

1. Prove the running owner publishes the exact receipt from the intended unified Medallion recording and the paper-loop provider consumes that same receipt; capture the observation ID, surface hash, replay result and reader diagnostics.
2. Exercise invalid/missing token, stale receipt, invalid tenor/expiry bracket, interrupted publisher, reader reconnect and owner restart. Every refusal must remain fail-closed.
3. Verify freshness and exact payload identity under sustained paper-session load; record queue/latency/resource metrics and recovery outcomes.
4. Confirm the actual token is supplied through the approved secret channel to the intended processes; never record the token in evidence or logs.
5. Obtain explicit authorization separately.

**Current decision:** implementation exists; operational acceptance and enablement authorization are open.

### 4.2 Decision event transport

**Canonical setting:** `decision_event_transport.enabled`  
**Typed owner:** `DecisionEventTransportSettings` in `src/nse_quant/core/settings.py`  
**Default:** `false`  
**Checked-in value:** `false`  
**Secret:** `DECISION_EVENT_TRANSPORT__TOKEN`; 43-character URL-safe token shared by the capture and paper processes. The host validator permits loopback only.

**Implementation evidence**

- `src/nse_quant/market_data/decision_event_transport.py` implements session-scoped sequence envelopes, bounded queues, publisher/server, inbox, continuity checks and explicit resynchronization.
- Queue overflow latches a fault; duplicate, gap and invalid sequence conditions are not silently accepted.
- `tests/core/test_decision_event_transport_settings.py` verifies disabled-by-default, shared-token requirement and loopback host validation.
- `tests/market_data/test_decision_event_transport.py` covers immutable session-sequenced events, queue overflow and explicit gap/duplicate handling.
- `tests/market_data/test_decision_event_socket_transport.py` covers authenticated TCP delivery and invalid authentication.

**Still required before operational acceptance**

1. Trace the actual live `kite_stream` publisher lifecycle and the `paper_loop` receiver/inbox lifecycle in the target invocation; verify both consume the same effective host, port and token settings.
2. Prove sequence continuity from capture through the paper-loop inbox under reconnect, queue saturation, process restart and shutdown. A gap must fault and require an explicit snapshot resynchronization; it must not silently continue.
3. Verify both processes restart into a fresh session identity and that no stale inbox/session state is reused.
4. Run target-Windows multi-process tests and a sustained market-session soak. Record throughput, end-to-end latency, queue high-water mark, memory, disconnects, faults, recovery and event accounting.
5. Keep decision/new-entry eligibility fail-closed until its separate evidence and policy gates pass. No live execution.

**Current decision:** transport primitives and tests exist; production process-to-process acceptance is not established.

### 4.3 Generic market-state Quack

**Canonical setting:** `quack.enabled`  
**Typed owner:** `QuackSettings` in `src/nse_quant/core/settings.py`  
**Default:** `false`  
**Checked-in value:** `false`  
**Secret:** `QUACK__TOKEN`; 43-character URL-safe token. Runtime settings validate bounded memory, thread count, age and token format.

**Implementation evidence**

- `src/nse_quant/market_data/quack_snapshot_boundary.py` implements authenticated serving/reading and market-state snapshot publication/validation.
- The snapshot contract checks identity, timestamps, expected instrument coverage and maximum age; exact-state comparison is available through the boundary helpers.
- `tests/core/test_quack_settings.py` covers defaults, token validation, resource bounds and environment propagation.
- `tests/market_data/test_quack_snapshot_boundary.py` and `tests/market_data/test_quack_snapshot_integration.py` cover boundary and integration behavior. The integration test is explicitly skipped unless `NSE_RUN_QUACK_INTEGRATION=1`; a normal green test run therefore does not prove that integration test ran.

**Still required before operational acceptance**

1. Identify and document the canonical owner process and intended paper-loop consumer for the production deployment; prove no competing writer or stale/reassembled copy can be served.
2. Compare the served snapshot with the exact owner-produced source payload, including instrument completeness, identity, source/receipt clocks and freshness.
3. Exercise invalid authentication, stale/incomplete snapshots, process restart, connection loss, bounded-resource behavior and consumer recovery.
4. Run the explicit Quack integration test in an isolated approved environment, then complete target-Windows operational and sustained-load acceptance.
5. Obtain explicit authorization separately.

**Current decision:** the transport boundary and focused tests exist; end-to-end production owner/consumer acceptance remains open.

### 4.4 Decision-context relay retention

**Canonical setting:** `medallion.decision_context_relay_retention.enabled`  
**Typed owner:** `MedallionDecisionContextRelayRetentionSettings` in `src/nse_quant/core/settings.py`  
**Default:** `false`  
**Checked-in value:** `false`  
**Configured policy:** 30 hot-retention days, at most 100 events per cycle, 3,600-second interval.

**Implementation evidence**

- `src/nse_quant/data_platform/medallion_decision_context_retention.py` archives event/receipt pairs, verifies archived bytes and manifests, and compacts eligible hot files only after archive verification.
- Archive manifests declare indefinite archive retention. The implementation preserves unacknowledged events and operational inbox/audit records; archive and manifest verification failures prevent unsafe hot-file deletion.
- `src/nse_quant/data_platform/medallion_capture_consumer.py` receives the typed retention settings and invokes compaction from the decision-context outbox cycle only when enabled and due.
- `tests/data_platform/test_medallion_decision_context_relay.py` covers verified archive/compaction, preservation of unacknowledged/fresh pairs, manifest failure, clock mismatch and interrupted cleanup recovery.

**Still required before operational acceptance**

1. Establish the approved durable archive root, volume/permissions, capacity policy, backup owner, restore procedure and recovery-point objective. The implementation's relay-root-relative archive path is not by itself an approved production archive location.
2. Perform a dry-run inventory and reconcile all hot event/receipt pairs, acknowledgements, archived objects and manifests before enabling compaction.
3. Exercise interruption at each archive/manifest/cleanup boundary, restart recovery, hash mismatch, disk-full and permission failure. Demonstrate that no unacknowledged or audit evidence is deleted.
4. Back up and restore the archive plus hot relay state in an isolated location; verify exact replay and manifest integrity.
5. Approve retention and archive policy through governance before enabling.

**Current decision:** implementation, owner-cycle wiring and deterministic tests exist; archive/restore and operational acceptance are open.

### 4.5 Native reference acquisition (RBI, NSE expiry calendar, Kite forwards)

**Canonical setting:** `medallion.native_surface.enabled`  
**Typed owner:** `NativeSurfaceReferenceSettings` in `src/nse_quant/core/settings.py`  
**Model default:** `false`  
**Checked-in YAML value:** `true`, scope `[NIFTY]`  
**Forward quote age:** 300 seconds.

**Implementation evidence**

- `src/nse_quant/data_platform/native_surface_reference_pipeline.py` provides explicit, restartable Bronze acquisition and Silver normalization workflows.
- `src/nse_quant/data_platform/native_surface_reference_owner.py` resolves exact RBI/NSE/Kite source assessment pins and persists the session-rate freeze; it rejects unverified, superseded, ambiguous or non-accepted source records.
- `src/nse_quant/data_platform/medallion_capture_consumer.py` wires the setting into the configured owner, constructs the Kite matched-forward provider, performs RBI acquisition, NSE calendar and Kite forward acquisition, resolves references, freezes the rate and then attempts native surface recording.
- The configured owner factory passes `settings.root_path / "medallion.duckdb"` as both the Medallion database and reference Silver database. The reference path is therefore wired to the unified owner connection in this branch's factory.
- `tests/data_platform/test_native_surface_reference_owner.py` covers exact source resolution and session freeze.
- `tests/data_platform/test_native_surface_reference_pipeline.py` covers provider-driven acquisition/normalization.
- `tests/data_platform/test_reference_data_unified_owner.py` verifies that reference Silver schemas initialize in the unified Medallion catalog.
- `tests/market_data/test_native_surface_reference_providers.py` covers the provider adapters.

**Documentation discrepancy — corrected in this register's companion change**

The audited `configured_consumer()` factory passes the unified `medallion.duckdb` path for `reference_silver_db`, and `tests/data_platform/test_reference_data_unified_owner.py` verifies unified-catalog schema initialization. `docs/MEDALLION_OPERATIONAL_GUIDE.md` already described unified reference Silver as the canonical target. The conflicting 2026-12-06 paragraph in `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` has now been corrected to describe the unified runtime writer and former `silver/reference_data.duckdb` as a transitional migration source. This resolves the documentation contradiction for the audited branch; it does not prove that historical sidecar records have been reconciled or migrated. Code wiring and a schema test alone do not prove source-to-target data parity.

**Still required before operational acceptance**

1. Inspect effective configuration, environment overrides, provider credentials and the actual owner invocation. The checked-in YAML is already set to true; do not change it again as part of this work.
2. Capture owner-produced evidence for RBI acquisition, NSE expiry-calendar acquisition, Kite matched forwards, accepted assessment revisions/context hashes, source-record IDs and session-freeze receipts for each configured underlying/session.
3. Reconcile the actual former `reference_data.duckdb` contents and source inventories against unified `silver.reference_data_assessments` and `silver.reference_data_records`. Require semantic/source-pin parity, not just file existence or row counts. Preserve source lineage and rollback evidence.
4. Prove source freshness, coverage, authenticity, supersession handling and provider failure behavior. A failed or missing RBI assessment must prevent downstream reference resolution and native surface recording.
5. Prove native S2 recording consumes the exact frozen RBI/NSE/Kite pins. Zero Silver rows or zero S2 surface variants are not successful operational acceptance.
6. Complete backup/restore, restart/replay and target-Windows operational acceptance. Keep decision eligibility false until its separate native IV30, analytics, governance and strategy gates pass.

**Current decision:** acquisition and owner-side exact-pin implementation exist, and the checked-in switch is true. Runtime evidence, historical reference-store reconciliation and operational acceptance remain open. This switch is not authorized by this register.

---

## 5. Cross-capability prerequisites

These prerequisites apply across the five opt-ins and must be evidenced once per deployment/environment where applicable:

- **Configuration:** inventory YAML, Pydantic fields, environment overrides, CLI overrides, constructor defaults and actual runtime consumers. Follow `docs/CONFIGURATION.md`; a YAML/model field alone does not prove wiring.
- **Effective configuration identity:** record non-secret effective settings and code revision for each owner/paper-loop run. Never log tokens or credentials.
- **Single-writer ownership:** preserve the named owner for each store and endpoint. No second capture owner, Medallion writer or competing publisher.
- **Fail-closed behavior:** missing/stale/incomplete/unverified data, token errors, sequence gaps, queue overflow, archive failure and source conflicts must refuse or fault; no silent fallback.
- **Lineage:** retain source payload/envelope hashes, event IDs, batch fingerprints, source assessment revisions, context hashes, audit job IDs and session-freeze identity.
- **Operational evidence:** record target OS/Python/DuckDB versions, exact full commit SHA, test commands/results, process topology, session IDs, resource metrics, restart/recovery outcomes and restore hashes.
- **Safety:** paper-only operation; no live order execution. No new-entry eligibility or publication authority is implied by these switches.

### Cross-cutting Redis process observability addendum (2026-12-11)

Redis process heartbeats are an optional operational-observability facility,
not a sixth production opt-in and not a prerequisite for any of the five
capabilities above. They do not publish market data, transport decision
events, own a store, coordinate writer locks, establish decision eligibility
or authorize trading.

**Implementation and integration status:** the shared Redis heartbeat worker
is wired to the `kite_stream`, `paper_loop` and `medallion_store_owner`
process roles. The Medallion owner publishes running and terminal lifecycle
status and refreshes liveness using its configured process-heartbeat cadence.
Redis connection/telemetry failures are intended to remain non-blocking for
the owner ingestion path. `scripts/inspect/redis_process_health.py` provides
read-only role-level health inspection.

**Observed Windows smoke evidence (2026-12-11):** the operator's supplied
health output reports `redis_available: true` and a fresh
`medallion_store_owner` heartbeat as `HEALTHY`. A previous owner run was
reported as `STOPPED` and remained visible while its key TTL was non-zero.
The combined role check reported `kite_stream` and `paper_loop` as
`MISSING` because those roles had no heartbeat records at inspection time.
This is consistent with an owner-only process topology; declare only roles
expected to be active. This smoke observation is not a sustained-load,
restart/recovery, failover or operational-acceptance result.

**Acceptance still open:** run the focused Redis heartbeat/health/owner tests
and the opt-in Redis integration test on the target Windows environment;
exercise owner restart, Redis outage/recovery and terminal status; capture
process topology, heartbeat cadence/TTL and logs; and verify that Redis
unavailability does not block ingestion. Until that evidence is reviewed,
Redis observability remains implemented but not operationally accepted.
No enablement authorization is required for the optional telemetry itself;
the operator controls whether a Redis endpoint is configured. No production
switch, five-switch disposition, Quack setting, publication authority or
trading permission is changed by this addendum.

Operational procedures are in `docs/OPERATIONS.md`; owner-specific
configuration and heartbeat lifecycle details are in
`docs/MEDALLION_OPERATIONAL_GUIDE.md`.

## 6. Required evidence package and closure

For each capability, attach or reference a durable evidence package containing:

1. Exact commit SHA and effective non-secret configuration identity.
2. Focused test output and full repository QA output from the target Windows environment.
3. Owner and consumer process logs with secrets redacted.
4. Positive-path receipt evidence and negative-path refusal/fault evidence.
5. Restart, recovery, soak and resource/latency measurements appropriate to that capability.
6. Backup/restore report and exact source/target lineage reconciliation where persistence or compaction is involved.
7. Named operator/architecture owner review and explicit governance authorization, if enablement is requested.

A capability can be marked **IMPLEMENTED** when its code and focused tests are present. It can be marked **OPERATIONALLY ACCEPTED** only after its environment-specific evidence is reviewed. It can be marked **AUTHORIZED TO ENABLE** only after a separate recorded approval identifies the environment, switch, scope, owner, rollback and expiry/review conditions.

## 7. Related authoritative documents

- `docs/CONFIGURATION.md` — configuration ownership, precedence, validation and wiring contract.
- `docs/MEDALLION_OPERATIONAL_GUIDE.md` — owner operations, storage ownership and sidecar retirement rules.
- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md` — capture, native option-chain and migration lineage; reconcile its stale reference-Silver statement as described above.
- `docs/MD01_OPERATIONAL_ACCEPTANCE.md` — capture/owner recovery, soak and backup/restore acceptance.
- `docs/DECISION_CONTEXT_RELAY.md` — relay transport, wake-up and recovery contract.
- `docs/NATIVE_ACCEPTANCE_SLICE.md` — native source-to-evidence acceptance slice; explicitly candidate/not QA accepted.
- `docs/OPERATIONAL_ACCEPTANCE.md` — general evaluator; it never grants production cutover or live trading.
- `docs/CURRENT_NATIVE_STATUS_STOCK_OPTION_LAUNCH_READINESS.md` — broader launch-readiness gates.

## 8. Audit limitations

This is a repository/code/documentation audit of the branch named above. It does not inspect the operator's local databases, running processes, live provider credentials, environment overrides, current NSE-session outcomes, Windows runtime, production network, backup media or real-market soak. No local Ruff, mypy, pytest, process restart, integration soak or restore exercise was run as part of authoring this register. Do not interpret source inspection or the existence of tests as a passing operational result.

**Register disposition (2026-12-10):** five capability records established; no production opt-in authorization granted; overall readiness remains **NOT READY**.

# Low-Latency Decision and Dual-Mode Execution Architecture

**Status:** Target architecture; bounded event transport and receipt-confirmed Medallion context consumption are implemented; incremental hot path and operational acceptance remain pending  
**Date:** 2026-12-11  
**Authority:** Implementation Charter 1.3.0  
**Scope:** Shared live decision engine, paper execution, and authorized live Kite execution

## 1. Objective

Support both paper trading and live broker execution through one strategy and risk-decision path. Market events must be evaluated without waiting for analytical database work, historical scans, Gold rebuilds, fixed polling intervals, dashboard activity, or non-critical telemetry.

"Low latency" is a binding architectural requirement. No numeric tick-to-decision or tick-to-order SLO is claimed until measured on the target Windows environment and validated against Kite feed and broker API behavior. Latency is measured separately for event ingestion, state update, strategy evaluation, risk authorization, broker submission, and broker acknowledgement.

## 2. Target topology

Kite streaming market-data session
  -> kite_stream (sole feed owner)
  -> normalize + sequence
  -> fan-out:
       A. bounded low-latency event path
          -> hot in-memory market state
          -> latest valid immutable Gold context snapshot
          -> warmed strategy runtime
          -> incremental strategy evaluation
          -> pre-trade risk and limits
          -> immutable order intent
          -> execution mode router
               -> PaperBroker -> paper order lifecycle
               -> KiteBroker  -> live broker order lifecycle
          -> reconciliation
          -> decisions / order audit
       B. durable capture journal
          -> Medallion single writer
          -> Bronze -> Silver -> Gold
          -> immutable context publication
          -> context snapshot update to decision runtime

The Medallion pipeline remains the authoritative durable analytical plane. The hot event path is a serving/runtime path, not a second data-capture owner or a second analytical source of truth.

## 3. Market-event ingress and hot state

- kite_stream remains the sole live feed/session owner. It normalizes each event once and fans it out to the durable capture handoff and the decision runtime.
- The decision runtime receives ordered, timestamped events through a bounded in-process or process-boundary transport selected by measured throughput and recovery behavior. It does not open the Medallion DuckDB writer.
- Each event carries canonical instrument/contract identity, provider sequence where available, exchange/source timestamp, receive timestamp, source/session identity, and payload integrity metadata.
- Hot state is keyed by canonical instrument/contract identity and updated incrementally. Strategy evaluation is triggered by relevant state changes, not by a 15-second polling loop.
- Queue overflow, sequence gaps, reconnects, stale events, clock anomalies, or lost subscriptions are explicit health faults. The runtime must resynchronize from an authoritative fresh snapshot and remain blocked for affected instruments until continuity and freshness are re-established. Silent event dropping is prohibited.
- The durable capture journal is bounded and acknowledged. Persistence/Medallion processing must not block feed callbacks or strategy evaluation; backpressure and journal failure are surfaced independently. The system must not claim durable capture for events that have not been durably acknowledged.

## 4. Analytics context and warmup

- Gold features, regimes, IV30, RV/VRP and evidence bundles are computed asynchronously by the Medallion owner and published atomically as immutable, versioned, point-in-time context.
- The decision runtime holds the latest validated context snapshot in memory and swaps it atomically when a new publication is received. No synchronous Bronze/Silver/Gold query, feature build, model fit, or historical replay is permitted in the decision hot path.
- Live tick-derived state (for example current spot and option quote marks) is updated incrementally. Slower analytical context is consumed from the last valid published version; the runtime records its exact revision, policy, source and freshness pins with every decision.
- Warmup is mandatory for each configured instrument, analytics family and timeframe required by a strategy. A strategy instance cannot become active until its required warmup states are READY and the required published context is valid and fresh.
- Warmup READY authorizes use of the corresponding analytics only. It does not grant strategy eligibility, risk approval, execution authorization, or broker access.
- A restart reconstructs warm state from durable Bronze/Silver and revalidates exact source/policy pins before the affected strategy instance is reactivated. Missing, stale, degraded or mismatched state blocks that strategy instance; no synthetic warmup or inferred history is allowed.

## 5. Decision and risk hot path

The synchronous decision path is deliberately small and deterministic:

1. Validate event identity, sequence/continuity, source clock and freshness.
2. Apply the event to the instrument's in-memory state.
3. Resolve the active immutable strategy configuration and latest valid published context snapshot.
4. Evaluate only the strategies/instruments affected by the event using incremental state.
5. Apply pre-trade and portfolio risk checks using current broker/paper positions, open orders, available funds/margin state, exposure limits, liquidity/quote quality, price collars and strategy-specific controls.
6. Produce either a blocked decision with explicit reasons or an immutable order intent with unique idempotency identity and exact decision/context/configuration pins.
7. Hand the intent to the selected execution adapter.

No network call to Medallion, synchronous analytics rebuild, unbounded lock, dashboard call, research computation, or optional Redis telemetry operation is allowed in this path. Risk checks must use a locally available, freshness-checked risk/position snapshot. If required risk state is unavailable or stale, new risk-increasing orders are blocked.

## 6. Shared decision engine and execution modes

Paper and live execution use the same strategy evaluation, decision contract, order-intent schema, pre-trade risk policy, position semantics, exit policy and audit identity. Only the execution adapter and broker-state source differ.

- Paper mode: default mode. PaperBroker simulates order acknowledgements, fills, partial fills, fees/slippage assumptions, positions, exits and reconciliation under explicitly configured simulation rules.
- Live mode: disabled by default. KiteBroker is the live adapter and must call the actual authenticated broker order APIs. A placeholder response, synthetic order ID, or authorization envelope is not order placement.
- Mode selection is explicit at process/session startup and is immutable for that running session. A live process cannot silently downgrade to paper on broker failure, nor can a paper process switch to live without restart and fresh authorization.
- The same immutable order intent is submitted to one selected adapter only. No dual submission, automatic retry with a new client identity, or fallback to another broker is permitted.
- Live authorization is a separate operational control: explicit user authorization for the session, live-enabled configuration, authenticated account identity, active kill switch state, complete readiness gates, and valid per-order decision/risk authorization. Credentials are sourced from approved secret configuration and never persisted in decision/order records.
- Live execution is not enabled by changing a YAML flag alone. It requires completion of the implementation and operational acceptance gates in this document and the charter.

## 7. Order lifecycle, idempotency and reconciliation

- Every order intent receives a stable client idempotency key before submission. Retries after timeout first reconcile by that key/order identity; they must never blindly submit a duplicate.
- Persist the minimal order intent and authorization/audit identity before the external broker side effect. This is a deliberately narrow durability boundary; strategy evaluation and feature computation remain non-blocking.
- Model created, submitting, acknowledged, partially_filled, filled, cancel_pending, cancelled, rejected, unknown and terminal/reconciliation states explicitly. Broker updates are authoritative for live order status and fills.
- Partial fills update leg-level positions and residual exposure immediately. Multi-leg execution must define legging risk and allowed partial-fill recovery; atomic execution must not be assumed unless the broker/exchange contract proves it.
- Reconcile local orders, broker orders, trades, positions, funds and margin on startup, reconnect, after ambiguous submission outcomes, and continuously at a bounded cadence.
- Any unexplained broker/local mismatch, unknown live order, stale position/margin snapshot, or failed reconciliation blocks new risk-increasing orders. Risk-reducing actions follow a separately defined emergency policy.
- Cancellation, modification, exits, and kill-switch actions use the same authenticated adapter and durable audit lifecycle.

## 8. Safety and failure policy

- The kill switch blocks new risk-increasing orders immediately and has a separately governed policy for cancellation and risk-reducing exits.
- Fail closed on missing/stale market data, stale analytics context, incomplete warmup, invalid strategy/evidence pins, failed risk checks, broker authentication/session loss, rate-limit exhaustion, unknown order state, or reconciliation failure.
- Do not retry non-idempotent broker operations blindly. Use bounded retries only where the broker operation and idempotency contract make them safe.
- No live order may be sent from research, backtest, replay, dashboard or migration processes.
- Tests use mocked broker APIs and isolated stores. Live credentials and real operational/paper databases are never used by automated tests.

## 9. Latency, throughput and observability

Record monotonic-clock durations and source/exchange timestamps for:
- feed receive -> normalized event;
- normalized event -> hot-state update;
- hot-state update -> strategy decision;
- decision -> risk authorization;
- authorized intent -> broker request;
- broker request -> broker acknowledgement;
- end-to-end event -> decision and event -> broker acknowledgement.

Report P50/P95/P99, maxima, queue depth/age, dropped/rejected events, sequence gaps, context age, warmup state, broker API latency/rate limits, reconciliation lag and event-loop stalls. Distinguish platform processing latency from exchange/network/broker latency. Establish numeric SLOs only after representative load tests and target-environment measurements.

## 10. Delivery and acceptance sequence

1. Reconcile charter, roadmap and historical execution records; keep the current live path disabled.
2. Implement and test streaming event fan-out, event sequencing, bounded queues, gap detection, resynchronization and hot-state recovery.
3. Implement the in-memory immutable context cache and atomic publication swap; enforce per-instrument/family/timeframe warmup readiness.
4. Implement event-driven incremental decision evaluation and latency instrumentation. Prove no synchronous Medallion access or analytics rebuild occurs in the hot path.
5. Unify paper/live order-intent and adapter contracts; upgrade paper lifecycle tests to cover partial fills, idempotency and reconciliation.
6. Implement the actual authenticated Kite live adapter, order lifecycle, broker event updates, margin/funds checks, partial-fill handling, cancellation, exits and reconciliation.
7. Complete risk, authorization, kill-switch, restart/recovery, ambiguous-submit and broker mismatch acceptance.
8. Run shadow evaluation, then paper trading under representative live feed load; compare decisions, timing and lifecycle behavior.
9. Complete a separately authorized, tightly limited live pilot only after all gates are signed off. The pilot must have explicit limits, monitoring, emergency stop and rollback plan.

No step authorizes live trading merely because its code or unit tests pass. Live enablement requires explicit operator approval after end-to-end operational acceptance.

## 11. Current implementation gap


**Warmup configuration reconciliation (2026-12-11):** the checked-in YAML now
sets `medallion.warmup.enabled: false` and retains four candidate MTF policies
without activating the owner scheduler. Their empirical Silver coverage review
and explicit threshold approval remain pending. The warmup evaluator switch gates only warmup evaluation/checkpointing. MTF
Gold, VRP Gold, decision-context publication and Gold-coverage cycles remain
independent. HAR-RV Gold requires a separate realized-volatility policy, which
is not configured. The paper-loop decision-context cache warmup is consumer-side
and independent. No realized-volatility warmup
policy is configured. A warmup READY result does not authorize a strategy,
decision or order. Environment and `.env` overrides must not enable warmup
before approval.

Historical implementation snapshot (2026-12-05, `feat/md03-evidence-calibration`; current branch reconciliation 2026-12-11, `chore/legacy-analytics-retirement-20261210` at `d19f71d9421ccc52778dc1cf1fc8b4008bf8b691`): `decision_event_transport.py` provides immutable normalized envelopes, session-scoped sequence identity, a bounded publisher queue, authenticated loopback TCP transport, sequence-continuity checks and explicit fault latching. `kite_stream` publishes normalized KiteTicker events from its callback through the background publisher. When enabled, `scripts/run_paper_loop.py` starts the authenticated receiver; its socket callback enqueues into a bounded `DecisionEventInbox`, while the paper-loop thread drains ordered batches and incrementally updates per-instrument latest-event hot state. Each batch wakes `DecisionLoop` without waiting for a new Gold context publication or the supervisory context-poll timeout. The context-only loop audits event batch sequence/freshness and hot-state cardinality, requires a fresh valid spot tick for the configured underlying from that hot state, then applies the existing receipt-confirmed Gold context and eligibility policy. This is event-triggered context evaluation, not direct tick-derived strategy/feature evaluation: tick hot state is not yet used to calculate Gold features, strategy signals or position marks. Queue overflow, authentication failure, disconnect, framing failure, sequence discontinuity or hot-state-capacity exhaustion latch a fault and fail the paper runtime closed. The inbox independently enforces one session identity and contiguous sequence starting at 1, so a session rollover, duplicate or gap is rejected even if it bypasses the receiver's continuity guard. The inbox has no in-place reset API: recovery is a controlled process restart, not an automatic reconnect or continuation from an unverified sequence.

**Operator recovery/resynchronization contract:** on any event transport fault, stop both `run_paper_loop.py` and `kite_stream.py`; preserve the independent capture journal and fault logs; do not reconnect a new publisher session to the old receiver. Start a fresh paper-loop process first, then start a fresh `kite_stream` process. The new publisher run creates a new session whose first event must be sequence 1. The new inbox starts empty and remains unready until a fresh valid spot event for the configured underlying arrives; the existing DecisionLoop spot-state gate then decides whether that state is fresh enough. Confirm the startup log's recovery contract, receiver connectivity, inbox diagnostics (`session_id`, `last_enqueued_sequence`, `last_sequence`, queue depth and fault), and a successful fresh-spot decision-cycle audit before considering the feed resynchronized. Do not manually clear faults, reuse an old session ID, skip sequence numbers, or restore hot state from an arbitrary latest-row lookup. The durable capture journal is the independent record for later investigation/replay; this runtime recovery path does not replay missed ticks into the hot state.

The runner remains paper-only, KiteBroker is a non-executing placeholder, the native controlled-execution gateway returns a placeholder order ID rather than calling Kite, and MD-03 keeps decision eligibility false and live execution disabled. Enable both processes with `DECISION_EVENT_TRANSPORT__ENABLED=true` and the same `DECISION_EVENT_TRANSPORT__TOKEN` (43 URL-safe characters); the default listener is `127.0.0.1:8767`. Start the paper runner before `kite_stream`; transport is disabled by default and not required for replay. Target-Windows QA, representative multi-process soak, measured end-to-end latency and automated durable replay-based hot-state reconstruction remain incomplete. Existing P4 completion envelopes and authorization/readiness records are governance evidence; they are not proof of production broker integration.

The current implementation integrates event-triggered context evaluation, an explicit operator-controlled restart/resynchronization contract and a bounded live spot hot-state readiness gate. It does not yet implement direct tick-derived strategy features, option-leg mark updates, automated durable replay-based hot-state reconstruction or measured latency; those remain unfinished portions of the event-driven hot path. The standalone option-chain cohort assembler is also not yet integrated into owner publication or multi-expiry monitoring.

These gaps must be closed by code and operational evidence. Do not represent a design record, admission envelope, unit test or placeholder as broker integration or live trading capability.

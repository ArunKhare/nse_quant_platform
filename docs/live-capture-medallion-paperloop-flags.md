# Live Capture, Medallion, and PaperLoop Flags

**Configuration reviewed:** `C:\Projects\nse_quant_platform\config\settings.yaml`  
**Review date:** 2026-12-18 (Asia/Kolkata)  
**Scope:** Operational switches that affect Kite capture, Medallion ingestion/analytics, decision context, and PaperLoop. This is not a list of every tuning parameter in the application.

> Values below describe the checked-in local settings snapshot at review time. Environment variables can override YAML. Confirm the effective settings and process command line before changing a running deployment. Most configuration changes require a process restart; CLI options only apply when starting that process.

## Current operating posture

The configuration enables the Medallion capture and analytics pipeline and NIFTY native option surface. It keeps freshness in observation mode, the warmup evaluator off, direct tick-to-PaperLoop transport off, both Quack endpoints off, relay retention off, and live execution off. Safety is `dry_run: true`, `paper_trading: true`, `trading_enabled: false`; Medallion execution mode is `paper`.

A live `kite_stream --capture-only` session writes a journal while it is running. The owner waits for a finalized, audited session before importing it; an open session is expected to show as waiting and is not yet ingested. Do not treat the capture process being connected as proof that Silver/Gold/PaperLoop are ready.

## A. Capture and historical acquisition

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `kite_stream --capture-only` | Used for the current capture workflow | Writes the live feed to a Medallion Bronze capture journal without opening the transitional operational market-data store. Use for controlled journal-first capture. | Start a new capture process with this option. It cannot be added to a running process. | Confirm `medallion.enabled` and `medallion.bronze.enabled`; confirm stream connectivity, rising submitted/durable counts, bounded pending count, no rejects, and journal updates. After close, confirm `session_final`, final audit success, owner discovery, receipt creation, and Bronze/Silver ingestion. |
| `--warmup-from` + `--warmup-to` on `kite_stream` | Not part of the current running process unless present at its start | Fetches historical underlying candles over an explicit range and captures them into the journal. Both endpoints are required. It is a candle backfill, not historical option quotes/depth. | Supply both when starting a separate planned capture/backfill. The running stream cannot acquire these options retroactively. | Check Kite token access, requested date range, rate limits, gaps/duplicates, instrument token and timezone handling. After owner ingestion, reconcile expected candle counts and Silver coverage. |
| `--daily-warmup-from` + `--daily-warmup-to` on `kite_stream` | Not part of the current running process unless present at its start | Explicit daily underlying candle range. Both endpoints are required. If the 1-minute warmup is requested and daily range is omitted, code derives a daily range of roughly 900 days ending at the 1-minute end date; prefer specifying it explicitly. | Use for a planned daily-history backfill when HAR-RV/regime consumers need long history. | Verify provider availability, daily bar count and date coverage, missing sessions, corporate/index calendar expectations, and downstream Silver/HAR-RV readiness. |
| `market_data.historical.enabled` | `false` | Opt-in control for the separate historical acquisition/backfill path. It is distinct from Kite stream CLI warmup ranges. | Enable only for a scheduled, bounded backfill run outside the live stream. | Validate workload bounds, request admission/rate limits, retry behavior, partition sizing, output reconciliation, and that backfill resource limits do not starve live ingestion. |
| `market_data.acquisition.max_in_flight_requests` | `1` | Shared acquisition concurrency cap; serial by default. Raise only if measured backfill throughput needs it. | Increase for an isolated backfill after rate-limit and resource tests. | Confirm provider throttling, retry amplification, DB contention, and live capture latency under the proposed concurrency. |

**Candle warmup distinction:** Kite warmup retrieves underlying candle history. It does not reconstruct historical option quote/depth snapshots. It can fill underlying candle gaps where the provider has data; it cannot fill missing option-chain observations.

## B. Medallion ingestion and analytics

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `medallion.enabled` | `true` | Master switch for the unified Medallion path. | Keep enabled for journal-first processing. | Confirm data root, DuckDB health/backup, and that the intended owner process uses this config. |
| `medallion.bronze.enabled` | `true` | Durable immutable source/capture ingestion. | Needed for capture-only and downstream stages. | Confirm journal finalization, audit, receipt idempotency, and source lineage on representative sessions. |
| `medallion.silver.enabled` | `true` | Validates and normalizes Bronze records into canonical Silver data. | Keep enabled for the current ingest pipeline. | Confirm representative Bronze-to-Silver row counts, schema/lineage, duplicate/conflict handling, and stage failures are observable. |
| `medallion.gold.enabled` | `true` | Builds derived analytics families used by context and decisions. | Keep enabled for observation and readiness assessment. | For each family, validate definitions/version, input coverage, publication completeness, freshness, and independent expected-value/replay checks. |
| `medallion.publication.enabled` | `true` | Publishes evidence bundles/context subject to completeness policy. | Keep enabled for monitored context production. | Verify bundles are complete, linked to receipts and policy versions, and incomplete evidence is refused. |
| `medallion.admission.enabled` | `true` | Applies admission controls; explicit acceptance required and point-in-time decision use is rejected by this policy. | Keep enabled. | Validate acceptance workflow and rejection behavior with representative accepted/rejected cases. |
| `medallion.governance.enabled` | `true` | Enables governance/retention and final audit/exact replay requirements. | Keep enabled. | Validate final-audit and exact-replay evidence and retention behavior before relying on records for decisions. |
| `medallion.ingestion.segment_prepare_workers` | `6` | Parallel preparation of journal segments; does not equal the number of concurrent DuckDB writers or decision processes. | Tune only after timing segment preparation separately from validation and serialized Silver writes. | Benchmark representative sessions; observe CPU, memory, disk, queue growth, and end-to-end latency. Increasing it may not help if Silver write/DB is the bottleneck. |
| `medallion.resources.live.*` and `resources.machine_budget_limit` | Live budget `14GB`; market data `2GB`; Medallion `12GB`; machine budget `30GB` | Resource caps for live services. | Raise only when measured memory pressure is the limiting factor and the machine has headroom. | Measure aggregate process working sets, DuckDB RSS/temp usage, paging, and concurrent stream/owner load. Keep aggregate allocations within physical memory and OS headroom. |

## C. Native option surface and analytics warmup

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `medallion.native_surface.enabled` | `true` | Captures/ingests the native option surface for configured underlyings. | Currently enabled for NIFTY only. | Confirm valid Kite authorization, complete snapshot cohorts, timestamps/session clock, forward quote freshness, rate-freeze controls, and audited Bronze/Silver artifacts. Current logs have shown missing native option-chain artifacts; that must be resolved before treating the family as decision-ready. |
| `medallion.native_surface.underlyings` | `[NIFTY]` | Limits native surface scope. | Add another underlying only after NIFTY path is stable and the new instrument is separately accepted. | Verify tokens/contract mapping, liquidity/coverage, expiry handling, provider behavior, and per-underlying QA. |
| `medallion.warmup.enabled` | `false` | Enables the owner’s periodic readiness evaluation against the configured MTF/HAR-RV policies. It evaluates stored Silver coverage; it does not itself fetch history. Gold scheduling may run while this evaluator is off. | After deliberate backfill/live capture and review of empirical Silver coverage; enable as an observation/readiness feature before using it as a decision gate. | Review policy version and thresholds; compare calculated readiness with independent coverage queries; validate gaps, freshness, session calendar and HAR-RV initialization. Current policy requires 60 1m observations/1h, 16 15m/1h, 61 60m/1h, 16 4h/15d, and 274 daily HAR-RV observations/~20M seconds. |
| MTF/HAR-RV policy thresholds under `medallion.warmup.policies` | Configured, evaluator off | Defines minimum observations/windows/age/gaps for readiness. | Change only through reviewed, versioned policy updates; do not loosen merely to get green status. | Empirical coverage study, known-good and known-bad fixtures, and sign-off that each threshold is economically and operationally justified. |

## D. Decision context and low-latency event transport

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `medallion.decision_context_freshness.enabled` | `true` | Records family-level market age, knowledge age, and publication lag checks. | Keep enabled for measurement. | Validate the audit records against source timestamps and expected session behavior. |
| `medallion.decision_context_freshness.mode` | `observe` | `observe` records stale/missing states without blocking publication; `enforce` rejects publication when configured freshness rules fail. | Move to `enforce` only after reviewing sustained owner-produced evidence over representative market sessions and out-of-hours periods. | Resolve false positives/negatives; verify all six families (`spot_features`, `multi_timeframe`, `har_rv`, `vrp`, `institutional_regime`, `option_chain`) and timeframe/session age rules. Demonstrate enforcement blocks deliberately stale/missing evidence and passes valid evidence. |
| `decision_event_transport.enabled` | `false` | Authenticated loopback transport for live tick/decision events from Kite stream to PaperLoop, separate from receipt-confirmed Medallion context. | Enable only for controlled paper-mode integration when both processes are configured consistently and PaperLoop is ready. | Configure the same strong URL-safe token in both processes via `DECISION_EVENT_TRANSPORT__TOKEN`; retain loopback binding; verify sender/receiver startup, auth rejection, queue bounds, sequence continuity, freshness, reconnect behavior, no event loss, and safe refusal on gaps. Start PaperLoop before stream. |
| `decision_event_transport.host` / `port` / `max_queue_size` | `127.0.0.1` / `8767` / `8192` | Transport binding and queue bound. | Keep loopback; change only for a measured integration need. | Confirm port availability, loopback-only exposure, queue saturation behavior, and event latency under realistic rate. |
| Evidence family roles under `medallion.evidence_policy` | VRP and institutional regime hard gates; spot/MTF confirmation; HAR-RV and option chain observation | Governs how evidence families affect decisions. | Change only with strategy/risk review and policy versioning. | Validate each family’s evidence contract and refusal behavior. Current blocking reports have included missing Gold families and invalid/missing option-chain artifacts; VRP may refuse without exact IV30/HAR-RV pins. |

## E. Optional query services and retention

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `quack.enabled` | `false` | Optional authenticated query service associated with the legacy/operational path. | Only if a consumer needs it and the endpoint is accepted for the deployment. | Set `QUACK__TOKEN`; validate authentication, loopback/network exposure, memory/thread limits, freshness behavior, and concurrent load. |
| `native_surface_quack.enabled` | `false` | Separate query endpoint owned by the Medallion writer for native surface data. | Only when a concrete consumer needs native-surface querying. | Set `NATIVE_SURFACE_QUACK__TOKEN`; validate auth, binding, query correctness against audited data, stale data refusal, resource isolation, and endpoint lifecycle. |
| `medallion.decision_context_relay_retention.enabled` | `false` | Enables pruning of old hot relay events under configured retention. | After archive/backup and restore have been exercised. | Prove archive integrity, backup schedule, recovery procedure, retention boundary correctness, and that unacknowledged events/inbox/audit records remain protected. |

## F. PaperLoop, safety, and expansion

| Flag / setting | Current | Purpose and when to use | Enable when | Pending validation before enabling |
|---|---|---|---|---|
| `safety.dry_run` | `true` | Dry-run safety posture. | Keep for development and initial validation. | Validate dry-run logs and ensure no order submission path is reachable. |
| `safety.paper_trading` | `true` | Selects paper trading behavior. | Use for controlled end-to-end decision testing. | Validate simulated fills, position state, risk checks, restart recovery, and audit linkage. |
| `safety.trading_enabled` | `false` | Global trading switch. The current PaperLoop explicitly blocks if this is true; live trading is blocked in this application version. | Do not enable in this build. | Requires a separate approved live execution release, broker/order-path acceptance, kill-switch and risk validation, and explicit authorization. |
| `medallion.execution.mode` | `paper` | Medallion execution posture. | Keep `paper` while validating signal/context lifecycle. | Verify end-to-end paper decisions, refusal paths and reconciliation. |
| `medallion.execution.live_enabled` | `false` | Live execution gate; settings validation rejects live posture in this version. | Not eligible for enablement in this version. | Requires code/version support plus independent execution/risk approval; test order controls and kill switch in a broker sandbox before any live authorization. |
| `medallion.execution.require_explicit_user_authorization` | `true` | Requires explicit authorization for live posture. | Keep true. | Verify authorization is auditable and cannot be bypassed by config alone. |
| `medallion.execution.kill_switch_enforced` | `true` | Requires kill-switch enforcement. | Keep true. | Demonstrate kill-switch stops new orders and handles outstanding orders/positions safely in a controlled environment. |
| `medallion.expansion.enabled` | `true`; `underlyings: [NIFTY]` | Enables the controlled universe expansion framework while actual surface scope remains NIFTY. | Add underlyings only after per-underlying data QA. | Validate mapping, session calendar, capture completeness, risk thresholds, Gold coverage, and decision context for each underlying. |
| `stocks_enabled` | `true` | Permits stock data expansion; does not enable stock-option strategy execution. | Enable for stock-data ingestion only after source mapping QA. | Validate instrument master, symbols/corporate actions, coverage, resource impact, and Silver/Gold semantics. |
| `stock_options_enabled` | `false` | Stock-option expansion. | After a separately approved stock-option data and strategy rollout. | Validate contract discovery/mapping, expiries, liquidity, native surface completeness, risk and strategy behavior. |
| `spreads_enabled` / `multi_leg_strategies_enabled` | Both `false` | Enables spread or multi-leg strategy scope. | Only after single-leg paper lifecycle and leg-level execution/risk controls are validated. | Validate atomicity/partial fills, leg synchronization, assignment/expiry, aggregate Greeks/margin, recovery, and audit/reconciliation. |

## Suggested activation sequence

1. **Capture:** Keep `--capture-only`; verify live journal progress and close the session cleanly. Do not expect the owner to ingest an open session.
2. **Ingest:** After finalization, require final audit success and confirm owner discovery, receipts, Bronze rows, and Silver normalization. Investigate repeated failed audits or repeated re-verification before scaling workloads.
3. **Backfill:** If candle gaps remain, run a bounded historical candle capture with explicit 1m/daily ranges; ingest and reconcile it separately. Do not expect it to backfill historical option quotes.
4. **Readiness:** Review Silver coverage against versioned MTF/HAR-RV policies, then enable `medallion.warmup.enabled` for readiness observation.
5. **Context quality:** Resolve missing/invalid Gold families and native option-chain artifacts. Review freshness audit evidence while mode is `observe`; enforce only after passing stale/missing and valid-data checks.
6. **Paper integration:** Validate PaperLoop with receipt-confirmed context. Enable direct decision-event transport only as a separate controlled paper experiment with matching token, sequence/freshness checks, and queue/reconnect validation.
7. **Expansion and live execution:** Add symbols/strategies one at a time after data and risk validation. Live execution is not available in the current version/configuration; keep it disabled.

## References in the repository

- [`config/settings.yaml`](C:/Projects/nse_quant_platform/config/settings.yaml)
- [`kite_stream.py`](C:/Projects/nse_quant_platform/src/nse_quant/market_data/kite_stream.py)
- [`run_paper_loop.py`](C:/Projects/nse_quant_platform/scripts/run_paper_loop.py)
- [`medallion_capture_consumer.py`](C:/Projects/nse_quant_platform/src/nse_quant/data_platform/medallion_capture_consumer.py)
- [`settings.py`](C:/Projects/nse_quant_platform/src/nse_quant/core/settings.py)

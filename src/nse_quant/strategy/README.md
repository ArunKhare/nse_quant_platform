# SCAFFOLD `fast_decision_engine`

Wiring It Into Your Loop
1. Background thread (every 60s): Read the latest Medallion decision_context bundle and call engine.update_permission(PermissionEnvelope(...)).
2. Hot loop (on decision_event_transport batch): Convert your in-memory hot state to HotQuotes and call decision = engine.evaluate(...).
3. Execution: If decision.action == "ENTER" or "EXIT", translate decision.legs into a TradeProposal and call PaperBroker.submit(proposal), while pushing decision onto a background queue for DuckDB audit persistence.

All default thresholds in FastIronCondorConfig match your current iron_condor_monitor profile in settings.yaml (wing_distance_points: 200, min_credit: 20, short_delta: 0.10–0.15, profit_target_pct: 50, stop_loss_credit_multiple: 2.0, time_stop_days: 21, max_spread_pct: 0.05, min_oi: 50000, min_volume: 500).


---------------------------------

### Fast Decision-Making Model (Two-Speed Architecture)To make live or paper trading decisions in milliseconds instead of waiting on DuckDB scans or Medallion batch cycles, split your decision engine into a *Slow Context* (pre-computed) and a *Fast Hot Path* (pure in-memory).



| Layer | Cadence | Inputs | Output |
| :--- | :--- | :--- | :--- |
| **Slow Path (Permission Envelope)** | Every 1–15 min (background) | Medallion Gold / DuckDB (`institutional_regime`, `har_rv`, `vrp`, `spot_features`, `multi_timeframe`) | One tiny immutable JSON/dict cached in memory or Redis: `trading_allowed`, `regime`, `min_vrp_passed`, `size_multiplier`, `max_lots` |
| **Fast Path (Execution Engine)** | Every tick / 1–5s (in-memory) | Live WebSocket hot state (`decision_event_transport` on port `8767`) + Permission Envelope | Instant `HOLD`, `ENTER`, or `EXIT` decision with zero DuckDB reads |
| **Async Audit / Persistence** | Background thread/queue | Decision payloads, fills, MTM marks | Non-blocking writes to `decisions` and `paper_orders` stores |



## Fast-Path Decision Logic (Sub-50ms)

Run these checks in strict short-circuit order so 95% of ticks exit in microseconds:

1. **Safety & Freshness Gate ($O(1)$)**
   - **Checks:** Kill switch is inactive, current time is within NSE regular session hours, and `now - spot_tick.received_at <= stale_seconds`.
   - **Action:** If any check fails $\rightarrow$ `BLOCK`.

2. **Open-Position Exit Check (Priority Over Entries)**
   - **Mark-to-Market:** Mark open legs directly from the in-memory quote dictionary (`mid = (bid + ask) / 2` or `ltp`).
   - **Exit Triggers:** Trigger an immediate exit if any condition is met:
     - `unrealized_pnl >= profit_target_pct * max_credit` (**50%**)
     - `unrealized_pnl <= -stop_loss_credit_multiple * max_credit` (**2.0×**)
     - `dte <= time_stop_days` (**21 days**) or `kill_switch_active`

3. **Slow-Path Permission Gate ($O(1)$)**
   - **Checks:** Verify the cached Permission Envelope meets all criteria:
     - `len(open_positions) < max_open_positions`
     - `regime in allowed_regimes`
     - `vrp_gate_passed is True`
     - `envelope_age <= max_age`
   - **Action:** If any check fails $\rightarrow$ `NO_TRADE`.

4. **Fast Entry Construction & Microstructure Check**
   - **Strike Selection:** Pick short and long strikes from the in-memory chain matching `short_delta` (**0.10–0.15**) and `wing_distance_points` (**200**).
   - **Liquidity Verification:** Confirm all 4 legs satisfy:
     - `spread_pct <= max_spread_pct`
     - `oi >= min_oi`
     - `volume >= min_volume`
     - `net_credit >= min_credit`
   - **Action:** If all pass $\rightarrow$ submit to `PaperBroker` (or live broker) and enqueue the audit record asynchronously.

# `decision_event_transport`

`decision_event_transport` is the backbone of the **Fast Path** in the Two-Speed Architecture: it streams live ticks directly from `kite_stream` to `run_paper_loop` over local loopback, completely bypassing DuckDB, Bronze journals, and `run_owner` batch cycles.

## Parameter-by-Parameter Impact

| Setting | Role in Two-Speed Architecture | Practical Impact |
| :--- | :--- | :--- |
| `enabled: true` | Activates the direct tick-to-runtime hot path | Decouples `FastDecisionEngine` from DuckDB; exits and entries react in milliseconds even if `run_owner` is mid-checkpoint or normalizing Silver |
| `host: 127.0.0.1` / `port: 8767` | Local loopback IPC endpoint | Sub-millisecond transport latency with no network overhead; stays isolated from `quack` (`8765`) and `native_surface_quack` (`8766`) |
| `max_queue_size: 8192` | In-memory burst buffer between producer and consumer | Absorbs market-open / volatility tick spikes (at ~100–200 ticks/sec, holds ~40–80s of burst traffic) without blocking `kite_stream` |

## Three Operational Watchouts

1. **Shared Token Required:** Both `kite_stream` and `run_paper_loop` must share the exact same 43-character URL-safe `DECISION_EVENT_TRANSPORT__TOKEN` in `.env`. If they mismatch, the transport rejects frames and the Fast Path starves.
2. **Queue Lag vs. Freshness:** A large `8192` queue prevents drops, but if the consumer ever falls behind, draining old ticks can introduce lag. In `FastDecisionEngine`, either coalesce queued ticks by `instrument_token` (keep latest only) or rely on the `spot_age <= stale_seconds` gate to ignore stale frames.
3. **No Impact on Slow Path:** `decision_event_transport` only feeds live quotes (`LTP`, `bid`, `ask`, `OI`, `volume`). Your Slow Path (`PermissionEnvelope`: regime, HAR-RV, VRP) still comes from Medallion Gold, so `run_owner` and `decision_event_transport` complement each other without contending for the same locks.

`Linked docs`
[Persistence Documentation](src/nse_quant/persistence/README.md)

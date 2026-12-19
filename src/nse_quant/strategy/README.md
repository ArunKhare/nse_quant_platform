# fast_decision_engine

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

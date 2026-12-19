# SCAFFOLD `async_audit_writer`

## Wiring It With `FastDecisionEngine`

### Initialization
```python
writer = AsyncOperationalWriter(queue_capacity=4096)

engine = FastDecisionEngine(
    kill_switch_active=lambda: kill_switch.is_active() or writer.failed,
    on_decision=lambda decision: writer.enqueue_decision(decisions_repo, run_id, decision),
)
```

### On `ENTER` / `EXIT`
```python
if decision.action == "ENTER":
    order = broker.submit(proposal)
    writer.enqueue_fill(lambda: persist_filled_order_and_open_positions(proposal, order))
```

### On Shutdown
```python
writer.close()
```

> **Important DuckDB Thread-Safety Rule:** Because DuckDB connections are not safe for concurrent writes from two threads, once `AsyncOperationalWriter` is active, all writes to `decisions_store` and `paper_orders_store` must go through `writer.enqueue(...)` rather than calling `decisions_store` directly from the hot loop.

---

## Architecture Comparison: Synchronous vs. Two-Speed

- **Live & Real-Time Paper Trading:** The **Two-Speed model** (`FastDecisionEngine` + `AsyncOperationalWriter`) is better because it keeps DuckDB I/O and Medallion batch stalls completely off the execution path.
- **Backtesting, Replay & Audit Verification:** The **Synchronous `DecisionLoop`** is better because every decision and fill is deterministically persisted before the cycle returns.

| Dimension | Synchronous `DecisionLoop` | Two-Speed (`FastDecisionEngine` + `AsyncOperationalWriter`) |
| :--- | :--- | :--- |
| **Decision Latency** | 100 ms – several seconds (depends on DuckDB queries & fsyncs) | < 1–5 ms (pure in-memory) |
| **Exit Protection** | Delayed if DB or WAL checkpoint stalls | Immediate stop-loss / profit-target / kill-switch reaction |
| **Audit & Durability** | Strict, synchronous, zero dropped events | Non-critical events can be dropped under backpressure; small crash window for queued writes |
| **Determinism / Replay** | Exact, easy to replay from DuckDB | Harder to replay bit-for-bit without capturing the exact hot-state stream |
| **Operational Complexity** | Low (single thread, simple control flow) | Medium (thread lifecycle, queue backpressure, `PermissionEnvelope` freshness) |
| **Best Use Case** | Replay, walk-forward backtests, governance validation | Live trading, real-time paper loop |

---

## Trade-offs Breakdown

### Synchronous `DecisionLoop`
- **Pros:**
  - Zero concurrency bugs.
  - Guaranteed write-before-return durability.
  - Full Stage 1 evidence/audit lineage on every cycle.
  - Already battle-tested in your codebase.
- **Cons:**
  - Any DuckDB lock, WAL checkpoint, or slow query directly blocks stop-loss/exit evaluation.
  - Unnecessary per-cycle DB reads when nothing has changed.

### Two-Speed (`FastDecisionEngine` + `AsyncOperationalWriter`)
- **Pros:**
  - Sub-5 ms tick-to-decision latency.
  - Completely insulated from Medallion Bronze/Silver ingestion spikes.
  - Scales cleanly if you expand from NIFTY to multiple underlyings or faster strategies.
- **Cons:**
  - Adds thread and queue management overhead.
  - If the process crashes hard (`SIGKILL` / power loss), queued-but-unflushed audit records are lost.
  - Requires strict discipline to ensure no other thread writes to `decisions` or `paper_orders` DuckDB connections.

---

## Production Recommendation (NIFTY Iron Condor Setup)

For your current **NIFTY Iron Condor** setup (trading **25–40 DTE** options on a **15-second** loop interval), microsecond HFT speed is unnecessary. The strongest production architecture is a **hybrid approach**:

- **Keep In-Memory & Async:** Run `FastDecisionEngine` for fast in-memory entry/exit evaluation and async MTM/`HOLD` logging.
- **Keep Fills Synchronous:** Persist actual fills and position opens/closes synchronously—they occur rarely (only a few times a week), so a **10–20 ms** commit cost is negligible and eliminates any risk of losing trade state on a crash.

`linked docs`
[strategy Documentation](src\nse_quant\strategy\README.md)
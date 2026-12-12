# Operations

## Daily startup

1. Confirm `.env` has valid Kite credentials.
2. Confirm `DRY_RUN=true`, `TRADING_ENABLED=false`, and `PAPER_TRADING=true`.
3. Run `uv run pytest`.
4. Run a bounded streaming validation.
5. Start the Dash console and paper decision loop.
6. Review risk state and kill switch before considering any future live mode.

## Shutdown

The loop closes WebSocket connections, flushes DuckDB batches, marks the run inactive, and writes
a final dashboard snapshot.

## Common checks

- No quote: inspect instrument token, subscription, and market hours.
- Stale quote: inspect WebSocket connectivity and `stale_seconds`.
- IV calculation failure: inspect LTP, spot, time to expiry, and option type.
- Risk rejection: inspect `decision_events`; rejections are valuable process data, not failures.

## Live decision-loop monitoring

Use these files for operational monitoring while the paper loop is running:

- `data/live_snapshot.json`: latest loop status, features, data quality, eligibility, positions, and orders.
- `logs/live_status.json`: latest candle-capture and loop-status heartbeat.
- `market_data/latest_stream.json`: WebSocket connection, tick count, and expiry coverage.

The `live_snapshot.json`, `live_status.json`, and `paper_loop_last_decision.json`
text interfaces use the shared JSON codec. These existing operational artifacts
retain stdlib `default=str` formatting (including datetime string representation)
and their current compact/pretty layouts for compatibility. Their payload schemas
and decision-eligibility semantics are unchanged.

Typed decision/position repositories and the intraday `FeatureStore` also use the
shared codec at their JSON persistence boundary. Their stored JSON continues to
use the legacy stdlib `default=str` representation; this migration does not alter
DuckDB table schemas, repository transaction behavior, feature columns, or
decision/eligibility semantics.

The legacy `DuckDBStore` JSON persistence boundary also routes reads and writes
through the shared codec. Writes retain stdlib `json.dumps` formatting and
`default=str` coercion, including datetime/Decimal compatibility; malformed
stored JSON continues to use the existing empty-object fallback. This is a
codec-boundary migration only and does not change DuckDB schemas or query behavior.

Do not query DuckDB directly while the scheduled paper loop holds the write lock.

### Redis process health (optional)

Redis heartbeats provide process-liveness telemetry for `kite_stream`,
`paper_loop` and `medallion_store_owner`. They do not establish market-data
quality, decision-context completeness, strategy eligibility or trading
readiness. If Redis is unavailable or `REDIS_URL` is not configured, use the
process logs and status files above; the capture and paper workflows do not
depend on Redis telemetry.

Set `REDIS_URL` in the environment of each process you want monitored. For a
local Redis server:

```powershell
$env:REDIS_URL = "redis://127.0.0.1:6379/0"
```

Inspect only processes that should be running in the current operating
topology. For an owner-only session:

```powershell
uv run python scripts/inspect/redis_process_health.py --expected-role medallion_store_owner
```

Add `--expected-role kite_stream` or `--expected-role paper_loop` only when
those processes are expected to be active. An expected role with no heartbeat
is `MISSING`; this is not a Redis connectivity failure. `NO_EXPECTATIONS`
means no expected roles were supplied.

A recently stopped process can remain visible until its heartbeat key expires.
A `STOPPED` record is terminal status for that run, not a live process; if a
new run for the same role is `HEALTHY`, recheck after the stopped record's
remaining TTL expires. Multiple records for one role can temporarily make the
aggregate role health `DEGRADED`.

The inspector's default heartbeat age bound is 45 seconds. If an owner is
configured with a slower refresh cadence, set `--max-age-seconds` to a bound
appropriate for that cadence. A Redis `HEALTHY` result confirms only that the
declared process heartbeats are fresh.

### Required healthy state

- `live_snapshot.json` and `live_status.json` timestamps continue updating.
- `market_data/latest_stream.json` reports `connected: true` and increasing ticks.
- `data_quality.is_usable` is `true`.
- `realized_vol` is either `null` when insufficient history exists or a positive computed value.
- `iv_rv_spread` is `null` whenever `realized_vol` is unavailable.
- Strategy rejection reasons identify the active policy gate, such as `IV regime not allowed: BEAR|HIGH`.

### Known safeguards

- Spot-feature history uses the stored `1m` candle interval.
- Synthetic flat close history is not used when live candle history is unavailable.
- A zero or missing realized-volatility estimate does not produce a misleading IV-RV spread.

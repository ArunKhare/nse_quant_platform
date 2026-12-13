# Data model

## DuckDB tables

### option_stream

Append-only normalized option-chain ticks and analytics.

| Column | Type | Notes |
|---|---|---|
| run_id | VARCHAR | Streaming/decision-loop run |
| ts | TIMESTAMPTZ | IST snapshot time |
| underlying | VARCHAR | NIFTY, BANKNIFTY |
| expiry | DATE | Contract expiry |
| strike | DOUBLE | Strike price |
| option_type | VARCHAR | CE or PE |
| tradingsymbol | VARCHAR | Kite symbol |
| instrument_token | BIGINT | Kite token |
| lot_size | INTEGER | From instrument master |
| spot | DOUBLE | Underlying spot |
| ltp | DOUBLE | Option last traded price |
| bid / ask | DOUBLE | Best quotes |
| volume / oi | BIGINT | Liquidity and positioning |
| iv / delta / gamma / vega / theta | DOUBLE | Analytics |
| quote_status | VARCHAR | ready, stale, missing, invalid |
| payload_json | JSON | Full normalized tick |

### Provider-only Bronze migration representation

Historical rows selected from `nse_quant.main.option_stream` are not copied as
the legacy mixed row. The provider-only importer selects the provider observation
and contract-context columns, preserves the retained `payload_json` text, and
excludes the analytics/status columns below.

The unified Bronze typed projection is registered as dataset contract version 1 and is
`bronze.option_stream_provider_observations`. It is a queryable projection of
the corresponding immutable `bronze.event_variants` event, not a replacement
for the event envelope or payload.

| Included column | Meaning |
|---|---|
| source_row_key | Stable hash of legacy run_id, snapshot ts and instrument_token |
| source / payload_hash / payload_format / schema_version | Bronze source identity, event payload hash, representation format and projection schema version |
| capture_event_id / envelope_hash | Generic Bronze event identity |
| run_id / snapshot_ts | Original capture run and snapshot boundary |
| received_at / received_at_basis / exchange_ts | Provider receipt time when present; otherwise the legacy snapshot timestamp is retained with an explicit fallback basis. An unzoned exchange time remains in the preserved payload only |
| underlying / expiry / strike / option_type | Contract identity |
| tradingsymbol / instrument_token / lot_size | Provider/instrument-master identity |
| spot / ltp / bid / ask / volume / oi | Retained market observations |
| provider_payload_json / provider_payload_hash | Exact decoded JSON text retained by the legacy source and its SHA-256 |
| first_batch_key / first_job_id / recorded_at | Unified Bronze ingestion lineage |

The importer excludes rows explicitly marked `quote_status='legacy_import'` or
with a `run_id` beginning `legacy:`; the dormant `LegacyOptionsImporter` uses those
markers for reconstructed historical imports. It deliberately excludes `iv`,
`delta`, `gamma`, `vega`, `theta` (analytics) and does not persist `quote_status`
(platform quality classification). It does not write Silver or Gold. The payload format identifies this as the earliest retained
normalized representation; it is not labelled as original wire bytes.

### decision_events

| Field | Purpose |
|---|---|
| event_id | Unique event ID |
| ts | IST timestamp |
| run_id | Loop run |
| event_type | feature_snapshot, signal, risk_rejection, order_request, fill, exit, review |
| strategy | Strategy name |
| symbol / expiry | Contract context |
| proposal_json | Full proposal |
| decision_json | Gate/risk/execution result |
| reason | Human-readable reason |

### paper_orders / paper_positions

Order state and open/closed position state, including entry thesis, planned exit, realized P&L,
and review fields.

## Event retention

Raw option_stream data can be exported to Parquet by date and compacted periodically. Decision
events are retained longer because they are the audit trail for process quality.

## v0.3.0 persistence model

The platform stores intraday data first. Daily aggregates are derived views.

### Core tables

- `option_stream`: normalized option quotes and Greeks per snapshot.
- `feature_snapshots`: timestamped intraday market features.
- `decisions`: feature snapshots, signals, no-proposal outcomes, dry-run skips, and kill-switch events.
- `gate_results`: individual pre-trade gate outcomes.
- `risk_decisions`: independent risk approval or rejection.
- `orders`: paper order lifecycle.
- `strategy_positions`: logical multi-leg strategy group.
- `positions`: one independent row per option leg.
- `exit_events`: every triggered exit reason and the selected highest-priority reason.
- `post_trade_reviews`: separated decision-quality and trade-outcome notes.

### Position granularity

An iron condor is one `strategy_positions` row and four independent `positions` rows.
Each leg retains its own instrument, side, quantity, entry, mark, P&L, status, and exit reason.

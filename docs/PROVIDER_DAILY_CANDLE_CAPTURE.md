# Provider daily candles — scheduled Bronze capture

## Purpose and ownership

The provider's native `day` interval is a required market-data lineage. It is
not a legacy-only interval and must be fetched from Kite REST. The capture job
writes provider-returned daily records to the durable Bronze journal using
`kite_historical_candle_json@1`, source `kite_rest_historical`, and origin
`historical_import`. It does not write the unified Medallion database.

The `medallion_capture_consumer` remains the sole writer of the unified owner.
For a sealed session containing the daily codec, it normalizes the records into
`silver.market_candles_1d`. Silver retains the provider payload, source
observation/revision identity, capture event and envelope pins, receipt time,
and audit job. Publication and decision eligibility remain false.

## Backfill

For both provider-native intervals, use the shared audited historical capture
CLI after Kite authentication is available and Medallion Bronze is enabled:

```powershell
python scripts/capture_historical_candles.py --symbol NIFTY --intervals 1m --from 2026-10-29 --to 2026-10-31
python scripts/capture_historical_candles.py --symbol NIFTY --intervals day --from 2023-10-18 --to 2026-12-08
```

Repeat `--symbol` for multiple instruments and pass `--intervals 1m,day`
to capture both intervals. Naive ISO bounds are interpreted as IST; explicit
offsets are converted to IST. Each symbol/interval receives its own sealed,
audited session. The compatibility commands `scripts/backfill_candles.py`
and `scripts/import_candle.py` now delegate to this path; they no longer
write `DuckDBStore` or legacy `spot_candles` tables.

Use the actual historical range required by the instrument. The dedicated daily
job below remains the scheduled rolling refresh; the shared historical CLI is
used for explicit 1m and daily backfills. Kite daily history is requested in bounded windows using
`market_data.kite.historical_day_chunk_days` (default 2,000 calendar days).
The date bounds are inclusive and windows do not overlap. A successful run
prints the durable capture session
ID and audit job ID. Keep the journal intact until the Medallion consumer has
consumed and reconciled it.

## Recurring daily refresh

Configure Windows Task Scheduler to run after the NSE cash-market close (for
example, 16:15 IST) on trading days:

```powershell
python scripts/capture_daily_candles.py --symbol NIFTY --lookback-days 10
```

The rolling overlap deliberately re-requests recent daily candles so provider
revisions can be preserved as new immutable Silver revisions. The default end
date is the current IST date; a same-day request is rejected before 16:00 IST
to avoid capturing an incomplete daily bar. The overlap is bounded to 2,000
calendar days. A no-data day returns `EMPTY` and creates no capture session.

Schedule the Medallion capture consumer independently and keep it running so
clean, sealed sessions are ingested. A `CLOSED` capture result confirms durable
Bronze journal closure only; it does not confirm Silver ingestion, coverage,
parity, publication, or decision eligibility. Verify the consumer's ingestion
receipt and `silver.market_candles_1d` row counts after the job.

## Operational safety

- Do not run before the daily bar is complete.
- Do not write directly to the unified Medallion DuckDB from this job.
- Do not synthesize daily bars from minute bars or WebSocket ticks.
- Do not infer missing volume or open interest; preserve the provider values.
- Retain all source sessions and revisions during the reconciliation period.
- This job does not authorize migration, legacy retirement, or live execution.


## Acquisition configuration provenance

The capture audit job's `config_hash` includes the effective historical request
interval, daily chunk limit and shared in-flight request ceiling. The fingerprint
contains configuration values only; Kite credentials and other secrets are
excluded. A change to these acquisition controls therefore produces a distinct
audit configuration identity for subsequent captures.

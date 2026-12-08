# Legacy spot candles Bronze

Audited preservation of the complete retained `main.spot_candles` base table.

## Contract

- Codec: `legacy-spot-candles-snapshot@1`
- Projection: `legacy-spot-candle-observation@1`
- Recording: `legacy-spot-candles-bronze-recording@1`
- Command: `migrate.legacy_spot_candles@1`
- Source: `legacy_spot_candles_table_snapshot`, `origin_kind=legacy_snapshot`

## Retained source

The exact ten-column source is retained: composite key `(instrument_token, interval, ts)`; nullable `symbol`; finite binary64 `open`, `high`, `low`, and `close`; nullable `volume BIGINT`; and nullable `oi BIGINT`.

No natural key is invented. `ts` remains the stored composite-key aware SQL instant, not availability or execution truth. OHLCV values remain retained finite binary64 values encoded exactly as hex, not market truth or economic-validity evidence. `volume` and `oi` remain nullable SQL integers, not interpreted market activity.

## Native path

`capture_spot_candles` captures the entire exact-schema base table in one source transaction, with SQL count/text preflight, independent cell guards, and a max-plus-one row bound. `preserve_spot_candles` performs two complete captures, verifies the reviewed snapshot pin, derives and bounds every projected record before append, and writes one event/artifact/batch through the actual native Bronze store and audit ledger.

The public reader verifies the original envelope, source/session scope, complete artifact, original batch, scoped job, and exact audit history. Current legacy SQL equality remains separate from retained native replay.

This package does not recover overwritten history or original provider bytes, interpret OHLCV, volume, or open interest, prove market truth, replay candle execution, assert availability or economic validity, publish research, or grant decision eligibility.


## Read-only reconciliation preflight

The retained SQL table may exceed the bounded whole-table snapshot codec. Before changing that codec or designing a chunked immutable artifact, compare the legacy rows with canonical provider-captured Silver candles. Run `scripts/migration/reconcile_legacy_spot_candles.py` against the actual legacy database and unified Medallion owner database.

The operator must explicitly map each legacy interval to a supported canonical interval. The preflight currently supports only the canonical `1m` dataset. Provider daily acquisition is implemented by `scripts/capture_daily_candles.py`; the first successful Bronze session is normalized by the Medallion consumer and initializes `silver.market_candles_1d`. Until that ingestion has completed and the daily table's actual schema and rows have been inspected, legacy `day` remains unresolved in this reconciliation preflight. Do not infer mappings for 5m/15m/30m/60m bars or aggregate them during reconciliation.

```powershell
# First run: discover exact retained interval labels; no mapping is inferred.
python scripts/migration/reconcile_legacy_spot_candles.py `
  --legacy-db data/nse_quant.duckdb `
  --medallion-db data/medallion/medallion.duckdb `
  --output reports/legacy-spot-candle-inventory.json

# Second run: map only labels confirmed by the inventory and source semantics.
python scripts/migration/reconcile_legacy_spot_candles.py `
  --legacy-db data/nse_quant.duckdb `
  --medallion-db data/medallion/medallion.duckdb `
  --interval-map 1m=1m `
  --interval-map day=1d `
  --output reports/legacy-spot-candle-reconciliation.json
```

The first run accepts no interval mapping and reports exact source labels. For the observed inventory, only `1m=1m` is currently reconcilable by this preflight. Run the daily capture and verify `silver.market_candles_1d` ingestion before extending the reconciliation contract for `day=1d`; it remains unresolved here. The legacy `5m`, `15m`, `30m`, and `60m` intervals are not mapped to canonical `1m`: they are different candle intervals and require a separately governed provider source or explicit derivation contract. Do not migrate those aggregates as provider observations. The reconciliation scopes canonical rows to the instrument tokens present in each legacy interval, so unrelated instruments in the unified Silver table do not count as target-only differences. The command opens both databases read-only, requires the exact legacy ten-column schema, checks the required canonical Silver columns, and compares the composite key `(instrument_token, interval mapping, timestamp)` plus symbol, OHLC, volume, and OI. Multiple canonical revisions for one market key are reported as ambiguous; no revision is selected as a winner. Intervals without explicit mappings remain unresolved and prevent an overall PASS.

A PASS establishes exact retained-row parity only for the explicitly mapped intervals and inspected database snapshots. It does not prove source availability semantics, recover overwritten history, validate economic market truth, authorize a migration, establish rollback acceptance, authorize writer cutover, or permit legacy retirement. The command performs no database writes. Preserve source and owner stores until separate migration, parity, backup/restore, rollback, and consumer-acceptance gates are approved.

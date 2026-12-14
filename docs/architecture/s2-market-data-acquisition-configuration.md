# S2 Market-Data Acquisition Configuration

Canonical candle acquisition intervals are configured under `market_data.kite.candle_intervals`, because the mapping translates canonical intervals into Kite-native interval identifiers.

The required canonical inputs are exactly:
- `1m` → Kite `minute`
- `day` → Kite `day`

Do not place this mapping directly under `market_data`. The typed configuration model owns it on `KiteAcquisitionSettings` and validates that the configured set is exactly `1m` and `day`. Higher intraday intervals are derived downstream and are not provider acquisition intervals.

Acquisition horizon and completeness remain distinct controls:
- `analytics.capture_horizon_days` controls how far acquisition searches for option expiries.
- `analytics.expiries_per_snapshot` is the minimum complete-expiry requirement.

Both `config/settings.yaml` and `config/settings.test.yaml` must preserve this nesting and the distinction between acquisition horizon and completeness.

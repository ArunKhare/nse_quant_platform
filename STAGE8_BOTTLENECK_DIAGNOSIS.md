# Stage 8 & Gold Context Bottleneck Diagnosis

Based on `medallion.duckdb`, `rbi_session_freeze_store.py`, and `medallion_capture_consumer.py`:

## 1. Why `silver.rbi_session_rate_freezes` Has 0 Rows

1. **10-Day RBI Auction Freshness Window (`rbi_session_freeze_store.py`):**
   - `_validate()` enforces `(freeze_clock.date() - auction_date).days <= 10`.
   - Your latest assessment in `silver.reference_data_assessments` was recorded on `2026-12-12`. By `2026-12-23`, `(2026-12-23 - auction_date).days > 10`, causing `_validate()` to raise `RBI_SESSION_FREEZE_SOURCE_NOT_AVAILABLE_AT_FREEZE`.
   - **Action:** Trigger RBI 91-day T-bill reference ingestion for the latest auction notice so `rbi_reference_pipeline.acquire_and_normalize_rbi_reference()` produces a `NORMALIZED` status with `auction_date` within 10 calendar days.
2. **Active NSE Trading Session Gate (`medallion_capture_consumer.py`):**
   - Both `_run_native_surface_inputs_once()` and `run_forever()` require `session.contains(now_local)` during governed IST market hours (`09:15–15:30 IST`), `last_reference_outcome["status"] == "NORMALIZED"`, and an active `KiteMatchedFuturesForwardProvider`.

## 2. Why `silver.s2_surface_variants` & `gold.decision_context_bundles` Have 0 Rows

1. **Stage 8 Dependency Chain:**
   - `_run_native_surface_recording_cycle()` exits early with `WAITING_FOR_SESSION_RATE_FREEZE` until `silver.rbi_session_rate_freezes` has a row for `(underlying, session_day)`.
   - Without S2 surface rows, `institutional_regime` fails with `native_surface_history_unavailable` and `vrp` blocks on `VRP_EXACT_IV30_OR_CALIBRATED_HAR_RV_PIN_UNAVAILABLE`.
2. **Upstream 1m/1d Candle Coverage:**
   - `spot_features`, `multi_timeframe`, and `har_rv` schedules show `INCOMPLETE_SOURCE_COVERAGE` (`last_seen_candle_ts = 2026-12-18 15:28:00+05:30`—missing the final `15:29:00` bar of the session). Backfilling missing 1m/1d historical bars for `NIFTY` (`256265`) will unblock those three Gold families.

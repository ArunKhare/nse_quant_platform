# Historical Market Observation Acquisition Architecture

**Status:** Tranche 1 architecture inventory and proposal; review required before implementation  
**Assessment date:** 2026-12-12  
**Repository baseline:** `3049298f7a7934d0b396db5af004cdf33f5a78a4`  
**Branch:** `chore/legacy-analytics-retirement-20261210`  
**Scope:** Documentation and architecture assessment only. No runtime behavior, schemas, configuration, migrations, or tests are changed by this document.

## 1. Executive decision

The existing `historical_acquisition.py` is a useful bounded candle-backfill implementation, but it is not yet a provider-neutral historical observation platform. It schedules candle partitions through a provider registry, writes non-empty responses through the existing historical candle capture journal, and checkpoints completed partitions. Its actual Bronze codec and Silver normalizer are Kite-specific, and its recovery path trusts the checkpoint rather than reconciling sealed journal receipts before making another provider request.

The recommended direction is to retain the existing provider registry, append-only Bronze event store, capture journals, audit ledger, sealed-session verification, Medallion owner, family-specific normalizers, and exact-pinned replay mechanisms. Evolve these through typed observation-family contracts and family-specific acquisition adapters. Do not create another database, writer, analytics plane, or generic universal payload schema.

This proposal is deliberately not an implementation authorization. The canonical contract, family ownership and live-capacity policy must be reviewed before Tranche 2.

## 2. Evidence and current-state findings

### 2.1 Historical candle acquisition

Inspected:
- `src/nse_quant/data_platform/historical_acquisition.py`
- `scripts/acquire_historical_candles.py`
- `src/nse_quant/data_platform/historical_candle_capture.py`
- `src/nse_quant/market_data/provider_registry.py`
- `src/nse_quant/market_data/kite_provider.py`
- `src/nse_quant/market_data/acquisition.py`
- `config/settings.yaml`

Confirmed behavior:
- The acquisition unit is `HistoricalPartition(provider_id, symbol, instrument_token, interval, start, end)`; the partition identity is a deterministic SHA-256 over those fields.
- Ranges are partitioned into non-overlapping half-open intervals. The candle adapter requests through `end - 1 microsecond`.
- Current accepted candle intervals are `1m` and `day`; higher timeframes are not provider historical inputs in this workflow.
- Historical work uses a dedicated `ThreadPoolExecutor`, with configured worker count and an in-flight future cap of `min(max_in_flight_segments, queue_capacity)`.
- Retry count, partition size, maximum candles per segment, Kite request pacing and provider request concurrency are configured under `market_data.historical`, `market_data.kite` and `market_data.acquisition`.
- Each non-empty partition is written through `ProviderCandleCaptureSession` to a journal under the configured Bronze journal root. The session records an audit job and seals the capture; the worker does not open the Medallion DuckDB database.
- Empty responses are recorded as `EMPTY` in the checkpoint, without a sealed capture session.
- The returned `gap_count` is `None`; this is not a completeness result.
- Provider identity, symbol, instrument token, interval, aware timestamp, partition bounds and duplicate timestamps are validated before journaling.

Confirmed limitations:
- The worker explicitly rejects non-Kite provider IDs at the Bronze capture boundary (`HISTORICAL_PROVIDER_BRONZE_CONTRACT_UNSUPPORTED`). Registry selection is therefore more provider-neutral than persistence.
- The CLI constructs and registers only `KiteMarketDataProvider`; its `--provider` argument does not itself install or discover another adapter.
- The checkpoint is updated after a worker returns. On restart, pending work is determined from checkpoint entries only. There is no observed pre-request scan that reconciles a successfully sealed journal whose checkpoint update was lost. This is the required crash window.
- Journal session IDs include a deterministic partition identity and retry ordinal, but a retry is not a substitute for sealed-journal discovery and reconciliation.
- The current model is candle-specific; it does not model option quote, option-chain, IV, VIX, captured-RV or reference observations.
- The current code does not establish expected timestamps or family-specific completeness. A returned row count is not coverage proof.

### 2.2 Provider registry and request controls

The existing `provider_registry.py` defines:
- `ProviderCapability(asset_classes, datasets, acquisition_modes, intervals)`
- `ProviderRequest`
- `ProviderPayload(source_record_id, payload, source_available_at, received_at)`
- `MarketDataProviderAdapter`, `HistoricalCandleProvider`, `HistoricalOptionChainProvider`, `LiveOptionChainProvider`, and `ReferenceDataProvider`
- An explicit process-local `MarketDataProviderRegistry` and explicit provider selection.

Unsupported and unknown capabilities raise errors; registration order does not select a source. The current capability shape does not yet declare retention windows, field-level availability, quote-side support, pagination limits, rate limits, concurrency scopes, timestamp semantics, revisions, or expected coverage semantics.

`ProviderRequestLimiter` and `KiteHistoricalRequestPacer` are process-wide synchronous request controls. The limiter bounds in-flight provider request/response operations in one process; it does not implement retries, timeouts, rate limits or streaming lifecycle policy. The Kite historical pacer serializes historical request starts. Neither is a cross-process live-capacity reservation or priority scheduler.

### 2.3 Existing observation and persistence contracts

| Family / path | Verified implementation | Current boundary / limitation |
|---|---|---|
| Underlying OHLCV | Kite historical candles; `ProviderCandleCaptureSession`; historical 1m and daily source formats; Medallion candle Silver normalization and Gold feature publication in `MedallionCaptureConsumer`. | Current acquisition codec is Kite-specific. 1m and day are the only current base intervals. |
| Live underlying / decoded ticks | Existing Kite capture owner, raw/decoded capture journals and `MedallionCaptureConsumer`. | Live streaming is an existing path, not a historical query capability. A complete provider-neutral streaming capability and shared historical/live scheduler are not established. |
| Live option quote / chain | `native_option_chain_snapshot@1`, `native_option_chain_snapshot_bronze.py`, live Kite option-chain capture and native Silver/Research Gold consumers. Snapshot contract includes instrument identity, underlying, expiry, strike, CE/PE, LTP, bid, ask, volume, OI, exchange/trade/receipt clocks and spot. | Snapshot artifact is normalized canonical content, not byte-for-byte vendor response. Historical option-chain ingestion exists as a provider protocol/service but no current provider advertises or implements it. |
| Historical option chain | `HistoricalOptionChainProvider` and `historical_option_chain_ingestion.py`; explicitly selected capability; native Bronze artifact with `historical_import` origin. | Contract is available for an external adapter, not proof that Kite or another configured production provider supplies historical chains. |
| Provider-supplied IV | No independently verified provider-native IV history adapter/capability was found in the inspected paths. | Treat as unsupported/unknown until a source adapter, field contract and retention evidence are inspected. Do not derive it from calculated IV. |
| Native IV30 / volatility surface | Native option-chain snapshots are replayed with exact calendar, matched-forward and rate assessment pins into audited native S2 Silver surface recordings; Black-76/Research Gold consumes those records. | This is platform-calculated analytical output from source observations and pinned references, not provider-supplied IV. Historical surface reconstruction depends on historical option quotes and reference coverage. |
| India VIX | `medallion_india_vix_history.py` parses a supplied historical CSV, retains file/source identity and writes audited Bronze/Silver EOD history. `config/settings.yaml` has live India VIX acquisition disabled pending governed publication wiring. | Historical CSV ingestion is implemented; automated provider acquisition, intraday VIX and continuous live capture are not established by this inspected path. |
| Captured RV | `MedallionCaptureConsumer` contains a dedicated captured-RV ingestion path with explicit byte bounds; prior migration and retirement records distinguish capture-time RV from legacy-derived analytics. | Captured RV is immutable capture-time calculated evidence with provenance, not provider-native RV. Exact source producer, payload schema, and end-to-end replay requirements need a dedicated source-contract inventory before generalizing it. |
| Historical market state | Immutable market-state snapshot/handoff and history concepts are referenced by the charter and retirement audit. | The inspected historical acquisition path does not query or recreate full historical decision-context snapshots. Exact current source files and retention contract require a separate trace before implementation. |
| RBI rates | Provider-neutral `ProviderPayload`, RBI 91-day auction provider, raw reference Bronze, dataset-specific Silver normalization and session-freeze path are present. | Current 91-day T-bill YTM is a provisional flat proxy with explicit methodology and false decision-eligibility assertion; it is not a universal risk-free curve or a provider-neutral rates history service. |
| NSE expiry calendar | `NSEExpiryCalendarProvider` fetches the exact session-date official F&O-MII contract master; raw bytes are preserved in reference Bronze and normalized by a dataset-specific Silver normalizer. | Exact-date file required; no previous-date fallback. Source release and collector first-seen clocks are distinct. |
| Matched forward | `KiteMatchedFuturesForwardProvider` selects exact-underlying FUT contracts and captures LTP plus last-trade clock; source is stored through reference Bronze/Silver. | This is a reference observation from a Kite quote, not a historical forward time series. It rejects stale/missing/future/non-positive observations. |

### 2.4 Reusable Medallion mechanisms

Retain and extend these mechanisms rather than introducing a parallel platform:
- Append-only `BronzeEventStore`, event variants, input artifacts, batch fingerprints and immutable event/envelope identities.
- Existing `RawFrameJournal` / capture-session machinery, audit ledger, sealed-session verification and deterministic capture receipts.
- `MedallionCaptureConsumer` as the authorized single-writer owner and its bounded session-consumption boundary.
- Family-specific native option-chain Bronze/Silver codecs, exact snapshot pins and replay.
- Provider-neutral reference Bronze ingestion and exact-pinned Bronze reader.
- Dataset-specific `ReferenceDataNormalizer` and immutable Silver assessment/revision/supersession/replay framework.
- Existing Gold publishers and feature definitions for candles, spot features, multi-timeframe, regime, VRP, HAR-RV and research option analytics.
- Existing audit and manifest mechanisms.

No historical worker should write directly to `medallion.duckdb` or a layer database. The existing dedicated reference Silver store is a documented transitional implementation detail; the target should consolidate governed Bronze/Silver/Gold ownership into the unified Medallion database under the already approved owner boundary, not expand the sidecar pattern.

## 3. Observation taxonomy and canonical envelope proposal

### 3.1 Three provenance classes

These classes are mutually explicit; they must not be inferred from a column name.

1. **PROVIDER_SUPPLIED** — a value and its semantics were supplied by an identified external source. Example: Kite candle OHLCV, exchange quote marks, RBI auction YTM.
2. **CAPTURED_STATE** — an immutable value recorded at a particular capture point with exact lineage. This includes capture-time RV calculated by the platform and captured market-state snapshots. It is not re-labelled provider-native.
3. **PLATFORM_CALCULATED** — a value recalculated by a versioned Silver/Gold definition from pinned input observations. Example: native Black-76 IV30, realized-volatility features, regimes and feature bundles.

A historical source-acquisition run and a feature-reconstruction run are separate audited activities. Reconstruction records the exact input batch/pins, code revision, feature definition/version, configuration hash, output digest and comparison against any retained capture-time value.

### 3.2 Common envelope (proposal; not implemented)

Use a small common envelope plus versioned family-specific payloads. Do not make every family populate every field.

```json
{
  "contract": "market-observation-envelope@1",
  "observation_id": "sha256:<deterministic-id>",
  "family": "underlying_candle",
  "observation_type": "ohlcv",
  "source": {
    "provider_id": "kite",
    "source_record_id": "provider-native-id-or-explicitly-derived-id",
    "provider_instrument_id": "instrument-token"
  },
  "instrument": {
    "canonical_instrument_id": "NSE:NIFTY",
    "asset_class": "index"
  },
  "clocks": {
    "exchange_at": "2026-12-11T09:16:00+05:30",
    "source_available_at": null,
    "captured_at": "2026-12-12T04:00:00+00:00",
    "ingested_at": "2026-12-12T04:00:01+00:00"
  },
  "provenance": {
    "class": "PROVIDER_SUPPLIED",
    "origin_kind": "historical_import",
    "source_revision": null,
    "capture_session_id": "..."
  },
  "payload": {
    "schema": "underlying-candle@1",
    "unit_system": "INR",
    "values": {"open": 1.0, "high": 1.1, "low": 0.9, "close": 1.05, "volume": 100}
  },
  "source_metadata": {},
  "quality": {
    "status": "VALIDATED",
    "missing_fields": [],
    "unsupported_fields": []
  },
  "fingerprints": {
    "source_payload_sha256": "...",
    "canonical_payload_sha256": "..."
  }
}
```

Rules:
- All instants are timezone-aware; canonical serialization normalizes instants to UTC while retaining original exchange/source timezone/offset where it is source evidence.
- Exchange time, source publication/availability time, capture/receipt time and ingestion time are separate. Do not synthesize a source publication time where the provider supplies only a date or collector first-seen time.
- Deterministic identity includes contract version, family, source identity, canonical instrument/contract identity, source sequence/revision and family observation key. Hash canonical bytes; preserve the original provider payload separately when available.
- Provider instrument IDs and canonical instrument IDs are distinct. Canonical mapping is versioned and auditable.
- Source-specific metadata remains in a namespaced metadata object; it cannot override canonical fields.
- Missing means not supplied; unsupported means the source contract cannot supply the field; null is not a substitute for either state.
- Family payload schemas are strict and versioned. Unknown fields are retained only in the source payload/metadata extension, not silently promoted into canonical fields.
- Corrections append a new source revision/observation and supersession edge; prior observations are immutable.
- Quality states distinguish received, structurally valid, semantically valid, quarantined and rejected. A failed observation is not silently dropped.
- The common envelope does not replace existing Bronze event/envelope contracts in Tranche 2 without an explicit compatibility mapping and migration plan.

### 3.3 Typed family payloads and representative examples

| Family | Typed payload (proposal) | Essential family fields |
|---|---|---|
| Underlying candle | `UnderlyingCandle@1` | canonical instrument, interval, bar start/end, OHLC, volume, optional OI, provider timezone semantics |
| Option quote | `OptionQuote@1` | underlying, canonical option instrument, expiry, strike, CE/PE, LTP, bid/ask, bid/ask quantity, volume, OI, exchange/trade/receipt clocks |
| Option-chain snapshot | `OptionChainSnapshot@1` | snapshot clock, underlying spot, expiry cohort, quote list, source sequence/session, source label |
| Provider IV | `ProviderImpliedVolatility@1` | source IV value, units/convention, underlying, expiry, strike, option type, quote/source time, provider field identity |
| Captured RV | `CapturedRealizedVolatility@1` | value, window, annualization/convention, calculation version, capture clock, source observation pins, producer identity |
| Reference assessment | `ReferenceAssessment@1` | dataset, subject, source record/release ID, revision, assessment/effective interval, source availability, collector receipt, normalizer version, supersedes |
| India VIX | `IndiaVixObservation@1` | trade date/time, OHLC/close, source file/row identity, quality state, source digest |
| Market-state capture | `CapturedMarketState@1` | snapshot ID, as-of, canonical instrument/context, feature and regime version IDs, source pins, capture-time calculation provenance |

#### Example payloads

Underlying candle:
```json
{"schema":"underlying-candle@1","instrument":"NSE:RELIANCE","interval":"1m","bar_start":"2026-12-11T09:16:00+05:30","bar_end":"2026-12-11T09:17:00+05:30","open":1500.0,"high":1501.0,"low":1499.5,"close":1500.5,"volume":1200,"volume_unit":"shares"}
```

Option quote:
```json
{"schema":"option-quote@1","underlying":"NIFTY","instrument":"NFO:NIFTY-2026-12-17-26000-CE","expiry":"2026-12-17","strike":26000,"option_type":"CE","ltp":120.5,"bid":120.0,"ask":121.0,"bid_qty":650,"ask_qty":520,"volume":10000,"open_interest":250000,"exchange_at":"2026-12-11T10:00:00+05:30","trade_at":"2026-12-11T09:59:59+05:30"}
```

Option-chain snapshot:
```json
{"schema":"option-chain-snapshot@1","underlying":"NIFTY","snapshot_at":"2026-12-11T10:00:00+05:30","spot":26010.0,"expiry":"2026-12-17","source_sequence":"session-7:1842","quotes":[{"instrument":"NFO:NIFTY-2026-12-17-26000-CE","strike":26000,"option_type":"CE","ltp":120.5,"bid":120.0,"ask":121.0}]}
```

Provider-supplied IV:
```json
{"schema":"provider-implied-volatility@1","underlying":"NIFTY","expiry":"2026-12-17","strike":26000,"option_type":"CE","iv":0.1425,"iv_unit":"decimal_annualized","provider_field":"<provider-native-field>","observed_at":"2026-12-11T10:00:00+05:30"}
```

Captured RV (capture-time platform calculation, not provider-native):
```json
{"schema":"captured-realized-volatility@1","metric":"rv_1m_30","value":0.118,"unit":"decimal_annualized","window":{"bars":30,"interval":"1m"},"calculation_version":"<captured-calculator-version>","captured_at":"2026-12-11T10:00:00+05:30","source_observation_ids":["sha256:<source-observation-id>"],"provenance_class":"CAPTURED_STATE"}
```

Reference assessment:
```json
{"schema":"reference-assessment@1","dataset":"expiry_calendar","subject":"NIFTY","provider_id":"nse_fo_contract_master","source_record_id":"nsefo:<release>:<sha256>","revision":"<assessment-revision>","assessed_at":"2026-12-11T04:00:00Z","effective_from":"2026-12-11T00:00:00Z","effective_to":null,"normalizer_version":"nse-expiry-calendar@1","supersedes":null}
```

These are design examples, not existing serialized production records. Field-level availability is family- and provider-specific; bid/ask quantity and provider IV must remain absent/unsupported unless the source actually supplies them.

## 4. Provider capability model

### 4.1 Extension proposal

Keep the current explicit registry and domain-specific protocols. Extend capability metadata in a backwards-compatible, versioned manner to include:
- provider ID and adapter/API version;
- asset class, dataset/family, acquisition mode and granularity;
- field-level availability with supplied/conditionally supplied/unsupported status;
- historical retention start/rolling limit and known query window limits;
- maximum request range, page/response bounds and pagination cursor semantics;
- request-rate and concurrency budgets, scope (process/account/IP), retryability and retry-after behavior;
- exchange/source/receipt timestamp semantics and revision/correction behavior;
- instrument universe and contract identity constraints;
- licensing/usage and source authority references (policy IDs, not authority inferred from provider);
- coverage semantics and whether expected timestamps/partitions can be enumerated.

Do not declare unknowns as supported. A request outside declared capability returns a typed unsupported result before provider invocation or persistence. No cross-provider fallback or data-family substitution.

### 4.2 Evidence-based capability matrix

| Provider/source | Family / mode | Verified in inspected code | Unsupported / unknown |
|---|---|---|---|
| Kite | Index/equity historical OHLCV | Historical candle adapter; current configured intervals 1m/day; explicit historical request pacing and request limiter. | Exact retention guarantee and field-level revision behavior not encoded in capability declaration; provider persistence codec remains Kite-specific. |
| Kite | Spot quote snapshot | Declared capability. | No historical quote series established by this declaration. |
| Kite | Option-chain snapshot | Snapshot capability and live snapshot adapter. | Historical option-chain capability is not declared or implemented. |
| Kite | Streaming option/spot observations | Existing KiteTicker live capture path. | Registry declaration currently does not advertise streaming option-chain capability; explicit stream capability/transport contract remains a gap. |
| Kite | Provider-native IV history | Not verified. | Unsupported/unknown; do not infer from locally calculated IV30. |
| Kite | Matched futures forward reference | Dedicated provider adapter uses exact matched NFO futures quote. | Historical forward series/retention not established. |
| NSE | Expiry calendar reference | Exact-date official F&O-MII contract master adapter and Silver normalizer. | No fallback to prior session date; publication timestamp semantics not inferred. |
| RBI | 91-day T-bill auction reference | Official release/notice adapter preserves raw response bytes and release identity. | It is a specific provisional rate proxy, not a complete rates curve or continuous intraday series. |
| India VIX CSV | Historical EOD VIX | Audited CSV file ingestion and Silver normalization. | Automated provider acquisition, intraday quote and live VIX streaming not established by this path. |
| Other vendors | Any family | No provider implementation is asserted by this assessment. | Unknown until adapter, capability tests, licensing and source payload semantics are reviewed. |

## 5. Current and target data flow

### 5.1 Current observed flow (simplified)

```mermaid
flowchart TD
  A[Kite REST historical candles] --> B[Historical candle partition pool]
  B --> C[ProviderCandleCaptureSession]
  C --> D[Append-only capture journal + audit]
  D --> E[Sealed session verification]
  E --> F[MedallionCaptureConsumer]
  F --> G[Unified Bronze]
  G --> H[Silver candle normalization]
  H --> I[Gold feature publishers]

  J[Kite live stream] --> K[Live capture owner]
  K --> L[Raw / decoded journals and native option-chain capture]
  L --> F
  F --> M[Native option-chain Bronze]
  M --> N[Native option-chain Silver]
  N --> O[Research Gold / native surface inputs]

  P[NSE / RBI / Kite reference adapters] --> Q[Reference raw Bronze + audit]
  Q --> R[Exact-pinned reference Bronze reader]
  R --> S[Dataset-specific Silver assessments]
  S --> T[Exact-pinned calendar / forward / rate resolver]
  T --> U[Session freeze and native S2 surface recording]

  V[India VIX historical CSV] --> W[Audited VIX Bronze / Silver]
```

This diagram is a source-backed simplification, not a claim that every family is continuously acquired or published by one identical owner cycle. In particular, historical candle acquisition is separate from live capture; historical option-chain ingestion is a callable contract without a current provider; VIX CSV ingestion is file-driven; and reference data has dataset-specific owner orchestration.

### 5.2 Proposed target flow

```mermaid
flowchart TD
  A[Provider adapters] --> B[Capability validation and source policy]
  B --> C[Family-specific deterministic partitions]
  C --> D[Historical scheduler: bounded workers / queue / request budget]
  D --> E[Typed observation validation and canonical envelope]
  E --> F[Durable family journal + audit + sealed receipt]
  F --> G[Recovery coordinator: journal-first reconciliation]
  G --> H[Authorized Medallion owner]
  H --> I[Bronze immutable source observations / captured state]
  I --> J[Family-specific Silver normalization and coverage]
  J --> K[Gold feature reconstruction and versioned publication]
  K --> L[Replay / parity / research and decision consumers]

  M[Live capture owner] --> N[Reserved live queue and provider budget]
  N --> O[Live journal / owner handoff]
  O --> H
  P[Historical scheduler] -. never consumes .-> N
  P --> D
  Q[Governed pause / backpressure / telemetry] --> D
  Q --> N
```

The historical path may share provider contracts and canonical codecs with live capture, but it has a separately enforced resource budget. It never writes the Medallion database. The owner remains the sole writer for unified Bronze/Silver/Gold.

## 6. Historical/live resource isolation

The existing historical thread pool and bounded future submission are useful but insufficient to prove reserved live capacity. The request limiter and Kite pacer are process-local, and no priority-aware cross-process scheduler or reserved live budget was established by this inspection.

Target controls:
1. Distinct historical and live worker pools and bounded queues. Historical worker count, queue capacity and maximum in-flight partitions are independently governed.
2. A provider/account-level admission controller with explicit reserved live tokens/capacity. Historical work can consume only the historical allocation; unused live capacity is not automatically borrowed unless policy explicitly permits and can reclaim it before live demand.
3. Live priority for request/stream reconnect, subscription recovery and required snapshot refresh. Historical tasks are paused/throttled before live freshness or capture durability is compromised.
4. Historical pause/resume at partition boundaries, with no loss of completed sealed receipts. Backpressure must stop scheduling before queues become unbounded.
5. Provider-specific request pacing and retry-after handling shared safely across processes where the provider's rate-limit scope requires it. Do not assume a Python process-local semaphore protects an account-wide quota.
6. Separate telemetry: historical queue depth, in-flight calls, request latency, retries, throttles, pause duration, sealed partitions, bytes and resource use; live queue depth, event lag, dropped/rejected events, reconnects and freshness.
7. Fail-closed behavior: if the shared provider budget cannot prove reserved live capacity, historical acquisition pauses. It does not borrow live capacity by default.

No new DuckDB writer or operational database is introduced. The journal remains a durable handoff; the owner remains the only Medallion writer.

## 7. Acquisition, checkpoint and crash recovery

### 7.1 Partition identity

A partition identity must be stable across process restarts and independent of worker order. It includes provider, family, dataset, canonical instrument/contract scope, granularity, half-open time window, source-policy version and request-shaping parameters that change returned content. Secret credentials are excluded.

### 7.2 Journal-first recovery protocol (required target)

The current checkpoint-only pending selection must be replaced by journal-first reconciliation:

1. Load and validate the acquisition manifest/checkpoint and derive the complete expected partition set.
2. Enumerate sealed journal sessions and manifests for the acquisition scope before any provider call.
3. Verify each candidate journal with the existing sealed-session verifier, audit success, exact partition identity, provider/source identity, payload fingerprints, count, time bounds and family codec.
4. Reconcile journal receipts against checkpoint state:
   - sealed + checkpointed: verify and retain completed state;
   - sealed + not checkpointed: repair checkpoint from the verified receipt without calling provider;
   - checkpointed + journal missing/corrupt: mark inconsistent and fail closed or re-acquire only under an explicit policy after recording the discrepancy;
   - unsealed/failed: retain as failed attempt evidence; schedule a new attempt with a unique attempt ID;
   - duplicate/conflicting receipts: quarantine and require reconciliation, never pick one silently.
5. Only partitions without a verified sealed receipt are eligible for provider requests.
6. Persist the verified receipt and checkpoint atomically where feasible. If separate files remain, the journal receipt is authoritative and checkpoint is a rebuildable index.
7. Emit a reconciliation report with counts for recovered, already complete, pending, failed, empty, conflicting and quarantined partitions.

An empty result is a durable, audited partition disposition with an explicit reason and expected-coverage assessment; it is not equivalent to a successful complete dataset.

## 8. Coverage, quality and publication semantics

Coverage is defined per family, provider, instrument/contract scope, time range and granularity. A row count is never sufficient.

| Family | Expected coverage basis | Completeness / publication gate |
|---|---|---|
| Underlying candles | Exchange session calendar × expected bars × configured instruments/interval; account for holidays, special sessions and provider retention. | Every expected partition resolved; timestamp gaps, duplicates, invalid OHLCV and source limitations reported; only policy-approved gaps may publish. |
| Option quotes | Actual source sampling/sequence contract and subscribed contract universe. | Cannot assume one quote per interval unless provider guarantees it. Report missing quote fields and source gaps; quote coverage denominator must be explicit. |
| Option-chain snapshots | Expected snapshot schedule/session and expiry/contract cohort where the source contract guarantees it. | Snapshot and quote-level completeness measured separately; empty chain and partial expiry cohort are explicit outcomes. |
| Provider IV | Provider's declared IV field/contract universe and update cadence. | Must prove provider-supplied field, unit/convention, strike/expiry coverage and source clock; no locally calculated replacement. |
| Native IV30 | Required native option snapshots plus exact calendar, matched-forward and rate assessment pins. | Platform-calculated surface is reconstructed from exact source inputs; missing source or reference pins block publication. |
| India VIX | Exchange trade dates and official source file/row contract. | Validate date sequence, header, numeric fields and row quality; partial OHLC must remain explicitly labelled. |
| Captured RV | Captured-RV source records and their exact capture-session/market-input lineage. | Preserve immutable capture value and provenance; compare to recalculated Gold RV separately. |
| Reference assessments | Source releases/records and effective-time intervals, including revisions and session-freeze selection. | One-to-one Bronze-to-Silver disposition, exact replay, source revision/supersession and explicit authority/freshness policy. |
| Market-state captures | Captured snapshot IDs/as-of instants and exact constituent source/feature pins. | Exact snapshot replay and completeness of required context; never infer completeness from snapshot presence. |

Quality dimensions include: expected/received partitions, expected/received timestamps where determinable, missing intervals, duplicates, out-of-range values, required-field absence, unsupported fields, provider retention limits, rejected/quarantined records, source revisions, payload hashes, source completeness and reconstruction parity.

Publication status must be at least `COMPLETE`, `PARTIAL`, `INCOMPLETE`, `UNSUPPORTED`, `EMPTY_EXPECTED`, `FAILED`, or `CONFLICTED` with family-specific reason codes. Unknown expected coverage is `UNKNOWN`, never complete. `gap_count=None` must remain unknown, not pass.

## 9. Bronze → Silver → Gold ownership map

| Family | Bronze | Silver | Gold / reconstruction |
|---|---|---|---|
| Underlying OHLCV | Immutable provider candle observations and historical-import provenance in existing capture journal → owner Bronze. | Canonical candle rows, calendar alignment, duplicate/gap/quality dispositions. | Returns, indicators, spot features, multi-timeframe features and regimes under current versioned builders. |
| Option LTP / bid-ask / quantities / OI | Native quote/chain snapshot source artifacts; preserve only fields supplied by source. | Exact-pinned normalized contract/quote observations and quote-quality status. | Option analytics, IV calculations and positioning features; do not backfill absent quote sides. |
| Option-chain snapshots | Native option-chain snapshot artifacts with source label, snapshot hash, capture event and envelope pins. | Native option-chain Silver via exact Bronze pins. | Research Gold Black-76 and native surface calculations. |
| Provider-supplied IV | Dedicated provider source observation only after capability is proven; never populate from calculated IV. | Normalize provider units, convention, contract identity and source clock. | Optional comparison/feature inputs under explicit policy; keep distinct from platform-calculated IV. |
| Native IV30 / surface | Bronze source option snapshots + reference input artifacts; surface calculation is not Bronze provider data. | Audited native S2 surface recording with exact option and reference pins. | Versioned Black-76/constant-maturity analytical outputs and VRP inputs. |
| India VIX | Exact historical CSV/source file and row identity in audited Bronze. | EOD VIX rows and import/quality lineage. | VIX-derived context only through separately versioned Gold calculation; no provider automation is implied. |
| Captured RV | Immutable capture-time RV artifact with producer, clock, payload hash and source pins. | Canonical captured-RV observation/assessment, retaining capture provenance. | Recomputed RV feature is separate; parity report compares captured and reconstructed values. |
| RBI / NSE / forward references | Original provider bytes, source record/release ID, source availability and receipt clocks in reference Bronze. | Dataset-specific immutable assessments, normalizer version, effective windows, quarantine and supersession. | Exact pinned reference artifacts and session freeze consumed by native IV30; authority remains policy-governed. |
| Captured market state | Immutable captured snapshot/artifact and exact source lineage. | Optional normalized captured-state view; do not reinterpret calculated snapshot fields as provider observations. | Reconstructed feature/regime context with exact definition versions; parity against capture-time state. |

## 10. Configuration governance gaps

Existing YAML already contains historical worker count, maximum in-flight segments, queue capacity, retries, partition days, maximum candles per segment, shared provider request cap, Kite historical pacing and 1m/day chunk settings. The CLI also requires Medallion Bronze enabled and historical acquisition enabled.

Missing or not yet evidenced as governed settings:
- per-family enablement and family-specific worker/queue budgets;
- explicit historical request budget versus reserved live capacity;
- cross-process/provider-account request admission and priority;
- pause/resume and overload thresholds;
- journal-first recovery policy and conflict disposition;
- family-specific partition sizing, page/response bounds and provider retention policy;
- per-family expected-coverage and publication thresholds;
- source-policy/version pinning and provider capability snapshots per acquisition run;
- retryable error taxonomy, retry-after support and jitter policy;
- per-family telemetry/retention settings.

Any new operational setting belongs in the established Pydantic settings model and YAML schema with validation, documented default, owner and operational effect. Do not add constructor defaults or scattered environment overrides. Existing configuration should be reused where semantics match.

## 11. Gap analysis

| Area | Confirmed gap | Required change in later tranche |
|---|---|---|
| Contract | Current partition and candle payload are candle-specific; no common observation envelope/version compatibility policy. | Add small common envelope and strict family-specific typed payloads; map to existing Bronze contracts. |
| Capabilities | Registry omits field-level, retention, pagination, rate-limit scope, timestamp/revision and coverage semantics. | Extend capability metadata and tests; maintain explicit unsupported results. |
| Provider neutrality | Historical worker hard-codes Kite persistence codec and CLI registers only Kite. | Separate family codec/journal adapter from provider adapter; prove second provider before claiming neutrality. |
| Recovery | Checkpoint-only resume does not recover sealed-journal/checkpoint inconsistency before provider calls. | Journal-first reconciliation and deterministic recovery tests. |
| Idempotency | Deterministic partition ID exists; observation-level dedupe/conflict policy across provider corrections/families is not generalized. | Canonical observation identity, source revision and exact conflict rules. |
| Coverage | Candle worker emits `gap_count=None`; no family-specific expected denominator. | Family-specific coverage planner, quality report and publication gate. |
| Live isolation | Historical pool is separate, but process-local limiter does not reserve live provider capacity across processes. | Shared provider-budget admission with live reservation, priority and pause behavior. |
| Family coverage | Historical option-chain interface exists without a live production provider; provider IV and historical quote coverage are unverified. | Adapter-specific evidence, explicit unsupported statuses and source policy. |
| Captured state | Captured RV and market-state contracts are separate from provider observations; complete provenance/feature reconstruction inventory remains to be verified. | Source-specific lineage map and captured-vs-recomputed parity. |
| Reference data | Raw Bronze and Silver assessment framework exist; source semantics and owner integration are dataset-specific. | Keep source IDs/revisions/effective intervals/session freeze and exact replay; unify ownership. |
| Configuration | Several controls exist, but family and cross-process live reservation/recovery/coverage policy are not governed. | Extend validated settings and operator docs. |
| Tests | Registry and historical option-chain tests exist; the inspected historical candle test path was not found at the assumed path. | Add tests for journal-first recovery, crash injection, second provider, unsupported families, family coverage, live budget isolation and replay parity. |
| Documentation | Existing provider integration and migration documents describe several implemented paths but do not yet present one complete observation-family architecture and capability matrix. | Maintain this architecture document as the consolidated Tranche 1 contract; cross-link from provider integration and migration plan. |

## 12. Phased implementation plan

### Tranche 1 — Inventory and architecture contract (this document)
Acceptance:
- Family inventory distinguishes source observation, captured state and calculated feature.
- Current implementation is separated from proposed behavior and unknowns.
- Provider capability matrix is evidence-backed.
- Current/target flow, Medallion mapping, isolation and recovery are reviewable.
- Owner-writer and paper/live safety constraints are explicit.
- No runtime code/config/schema changes.

### Tranche 2 — Core contracts
Implement only after review approval:
- versioned common envelope and family payload contracts;
- provenance classes, timestamp and missing/unsupported semantics;
- deterministic observation identity, fingerprint and revision/supersession semantics;
- provider capability extension and typed unsupported result;
- compatibility adapters mapping existing candle, native option-chain and reference payloads without changing existing persisted bytes;
- unit/property/compatibility tests.

Acceptance: strict schema validation, stable canonical hashes, timezone-aware clock rules, deterministic replay and no legacy data promotion.

### Tranche 3 — Acquisition execution framework
- family-specific deterministic partitions;
- bounded workers, queues and in-flight provider requests;
- governed retry/backoff and cancellation;
- journal-first sealed receipt discovery and checkpoint repair;
- idempotent persistence and crash injection tests;
- explicit empty/unsupported/partial/failure results.

Acceptance: provider calls are not repeated when a valid sealed journal exists without a checkpoint; conflicting or invalid receipts fail closed.

### Tranche 4 — Provider adapters
Integrate one capability at a time based on actual API evidence. Begin with Kite historical 1m/day candles as the compatibility adapter; then add independently proven source families. Historical option chain, provider IV and quote history remain unsupported until a provider demonstrates them.

Acceptance: capability conformance, retention/field tests, payload/clock preservation, rate-limit compliance and no silent substitution.

### Tranche 5 — Medallion ingestion and normalization
Use the authorized owner and existing Bronze journal. Add family-specific Silver normalizers, quality dispositions, exact replay and coverage reports. No historical worker opens Medallion DuckDB.

Acceptance: owner-only writes, exact Bronze pins, source provenance retained, per-family coverage and rollback evidence.

### Tranche 6 — Feature reconstruction
Rebuild Gold from canonical Silver under versioned definitions. Compare reconstructed features against immutable capture-time RV and market-state snapshots without promoting captured values to current Gold truth.

Acceptance: deterministic replay, exact source/definition pins, explained parity tolerances and explicit incomplete states.

### Tranche 7 — Operational controls
Complete live-reserved provider budgets, pause/resume, backpressure, resource telemetry, family-specific configuration, retention and runbooks.

Acceptance: historical load tests cannot consume live reserved capacity or degrade live capture; restart and pause/resume preserve durable progress.

## 13. Migration risks and approval decisions

Risks:
- Existing persisted candle, native option-chain and reference artifacts have distinct payload formats and must not be rewritten merely to fit a new envelope.
- A generic envelope could erase source-specific timestamp or revision semantics unless the family contracts remain strict.
- Historical option-chain and provider IV availability may be commercially or technically unavailable; architecture must preserve unsupported status.
- Cross-process rate limits may be scoped to an account/IP, so a process-local semaphore is not sufficient.
- Reference data has source authority and effective-time semantics; a normalized row is not automatically authoritative.
- Captured RV and historical market-state snapshots are calculated/captured evidence, not pristine provider observations.
- Coverage denominators for quote streams may be unknowable unless the provider exposes sequence or schedule guarantees.
- A second persistence path or direct worker DB writer would violate the established single-writer architecture.

Decisions requiring approval before Tranche 2:
1. Approve the three provenance classes and common-envelope/family-payload split.
2. Approve whether deterministic identity is source-record/revision-first or canonical instrument/time/type plus source revision, with explicit provider-specific sequence rules.
3. Approve the initial family rollout order and whether India VIX CSV ingestion is included in the first compatibility tranche.
4. Approve a shared cross-process provider admission mechanism and the exact reserved-live capacity policy; no specific technology is assumed here.
5. Approve family-specific completeness/publication rules and treatment of sources that cannot enumerate expected quote timestamps.
6. Confirm the target consolidation of reference Silver ownership into unified Medallion while preserving assessment revision and session-freeze lineage.
7. Approve whether the canonical envelope is persisted in Bronze payloads or used as a validated adapter envelope mapped to existing family codecs. The recommendation is adapter mapping first, avoiding an unnecessary rewrite of retained artifacts.

## 14. Inspected files and evidence boundary

Inspected at the stated repository baseline:
- `src/nse_quant/data_platform/historical_acquisition.py`
- `scripts/acquire_historical_candles.py`
- `src/nse_quant/data_platform/historical_candle_capture.py`
- `src/nse_quant/market_data/provider_registry.py`
- `src/nse_quant/market_data/kite_provider.py`
- `src/nse_quant/market_data/acquisition.py`
- `src/nse_quant/market_data/historical_option_chain_ingestion.py`
- `src/nse_quant/data_platform/native_option_chain_snapshot.py`
- `src/nse_quant/data_platform/native_option_chain_snapshot_bronze.py`
- `src/nse_quant/data_platform/native_surface_recording.py`
- `src/nse_quant/data_platform/native_surface_reference_resolver.py`
- `src/nse_quant/data_platform/reference_data_bronze_reader.py`
- `src/nse_quant/data_platform/reference_data_silver.py`
- `src/nse_quant/data_platform/medallion_capture_consumer.py`
- `src/nse_quant/data_platform/medallion_india_vix_history.py`
- `src/nse_quant/market_data/native_surface_reference_providers.py`
- `src/nse_quant/market_data/rbi_tbill_auction_provider.py`
- `docs/IMPLEMENTATION_CHARTER.md`
- `docs/MARKET_DATA_PROVIDER_INTEGRATION.md`
- `docs/MARKET_DATA_MIGRATION_PLAN.md`
- `docs/MD02_COMPLETION_TRANCHE.md`
- `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`
- `docs/LEGACY_ANALYTICS_RETIREMENT_AUDIT.md`
- `config/settings.yaml`
- `tests/market_data/test_provider_registry.py`
- `tests/market_data/test_historical_option_chain_ingestion.py`

Some candidate paths (including a candle-acquisition test at the assumed filename, a generic provider base module, a standalone captured-RV module, and a standalone market-state-history module) were not present at those exact paths on this baseline. Their absence at those paths is not proof that no equivalent contract exists elsewhere; those lineages remain marked for follow-up search before Tranche 2.

## 15. Tranche 1 disposition

**Proposed architecture is ready for review; implementation is not authorized by this document.**

Files changed by this tranche should be documentation only. No runtime, database, configuration, migration, strategy, decision, execution or research behavior is changed. No live order execution or positive decision eligibility is authorized.

# Unified Medallion native option-chain Bronze → Silver validation

**Working branch:** `chore/legacy-analytics-retirement-20261210`  
**Scope:** Validate the supported native provider option-chain lineage within the unified Medallion database. This is the next analytical validation after the one-off historical enriched Bronze import; it does not reopen enriched legacy Silver/Gold work.

**Database boundary:** In this document, “Unified Medallion Bronze → Silver” means the `bronze` and `silver` schemas owned by the unified Medallion database (`data/medallion/medallion.duckdb`). The separate `data/medallion_bronze.duckdb` file is not part of the unified Medallion database and is not an input, attachment, or alternate location for this workflow. Do not point these validation queries at that separate file.

## Contract and ownership

The supported path is:

```text
kite_stream
  -> durable capture journal
  -> MedallionCaptureConsumer / exclusive owner
  -> bronze.event_variants
  -> silver.native_option_chain_snapshots
  -> silver.native_option_quotes
  -> immutable audited native surface Silver (silver.s2_surface_variants)
  -> Research Gold Black-76 artifacts
```

The native snapshot codec is `native-option-chain-snapshot@1`. Bronze source is `kite_websocket`, origin is `live_provider`. The owner normalizes only a committed capture session with exactly one matching `medallion_audit.capture_session_receipts.ingestion_job_id` parent receipt. Normalization re-verifies the Bronze payload, snapshot codec, capture/session lineage, recording fingerprint, envelope/payload hashes and capture clock before writing Silver.

Silver v2 contracts:
- `silver.native_option_chain_snapshots`: one immutable snapshot-level record per captured native snapshot.
- `silver.native_option_quotes`: one immutable quote-level record per quote, preserving contract identity, quote marks, source clocks and source ordinal.
- `silver.native_option_chain_session_receipts`: per-session normalization receipt with parent job, lineage hash, source snapshot/quote counts and false publication/eligibility flags.

The normalizer is `medallion.normalize_native_option_chain@2`. The Medallion owner is the only writer. Do not run a second normalizer or open the unified DB writable outside the owner. Exact retries must be idempotent; conflicts fail closed. The historical enriched `bronze.option_stream_provider_observations` table is not an input to this native normalizer.

## Harlequin validation sequence

Run these read-only queries against `data/medallion/medallion.duckdb` after the Medallion owner has processed at least one native Kite capture session.

### 1. Discover committed native sessions and their Silver receipts

```sql
SELECT
    b.capture_session_id,
    r.ingestion_job_id AS bronze_parent_job_id,
    COUNT(DISTINCT b.capture_event_id) AS bronze_snapshot_events,
    MIN(b.received_at) AS first_received_at,
    MAX(b.received_at) AS last_received_at,
    s.job_id AS silver_job_id,
    s.source_snapshots AS silver_source_snapshots,
    s.source_observations AS silver_source_quotes,
    s.lineage_sha256,
    s.publication_asserted,
    s.decision_eligibility_asserted
FROM bronze.event_variants AS b
JOIN medallion_audit.capture_session_receipts AS r
  ON r.capture_session_id = b.capture_session_id
LEFT JOIN silver.native_option_chain_session_receipts AS s
  ON s.capture_session_id = b.capture_session_id
WHERE b.source = 'kite_websocket'
  AND b.payload_format = 'native-option-chain-snapshot@1'
  AND b.origin_kind = 'live_provider'
GROUP BY
    b.capture_session_id,
    r.ingestion_job_id,
    s.job_id,
    s.source_snapshots,
    s.source_observations,
    s.lineage_sha256,
    s.publication_asserted,
    s.decision_eligibility_asserted
ORDER BY last_received_at DESC
LIMIT 50;
```

Select a session with non-zero Bronze events. Record its exact `capture_session_id` and `bronze_parent_job_id`. If the Silver receipt is absent, inspect the owner outcome for `native_option_chain_silver`; do not insert a receipt manually.

### 2. Reconcile snapshot-level Bronze → Silver identity

Replace the session literal with the selected ID:

```sql
SELECT
    COUNT(DISTINCT b.capture_event_id) AS bronze_events,
    COUNT(DISTINCT s.capture_event_id) AS silver_snapshots,
    COUNT(DISTINCT b.capture_event_id)
      FILTER (WHERE s.capture_event_id IS NULL) AS missing_silver_snapshots,
    COUNT(DISTINCT b.capture_event_id)
      FILTER (
        WHERE s.capture_event_id IS NOT NULL
          AND (
            b.envelope_hash <> s.envelope_hash
            OR b.payload_hash <> s.payload_hash
            OR b.capture_session_id <> s.capture_session_id
          )
      ) AS identity_or_hash_mismatches
FROM bronze.event_variants AS b
LEFT JOIN silver.native_option_chain_snapshots AS s
  ON s.capture_event_id = b.capture_event_id
WHERE b.capture_session_id = '<CAPTURE_SESSION_ID>'
  AND b.source = 'kite_websocket'
  AND b.payload_format = 'native-option-chain-snapshot@1'
  AND b.origin_kind = 'live_provider';
```

Expected: `bronze_events = silver_snapshots`, zero missing snapshots and zero identity/hash mismatches. This proves only observed snapshot parity, not capture completeness for the session.

### 3. Reconcile quote projection and session receipt

```sql
WITH snapshot_counts AS (
    SELECT
        capture_session_id,
        COUNT(DISTINCT capture_event_id) AS stored_snapshots,
        COUNT(*) FILTER (
            WHERE publication_asserted OR decision_eligibility_asserted
        ) AS incorrectly_asserted_snapshots
    FROM silver.native_option_chain_snapshots
    WHERE capture_session_id = '<CAPTURE_SESSION_ID>'
    GROUP BY capture_session_id
),
quote_counts AS (
    SELECT
        capture_session_id,
        COUNT(*) AS stored_quotes,
        COUNT(*) FILTER (WHERE capture_event_id IS NULL) AS quotes_without_event_id,
        COUNT(*) FILTER (
            WHERE publication_asserted OR decision_eligibility_asserted
        ) AS incorrectly_asserted_quotes
    FROM silver.native_option_quotes
    WHERE capture_session_id = '<CAPTURE_SESSION_ID>'
    GROUP BY capture_session_id
)
SELECT
    r.capture_session_id,
    r.parent_job_id,
    r.job_id AS silver_job_id,
    r.source_snapshots,
    COALESCE(s.stored_snapshots, 0) AS stored_snapshots,
    COALESCE(s.incorrectly_asserted_snapshots, 0) AS incorrectly_asserted_snapshots,
    r.source_observations,
    COALESCE(q.stored_quotes, 0) AS stored_quotes,
    COALESCE(q.quotes_without_event_id, 0) AS quotes_without_event_id,
    COALESCE(q.incorrectly_asserted_quotes, 0) AS incorrectly_asserted_quotes,
    r.publication_asserted AS receipt_publication_asserted,
    r.decision_eligibility_asserted AS receipt_eligibility_asserted
FROM silver.native_option_chain_session_receipts AS r
LEFT JOIN snapshot_counts AS s USING (capture_session_id)
LEFT JOIN quote_counts AS q USING (capture_session_id)
WHERE r.capture_session_id = '<CAPTURE_SESSION_ID>';
```

Expected snapshot and quote counts equal the session receipt counts; both publication and eligibility flags remain false. The aggregates are computed independently before joining, so multiple snapshots cannot multiply the quote count.

Run this additional quote-integrity check:

```sql
SELECT
    COUNT(*) AS quote_rows,
    COUNT(DISTINCT source_observation_id) AS distinct_quote_ids,
    COUNT(*) FILTER (
        WHERE source_observation_id IS NULL
           OR revision_id IS NULL
           OR capture_event_id IS NULL
           OR envelope_hash IS NULL
           OR payload_hash IS NULL
           OR recording_fingerprint IS NULL
           OR snapshot_id IS NULL
           OR source_label IS NULL
           OR tradingsymbol IS NULL
           OR instrument_token IS NULL
           OR underlying IS NULL
           OR expiry IS NULL
           OR quote_received_at IS NULL
           OR capture_received_at IS NULL
           OR recorded_at IS NULL
           OR job_id IS NULL
    ) AS rows_missing_required_identity,
    COUNT(*) FILTER (
        WHERE publication_asserted OR decision_eligibility_asserted
    ) AS rows_with_forbidden_assertions,
    (
        SELECT COUNT(*)
        FROM (
            SELECT capture_event_id, source_ordinal
            FROM silver.native_option_quotes
            WHERE capture_session_id = '<CAPTURE_SESSION_ID>'
            GROUP BY capture_event_id, source_ordinal
            HAVING COUNT(*) <> 1
        ) AS duplicate_ordinals
    ) AS duplicate_snapshot_ordinals
FROM silver.native_option_quotes
WHERE capture_session_id = '<CAPTURE_SESSION_ID>';
```

Expected: quote row count equals distinct quote IDs and the receipt's `source_observations`; all three exception counts are zero. Review `quote_received_at`, `capture_received_at`, `exchange_ts` and `trade_ts` as distinct source clocks; do not substitute one for another or impose an ordering not guaranteed by the provider contract. Do not interpret a zero mismatch count as proof of expected instrument/expiry coverage; establish that scope from the actual capture/session evidence.

### 4. Verify audit job lineage

```sql
SELECT
    j.job_id,
    j.parent_job_id,
    j.command_name,
    j.actor_id,
    j.scope_ref,
    j.code_revision,
    j.config_hash,
    e.event_index,
    e.state,
    e.reason_code,
    e.recorded_at
FROM medallion_audit.jobs AS j
JOIN medallion_audit.job_events AS e
  ON e.job_id = j.job_id
WHERE j.job_id = '<SILVER_JOB_ID>'
ORDER BY e.event_index;
```

Expected command: `medallion.normalize_native_option_chain@2`; parent must equal the capture-session ingestion job. The audit history must terminate in `SUCCEEDED` without a failure transition. Preserve the job ID and lineage hash in the validation evidence.

## Acceptance boundary and next stage

A pass requires source/session receipt identity, exact snapshot and quote counts, zero missing or mismatched pins, successful normalization audit, idempotent owner restart, and false publication/eligibility flags. Record the selected session, parent/Silver job IDs, SQL outputs and code revision.

This is not yet native IV30/Research Gold readiness. Next, validate exact-pinned `silver.s2_surface_variants` replay against unified native Bronze and its calendar, matched-forward and rate artifacts; then validate immutable Research Gold Black-76 schedule/artifact lineage and read-only replay. Do not treat the existence of Silver rows as proof of quote completeness, a valid IV30 surface, Gold publication, strategy eligibility or PaperLoop readiness. No live order execution is authorized.

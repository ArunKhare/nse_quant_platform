# Unified Medallion Bronze → Silver validation

**Working branch:** `chore/legacy-analytics-retirement-20261210`
**Scope:** Validate the supported provider option-chain lineage within the unified Medallion database. This is the next analytical validation after the one-off historical enriched Bronze import; it does not reopen enriched legacy Silver/Gold work.

**Database boundary:** “Unified Medallion Bronze → Silver” refers to the `bronze` and `silver` schemas within the current Unified Medallion database (`data/medallion/medallion.duckdb`). The separate `data/medallion_bronze.duckdb`, `data/medallion_silver.duckdb`, and `data/medallion_gold.duckdb` files belong to the earlier separate-database architecture; they are not components or inputs to the current Unified Medallion workflow.

## Contract and ownership

The supported path is:

```text
kite_stream
  -> durable capture journal
  -> MedallionCaptureConsumer / exclusive owner
  -> bronze.event_variants
  -> silver.native_option_chain_snapshots
  -> silver.native_option_quotes
  -> immutable audited surface Silver (silver.s2_surface_variants)
  -> Research Gold Black-76 artifacts
```

The snapshot codec is `native-option-chain-snapshot@1`. Bronze source is `kite_websocket`, origin is `live_provider`. The owner normalizes only a committed capture session with exactly one matching `medallion_audit.capture_session_receipts.ingestion_job_id` parent receipt. Normalization re-verifies the Bronze payload, snapshot codec, capture/session lineage, recording fingerprint, envelope/payload hashes and capture clock before writing Silver.

Silver v2 contracts:
- `silver.native_option_chain_snapshots`: one immutable snapshot-level record per captured provider snapshot.
- `silver.native_option_quotes`: one immutable quote-level record per quote, preserving contract identity, quote marks, source clocks and source ordinal.
- `silver.native_option_chain_session_receipts`: per-session normalization receipt with parent job, lineage hash, source snapshot/quote counts and false publication/eligibility flags.

The normalizer is `medallion.normalize_native_option_chain@2`. The Medallion owner is the only writer. Do not run a second normalizer or open the unified DB writable outside the owner. Exact retries must be idempotent; conflicts fail closed. The historical enriched `bronze.option_stream_provider_observations` table is not an input to this option-chain normalizer.

## Harlequin validation sequence

Run these read-only queries against `data/medallion/medallion.duckdb` after the Medallion owner has processed at least one Kite capture session.

### 1. Discover committed option-chain capture sessions and their Silver receipts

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
WITH sessions(capture_session_id) AS (
    VALUES
        ('c01e0e8d59bf4cac929504710c24364e'),
        ('5a75ba2cd448478697b6c18c639dda95'),
        ('8b3d3659a20b4fd5a244311eb0be32e8'),
        ('2c564e1c981246b1862ccc3f9f7c071e'),
        ('459ec763b7a549be8801166f66fe99bb'),
        ('e91e134b97e14fa89629f5ecdfd251b0'),
        ('29910d842bcd4efbadd41be976ffffae'),
        ('c7b75011e1274a64a73a08c9e5a047b2'),
        ('310c889b8bde4cd499330ae748c51a11'),
        ('5325a8581c084d63b393b94118291d69'),
        ('447d2c487d9a4d1a8c128cdff9489408'),
        ('4614764e90754f66a67bd8721bc6143e'),
        ('fed84a065acc40808ef40e4d49058427')
)
SELECT
    ses.capture_session_id,
    COUNT(DISTINCT b.capture_event_id) AS bronze_events,
    COUNT(DISTINCT s.capture_event_id) AS silver_snapshots,
    COUNT(DISTINCT b.capture_event_id) FILTER (WHERE s.capture_event_id IS NULL) AS missing_silver_snapshots,
    COUNT(DISTINCT b.capture_event_id) FILTER (
        WHERE s.capture_event_id IS NOT NULL
          AND (
              b.envelope_hash <> s.envelope_hash
              OR b.payload_hash <> s.payload_hash
              OR b.capture_session_id <> s.capture_session_id
          )
    ) AS identity_or_hash_mismatches
FROM sessions AS ses
LEFT JOIN bronze.event_variants AS b
    ON b.capture_session_id = ses.capture_session_id
    AND b.source = 'kite_websocket'
    AND b.payload_format = 'native-option-chain-snapshot@1'
    AND b.origin_kind = 'live_provider'
LEFT JOIN silver.native_option_chain_snapshots AS s
    ON s.capture_event_id = b.capture_event_id
GROUP BY ses.capture_session_id
ORDER BY ses.capture_session_id;

```

Expected: `bronze_events = silver_snapshots`, zero missing snapshots and zero identity/hash mismatches. This proves only observed snapshot parity, not capture completeness for the session.

### 3. Reconcile quote projection and session receipt

```sql
WITH sessions(capture_session_id) AS (
    VALUES
        ('c01e0e8d59bf4cac929504710c24364e'),
        ('5a75ba2cd448478697b6c18c639dda95'),
        ('8b3d3659a20b4fd5a244311eb0be32e8'),
        ('2c564e1c981246b1862ccc3f9f7c071e'),
        ('459ec763b7a549be8801166f66fe99bb'),
        ('e91e134b97e14fa89629f5ecdfd251b0'),
        ('29910d842bcd4efbadd41be976ffffae'),
        ('c7b75011e1274a64a73a08c9e5a047b2'),
        ('310c889b8bde4cd499330ae748c51a11'),
        ('5325a8581c084d63b393b94118291d69'),
        ('447d2c487d9a4d1a8c128cdff9489408'),
        ('4614764e90754f66a67bd8721bc6143e'),
        ('fed84a065acc40808ef40e4d49058427')
),
snapshot_counts AS (
    SELECT
        capture_session_id,
        COUNT(DISTINCT capture_event_id) AS stored_snapshots,
        COUNT(*) FILTER (
            WHERE publication_asserted OR decision_eligibility_asserted
        ) AS incorrectly_asserted_snapshots
    FROM silver.native_option_chain_snapshots
    WHERE capture_session_id IN (SELECT capture_session_id FROM sessions)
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
    WHERE capture_session_id IN (SELECT capture_session_id FROM sessions)
    GROUP BY capture_session_id
)
SELECT
    ses.capture_session_id,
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
FROM sessions AS ses
LEFT JOIN silver.native_option_chain_session_receipts AS r USING (capture_session_id)
LEFT JOIN snapshot_counts AS s USING (capture_session_id)
LEFT JOIN quote_counts AS q USING (capture_session_id)
ORDER BY ses.capture_session_id;
```

Expected snapshot and quote counts equal the session receipt counts; both publication and eligibility flags remain false. The aggregates are computed independently before joining, so multiple snapshots cannot multiply the quote count.

Run this additional quote-integrity check:

```sql
WITH sessions(capture_session_id) AS (
    VALUES
        ('c01e0e8d59bf4cac929504710c24364e'),
        ('5a75ba2cd448478697b6c18c639dda95'),
        ('8b3d3659a20b4fd5a244311eb0be32e8'),
        ('2c564e1c981246b1862ccc3f9f7c071e'),
        ('459ec763b7a549be8801166f66fe99bb'),
        ('e91e134b97e14fa89629f5ecdfd251b0'),
        ('29910d842bcd4efbadd41be976ffffae'),
        ('c7b75011e1274a64a73a08c9e5a047b2'),
        ('310c889b8bde4cd499330ae748c51a11'),
        ('5325a8581c084d63b393b94118291d69'),
        ('447d2c487d9a4d1a8c128cdff9489408'),
        ('4614764e90754f66a67bd8721bc6143e'),
        ('fed84a065acc40808ef40e4d49058427')
),
quote_metrics AS (
    SELECT
        capture_session_id,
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
        ) AS rows_with_forbidden_assertions
    FROM silver.native_option_quotes
    WHERE capture_session_id IN (SELECT capture_session_id FROM sessions)
    GROUP BY capture_session_id
),
ordinal_duplicates AS (
    SELECT
        capture_session_id,
        COUNT(*) AS duplicate_snapshot_ordinals
    FROM (
        SELECT capture_session_id, capture_event_id, source_ordinal
        FROM silver.native_option_quotes
        WHERE capture_session_id IN (SELECT capture_session_id FROM sessions)
        GROUP BY capture_session_id, capture_event_id, source_ordinal
        HAVING COUNT(*) <> 1
    )
    GROUP BY capture_session_id
)
SELECT
    ses.capture_session_id,
    COALESCE(q.quote_rows, 0) AS quote_rows,
    COALESCE(q.distinct_quote_ids, 0) AS distinct_quote_ids,
    COALESCE(q.rows_missing_required_identity, 0) AS rows_missing_required_identity,
    COALESCE(q.rows_with_forbidden_assertions, 0) AS rows_with_forbidden_assertions,
    COALESCE(d.duplicate_snapshot_ordinals, 0) AS duplicate_snapshot_ordinals
FROM sessions AS ses
LEFT JOIN quote_metrics AS q USING (capture_session_id)
LEFT JOIN ordinal_duplicates AS d USING (capture_session_id)
ORDER BY ses.capture_session_id;

```

Expected: quote row count equals distinct quote IDs and the receipt's `source_observations`; all three exception counts are zero. Review `quote_received_at`, `capture_received_at`, `exchange_ts` and `trade_ts` as distinct source clocks; do not substitute one for another or impose an ordering not guaranteed by the provider contract. Do not interpret a zero mismatch count as proof of expected instrument/expiry coverage; establish that scope from the actual capture/session evidence.

### 4. Verify audit job lineage

```sql
WITH sessions(capture_session_id) AS (
    VALUES
        ('c01e0e8d59bf4cac929504710c24364e'),
        ('5a75ba2cd448478697b6c18c639dda95'),
        ('8b3d3659a20b4fd5a244311eb0be32e8'),
        ('2c564e1c981246b1862ccc3f9f7c071e'),
        ('459ec763b7a549be8801166f66fe99bb'),
        ('e91e134b97e14fa89629f5ecdfd251b0'),
        ('29910d842bcd4efbadd41be976ffffae'),
        ('c7b75011e1274a64a73a08c9e5a047b2'),
        ('310c889b8bde4cd499330ae748c51a11'),
        ('5325a8581c084d63b393b94118291d69'),
        ('447d2c487d9a4d1a8c128cdff9489408'),
        ('4614764e90754f66a67bd8721bc6143e'),
        ('fed84a065acc40808ef40e4d49058427')
),
target_jobs AS (
    SELECT DISTINCT
        ses.capture_session_id,
        r.job_id AS silver_job_id
    FROM sessions AS ses
    LEFT JOIN silver.native_option_chain_session_receipts AS r
        USING (capture_session_id)
)
SELECT
    t.capture_session_id,
    t.silver_job_id,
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
FROM target_jobs AS t
LEFT JOIN medallion_audit.jobs AS j
    ON j.job_id = t.silver_job_id
LEFT JOIN medallion_audit.job_events AS e
    ON e.job_id = j.job_id
ORDER BY t.capture_session_id, j.job_id, e.event_index;

```

Expected command: `medallion.normalize_native_option_chain@2`; parent must equal the capture-session ingestion job. The audit history must terminate in `SUCCEEDED` without a failure transition. Preserve the job ID and lineage hash in the validation evidence.

## Acceptance boundary and next stage

A pass requires source/session receipt identity, exact snapshot and quote counts, zero missing or mismatched pins, successful normalization audit, idempotent owner restart, and false publication/eligibility flags. Record the selected session, parent/Silver job IDs, SQL outputs and code revision.

This is not yet IV30/Research Gold readiness. Next, validate exact-pinned `silver.s2_surface_variants` replay against Unified Medallion Bronze and its calendar, matched-forward and rate artifacts; then validate immutable Research Gold Black-76 schedule/artifact lineage and read-only replay. Do not treat the existence of Silver rows as proof of quote completeness, a valid IV30 surface, Gold publication, strategy eligibility or PaperLoop readiness. No live order execution is authorized.

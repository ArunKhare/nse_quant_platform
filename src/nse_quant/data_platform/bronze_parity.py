from __future__ import annotations

from pathlib import Path
from typing import Any, NamedTuple

import duckdb

from nse_quant.data_platform.bronze_parquet_reader import source_identity_preserved
from nse_quant.data_platform.json_codec import is_sha256_hex, loads_strict_object, sha256_canonical, sha256_hex

DEFAULT_PAYLOAD_FORMAT = "kite_decoded_tick_json@1"
MARKET_STATE = ("market_state_snapshot", "market-state-snapshot@1", "legacy_snapshot")
_STATE_BATCH = "captured-rv-market-state-v1-"
CANDLE_FORMAT = "kite_historical_candle_json@1"
CANDLE_TABLES = {"1m": "market_candles_1m", "day": "market_candles_1d"}


def check_candle_parity(conn: duckdb.DuckDBPyConnection, session_id: str, parquet_root: Path) -> dict[str, object]:
    """Require complete single-interval candle lineage, never tick-count proxies."""
    variants = conn.execute(
        """
        SELECT source, origin_kind, payload_format, json_extract_string(decode(payload), '$.interval'),
               count(*), count(DISTINCT capture_event_id),
               count(*) FILTER (WHERE sha256(payload) IS DISTINCT FROM payload_hash
                                OR sha256(envelope_json) IS DISTINCT FROM envelope_hash)
        FROM bronze.event_variants_unified WHERE capture_session_id=? GROUP BY 1,2,3,4
        """,
        [session_id],
    ).fetchall()
    if len(variants) != 1 or variants[0][:3] != ("kite_rest_historical", "historical_import", CANDLE_FORMAT):
        raise ValueError("UNSUPPORTED_CANDLE_SESSION")
    interval, total, unique, bad = variants[0][3:]
    if interval not in CANDLE_TABLES:
        raise ValueError("UNSUPPORTED_CANDLE_INTERVAL")
    table = CANDLE_TABLES[interval]
    # Compare the recorded bytes as well as immutable event and envelope keys.
    row = conn.execute(
        f"""
        WITH raw AS (
            SELECT *,decode(payload)::JSON AS candle
            FROM bronze.event_variants_unified WHERE capture_session_id=?
        ), b AS (
            SELECT capture_event_id,envelope_hash,payload_hash,source_record_id,source,origin_kind,payload,
                   exchange_ts,received_at,candle->>'symbol',(candle->>'instrument_token')::BIGINT,
                   (candle->>'open')::DOUBLE,(candle->>'high')::DOUBLE,(candle->>'low')::DOUBLE,
                   (candle->>'close')::DOUBLE,(candle->>'volume')::BIGINT,(candle->>'oi')::BIGINT
            FROM raw
        ), s AS (
            SELECT capture_event_id,envelope_hash,payload_hash,source_record_id,source,origin_kind,source_payload,
                   candle_ts,received_at,symbol,instrument_token,open,high,low,close,volume,oi
            FROM silver.{table} WHERE capture_session_id=? AND "interval"=?
            AND publication_asserted IS FALSE AND decision_eligibility_asserted IS FALSE
        )
        SELECT (SELECT count(*) FROM silver.{table} WHERE capture_session_id=?),
               (SELECT count(DISTINCT capture_event_id) FROM s),
               (SELECT count(*) FROM (FROM b EXCEPT ALL FROM s)),
               (SELECT count(*) FROM (FROM s EXCEPT ALL FROM b))
        """,
        [session_id, session_id, interval, session_id],
    ).fetchone()
    if not row:
        raise ValueError("CANDLE_PARITY_UNAVAILABLE")
    silver, distinct, missing, extra = row
    identity = source_identity_preserved(conn, parquet_root, session_id)
    complete = total == silver > 0 and missing == extra == bad == 0
    return {
        "session_id": session_id,
        "interval": interval,
        "table": table,
        "bronze_rows": total,
        "silver_rows": silver,
        "missing": missing,
        "extra": extra,
        "parity_ok": complete,
        "duplicate_free": unique == total and distinct == silver,
        "source_identity_preserved": identity,
        "compaction_safe": complete and identity and unique == distinct == total,
    }


class _StateMember(NamedTuple):
    digest: str
    size: int
    source_ts: str
    published_at: str


def _state_manifest(conn: duckdb.DuckDBPyConnection, batch: str, job: str) -> dict[str, dict[str, Any]]:
    """Read the original import artifact, not retired staging tables or an external snapshot directory."""
    pin = batch.removeprefix(_STATE_BATCH)
    if not batch.startswith(_STATE_BATCH) or not is_sha256_hex(pin):
        raise ValueError("LEGACY_STATE_BATCH_ID")
    receipt = conn.execute(
        """
        SELECT b.input_events, a.artifact_bytes
        FROM bronze.ingest_batches b
        JOIN bronze.input_artifacts a ON b.input_file_hash=a.artifact_hash AND a.first_job_id=b.job_id
        JOIN medallion_audit.jobs j ON b.job_id=j.job_id
        WHERE b.batch_key=? AND b.job_id=? AND b.input_file_hash=?
          AND b.conflict_variants=0 AND b.inserted_variants+b.exact_retries=b.input_events
          AND j.command_name='migrate.captured_rv_market_state_snapshots@1'
          AND (SELECT e.state FROM medallion_audit.job_events e WHERE e.job_id=b.job_id
               ORDER BY e.event_index DESC LIMIT 1)='SUCCEEDED'
          AND octet_length(a.artifact_bytes) BETWEEN 1 AND 16777216
        """,
        [batch, job, pin],
    ).fetchall()
    if len(receipt) != 1 or sha256_hex(receipt[0][1]) != pin:
        raise ValueError("LEGACY_STATE_IMPORT_RECEIPT")
    manifest = loads_strict_object(receipt[0][1], max_bytes=16_777_216)
    files = manifest.get("source_files")
    if (
        manifest.get("schema_version") != "captured-rv-market-state-source-manifest@1"
        or manifest.get("decision_eligibility_asserted") is not False
        or not isinstance(files, list)
        or type(manifest.get("snapshot_count")) is not int
        or not 0 < len(files) == manifest.get("snapshot_count") == receipt[0][0] <= 10_000
    ):
        raise ValueError("LEGACY_STATE_SOURCE_MANIFEST")
    indexed: dict[str, dict[str, Any]] = {}
    for item in files:
        key = item.get("snapshot_id") if isinstance(item, dict) else None
        if not isinstance(key, str) or not key or key in indexed:
            raise ValueError("LEGACY_STATE_DUPLICATE_MANIFEST_KEY")
        indexed[key] = item
    return indexed


def legacy_state_members(
    conn: duckdb.DuckDBPyConnection, session_id: str, expected: int
) -> dict[tuple[str, str], dict[str, _StateMember]]:
    """Verify captured-RV event bytes and identity. A snapshot is evidence, never a decision grant."""
    cursor = conn.execute(
        """
        SELECT source, payload_format, origin_kind, source_record_id, capture_event_id, envelope_json,
               envelope_hash, payload, payload_hash, first_batch_key, first_job_id
        FROM bronze.event_variants_unified
        WHERE capture_session_id=? AND payload_format=? AND octet_length(payload) BETWEEN 1 AND 16777216
        """,
        [session_id, MARKET_STATE[1]],
    )
    seen: set[str] = set()
    batches: dict[tuple[str, str], dict[str, _StateMember]] = {}
    while chunk := cursor.fetchmany(8):
        for source, fmt, origin, record, event, envelope, eh, payload, ph, batch, job in chunk:
            if (source, fmt, origin) != MARKET_STATE or not isinstance(record, str) or not record or record in seen:
                raise ValueError("LEGACY_STATE_SOURCE_OR_RECORD")
            seen.add(record)
            raw = envelope.encode("utf-8")
            env = loads_strict_object(raw, max_bytes=1_048_576)
            doc = loads_strict_object(payload, max_bytes=16_777_216)
            if (
                event != sha256_canonical([source, session_id, record])
                or sha256_hex(payload) != ph
                or sha256_hex(raw) != eh
                or type(env.get("envelope_version")) is not int
                or env.get("envelope_version") != 1
                or env.get("capture_session_id") != session_id
                or env.get("source_record_id") != record
                or env.get("payload_hash") != ph
                or (env.get("source"), env.get("payload_format"), env.get("origin_kind")) != MARKET_STATE
            ):
                raise ValueError("LEGACY_STATE_EVENT_BINDING")
            if (
                doc.get("schema_version") != "market_state_v1"
                or doc.get("artifact_scope") != "live_capture_observation"
                or doc.get("run_id") != session_id
                or doc.get("snapshot_id") != record
                or doc.get("decision_eligibility_asserted") is not False
                or type(doc.get("complete")) is not bool
                or not all(isinstance(doc.get(k), str) and doc[k] for k in ("source_ts", "published_at"))
            ):
                raise ValueError("LEGACY_STATE_PAYLOAD_IDENTITY")
            if not isinstance(batch, str) or not isinstance(job, str) or not job:
                raise ValueError("LEGACY_STATE_ORIGIN_MISSING")
            batches.setdefault((batch, job), {})[record] = _StateMember(
                ph, len(payload), doc["source_ts"], doc["published_at"]
            )
    if not expected or len(seen) != expected:
        raise ValueError("LEGACY_STATE_COUNT")
    return batches


def _verify_legacy_state(conn: duckdb.DuckDBPyConnection, session_id: str, expected: int) -> None:
    for (batch, job), members in legacy_state_members(conn, session_id, expected).items():
        files = _state_manifest(conn, batch, job)
        # One import batch can span many capture sessions. Verify only this session's membership.
        for record, member in members.items():
            item = files.get(record)
            if (
                not item
                or item.get("run_id") != session_id
                or item.get("source_sha256") != member.digest
                or item.get("file_size_bytes") != member.size
                or item.get("source_ts") != member.source_ts
                or item.get("published_at") != member.published_at
                or item.get("decision_eligibility_asserted") is not False
                or item.get("measurement_name") != "spot.latest_feature.rv_1m_30"
            ):
                raise ValueError("LEGACY_STATE_MANIFEST_BINDING")


def check_snapshot_parity(conn: duckdb.DuckDBPyConnection, session_id: str) -> dict[str, int]:
    """Check non-tick payloads without counting a snapshot as a Silver tick."""
    snapshots = conn.execute(
        """
        SELECT payload_format, count(*), count(DISTINCT capture_event_id),
               count(*) FILTER (WHERE sha256(payload) IS DISTINCT FROM payload_hash
                                OR sha256(envelope_json) IS DISTINCT FROM envelope_hash)
        FROM bronze.event_variants_unified WHERE capture_session_id=? AND payload_format<>? GROUP BY 1
        """,
        [session_id, DEFAULT_PAYLOAD_FORMAT],
    ).fetchall()
    if any(count != distinct or bad for _, count, distinct, bad in snapshots):
        raise ValueError("INVALID_SNAPSHOT_BYTES_OR_EVENTS")
    counts = {fmt: n for fmt, n, _, _ in snapshots}
    if legacy := counts.get(MARKET_STATE[1], 0):
        _verify_legacy_state(conn, session_id, legacy)
    # The legacy live-option-stream projection is Bronze-only in this architecture.
    native = counts.get("native-option-chain-snapshot@1", 0)
    if not native:
        return counts
    result = conn.execute(
        """
        WITH b AS (
            SELECT capture_event_id,envelope_hash,payload_hash,source_record_id,payload
            FROM bronze.event_variants_unified
            WHERE capture_session_id=? AND payload_format='native-option-chain-snapshot@1'
        ), s AS (
            SELECT capture_event_id,envelope_hash,payload_hash,source_record_id,source_payload
            FROM silver.native_option_chain_snapshots
            WHERE capture_session_id=? AND snapshot_id=payload_hash AND publication_asserted IS FALSE
                  AND decision_eligibility_asserted IS FALSE
        ), q AS (
            SELECT capture_event_id,envelope_hash,payload_hash,source_record_id,source_ordinal
            FROM silver.native_option_quotes WHERE capture_session_id=?
        )
        SELECT r.source_snapshots,r.source_observations,
               (SELECT count(*) FROM silver.native_option_chain_snapshots WHERE capture_session_id=?),
               (SELECT count(*) FROM (FROM b EXCEPT ALL FROM s)),
               (SELECT count(*) FROM (FROM s EXCEPT ALL FROM b)),
               (SELECT count(*) FROM q),
               (SELECT count(DISTINCT (capture_event_id,source_ordinal)) FROM q),
               (SELECT count(*) FROM q ANTI JOIN s USING(capture_event_id,envelope_hash,payload_hash,source_record_id))
        FROM silver.native_option_chain_session_receipts r
        JOIN medallion_audit.capture_session_receipts a USING (capture_session_id)
        WHERE r.capture_session_id=? AND r.parent_job_id=a.ingestion_job_id
              AND r.publication_asserted IS FALSE AND r.decision_eligibility_asserted IS FALSE
        """,
        [session_id] * 5,
    ).fetchall()
    if len(result) != 1:
        raise ValueError("MISSING_NATIVE_SILVER_RECEIPT")
    total, expected_quotes, silver, missing, extra, quotes, unique, unlinked = result[0]
    if not (native == total == silver and missing == extra == unlinked == 0 and expected_quotes == quotes == unique):
        raise ValueError("NATIVE_SILVER_MISMATCH")
    return counts


def _has_column(conn: duckdb.DuckDBPyConnection, schema: str, table: str, column: str) -> bool:
    row = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.columns
        WHERE table_schema = ? AND table_name = ? AND column_name = ?
        """,
        [schema, table, column],
    ).fetchone()
    return bool(row and row[0] > 0)


def _fetchone_row(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[object] | None = None,
) -> tuple[Any, ...]:
    row = conn.execute(sql, params or []).fetchone()
    if row is None:
        raise RuntimeError("Expected aggregate row from DuckDB, got None")
    return row


def verify_session_parity(
    db_path: Path,
    session_id: str,
    payload_format: str,
    sample_limit: int = 10,
    *,
    parquet_root: Path | None = None,
) -> dict[str, object]:
    with duckdb.connect(str(db_path), read_only=True) as conn:
        return check_session_parity(
            conn, session_id, parquet_root or db_path.parent / "bronze_parquet", payload_format, sample_limit
        )


def check_session_parity(
    conn: duckdb.DuckDBPyConnection,
    session_id: str,
    parquet_root: Path,
    payload_format: str = DEFAULT_PAYLOAD_FORMAT,
    sample_limit: int = 10,
) -> dict[str, object]:
    bronze_total, bronze_distinct_events, bronze_sources = _fetchone_row(
        conn,
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT capture_event_id),
            LIST(DISTINCT source)
        FROM "bronze"."event_variants_unified"
        WHERE capture_session_id = ?
          AND payload_format = ?
        """,
        [session_id, payload_format],
    )

    silver_has_session_col = _has_column(conn, "silver", "market_observations", "capture_session_id")
    silver_has_event_col = _has_column(conn, "silver", "market_observations", "capture_event_id")

    if silver_has_session_col:
        silver_total, silver_distinct_events = _fetchone_row(
            conn,
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT capture_event_id)
            FROM "silver"."market_observations"
            WHERE capture_session_id = ?
            """,
            [session_id],
        )

        missing_in_silver = int(
            _fetchone_row(
                conn,
                """
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
            LEFT JOIN (
                SELECT DISTINCT capture_event_id
                FROM "silver"."market_observations"
                WHERE capture_session_id = ?
            ) s
              ON b.capture_event_id = s.capture_event_id
            WHERE s.capture_event_id IS NULL
            """,
                [session_id, payload_format, session_id],
            )[0]
        )

        extra_in_silver = int(
            _fetchone_row(
                conn,
                """
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT capture_event_id
                FROM "silver"."market_observations"
                WHERE capture_session_id = ?
            ) s
            LEFT JOIN (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
              ON s.capture_event_id = b.capture_event_id
            WHERE b.capture_event_id IS NULL
            """,
                [session_id, session_id, payload_format],
            )[0]
        )

        sample_missing = [
            r[0]
            for r in conn.execute(
                """
                SELECT DISTINCT b.capture_event_id
                FROM "bronze"."event_variants_unified" b
                LEFT JOIN "silver"."market_observations" s
                  ON s.capture_session_id = b.capture_session_id
                 AND s.capture_event_id = b.capture_event_id
                WHERE b.capture_session_id = ?
                  AND b.payload_format = ?
                  AND s.capture_event_id IS NULL
                LIMIT ?
                """,
                [session_id, payload_format, sample_limit],
            ).fetchall()
        ]
    elif silver_has_event_col:
        silver_total, silver_distinct_events = _fetchone_row(
            conn,
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT s.capture_event_id)
            FROM "silver"."market_observations" s
            INNER JOIN (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
              ON s.capture_event_id = b.capture_event_id
            """,
            [session_id, payload_format],
        )
        missing_in_silver = int(bronze_distinct_events) - int(silver_distinct_events)
        extra_in_silver = 0
        sample_missing = []
    else:
        raise RuntimeError("silver.market_observations lacks capture_session_id and capture_event_id columns")

    bronze_total_i = int(bronze_total or 0)
    bronze_distinct_i = int(bronze_distinct_events or 0)
    silver_total_i = int(silver_total or 0)
    silver_distinct_i = int(silver_distinct_events or 0)
    missing_i = int(missing_in_silver or 0)
    extra_i = int(extra_in_silver or 0)

    parity_ok = (
        bronze_total_i > 0
        and silver_total_i > 0
        and bronze_distinct_i == silver_distinct_i
        and missing_i == 0
        and extra_i == 0
    )

    duplicate_free = bronze_total_i == bronze_distinct_i and silver_total_i == silver_distinct_i
    try:
        identity_ok = source_identity_preserved(conn, parquet_root, session_id)
    except (ValueError, OSError, duckdb.Error):
        identity_ok = False
    return {
        "session_id": session_id,
        "payload_format": payload_format,
        "bronze_unified": {
            "rows": bronze_total_i,
            "distinct_capture_event_id": bronze_distinct_i,
            "duplicate_rows": bronze_total_i - bronze_distinct_i,
            "sources": sorted(bronze_sources or []),
        },
        "silver_market_observations": {
            "rows": silver_total_i,
            "distinct_capture_event_id": silver_distinct_i,
            "duplicate_rows": silver_total_i - silver_distinct_i,
            "scoped_by_session_column": silver_has_session_col,
        },
        "diff": {
            "missing_in_silver_distinct_events": missing_i,
            "extra_in_silver_distinct_events": extra_i,
            "sample_missing_event_ids": sample_missing,
        },
        "parity_ok": parity_ok,
        "duplicate_free": duplicate_free,
        "source_identity_preserved": identity_ok,
        "compaction_safe": parity_ok and duplicate_free and identity_ok and silver_has_session_col,
    }

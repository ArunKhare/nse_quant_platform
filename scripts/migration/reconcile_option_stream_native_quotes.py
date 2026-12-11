"""Read-only parity check for enriched option-stream and native option-chain captures.

The utility verifies exact source/owner Bronze pins and compares shared provider
quote fields for live snapshots captured in the same Kite session, timestamp,
underlying and expiry. It never writes to any database and never authorizes a
producer or sidecar cutover.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from time import perf_counter
from typing import Any

import duckdb

from nse_quant.core.settings import MedallionReconciliationSettings, get_settings
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.medallion_native_option_chain_bronze import SOURCE as NATIVE_SOURCE
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    NativeBronzeRejected,
    read_recording_owner,
)
from nse_quant.data_platform.native_option_chain_snapshot import VERSION as NATIVE_FORMAT

LEGACY_SOURCE = "kite_live_option_stream"
LEGACY_FORMAT = "live-option-stream-snapshot@2"
HISTORICAL_SOURCE = "legacy_option_stream_historical_import"
HISTORICAL_FORMAT = "legacy-option-stream-snapshot@1"
QUOTE_FIELDS = ("ltp", "bid", "ask", "volume", "oi")
INSTRUMENT_FIELDS = (
    "tradingsymbol",
    "instrument_token",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "lot_size",
)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _utc(value: object) -> str:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError("OPTION_QUOTE_CLOCK_INVALID")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("OPTION_QUOTE_CLOCK_NOT_AWARE")
    return parsed.astimezone(UTC).isoformat()


def _snapshot_key(session_id: str, snapshot: dict[str, Any], *, native: bool) -> tuple[str, str, str, str]:
    timestamp = snapshot["ts"] if native else snapshot["snapshot_ts"]
    return (
        session_id,
        _utc(timestamp),
        date.fromisoformat(str(snapshot["expiry"])).isoformat(),
        str(snapshot["underlying"]),
    )


def compare_snapshot_documents(
    legacy_document: dict[str, Any],
    native_document: dict[str, Any],
) -> list[dict[str, Any]]:
    """Compare shared source fields; derived legacy analytics are deliberately excluded."""
    legacy = legacy_document.get("snapshot")
    native = native_document.get("snapshot")
    if not isinstance(legacy, dict) or not isinstance(native, dict):
        return [{"field": "snapshot", "reason": "SNAPSHOT_OBJECT_MISSING"}]

    mismatches: list[dict[str, Any]] = []

    def compare(field: str, left: object, right: object) -> None:
        if left != right:
            mismatches.append({"field": field, "legacy": left, "native": right})

    compare("underlying", legacy.get("underlying"), native.get("underlying"))
    compare("expiry", str(legacy.get("expiry")), str(native.get("expiry")))
    try:
        compare("snapshot_ts", _utc(legacy.get("snapshot_ts")), _utc(native.get("ts")))
    except (TypeError, ValueError):
        mismatches.append({"field": "snapshot_ts", "reason": "INVALID_OR_NAIVE_CLOCK"})
    compare("spot", legacy.get("spot"), native.get("spot"))

    legacy_rows = legacy.get("rows")
    native_quotes = native.get("quotes")
    if not isinstance(legacy_rows, list) or not isinstance(native_quotes, list):
        return mismatches + [{"field": "quotes", "reason": "QUOTE_LIST_MISSING"}]

    legacy_by_token: dict[int, dict[str, Any]] = {}
    native_by_token: dict[int, dict[str, Any]] = {}
    for row in legacy_rows:
        if not isinstance(row, dict) or type(row.get("instrument_token")) is not int:
            mismatches.append({"field": "legacy.instrument_token", "reason": "INVALID_OR_MISSING"})
            continue
        token = row["instrument_token"]
        if token in legacy_by_token:
            mismatches.append({"field": "legacy.instrument_token", "token": token, "reason": "DUPLICATE"})
        legacy_by_token[token] = row
    for quote in native_quotes:
        instrument = quote.get("instrument") if isinstance(quote, dict) else None
        token = instrument.get("instrument_token") if isinstance(instrument, dict) else None
        if type(token) is not int:
            mismatches.append({"field": "native.instrument_token", "reason": "INVALID_OR_MISSING"})
            continue
        if token in native_by_token:
            mismatches.append({"field": "native.instrument_token", "token": token, "reason": "DUPLICATE"})
        native_by_token[token] = quote

    legacy_tokens, native_tokens = set(legacy_by_token), set(native_by_token)
    for token in sorted(legacy_tokens - native_tokens):
        mismatches.append({"field": "quotes", "token": token, "reason": "MISSING_NATIVE_QUOTE"})
    for token in sorted(native_tokens - legacy_tokens):
        mismatches.append({"field": "quotes", "token": token, "reason": "NATIVE_ONLY_QUOTE"})

    for token in sorted(legacy_tokens & native_tokens):
        row = legacy_by_token[token]
        quote = native_by_token[token]
        instrument = quote["instrument"]
        try:
            compare(
                f"quotes[{token}].ts",
                _utc(row.get("ts")),
                _utc(native.get("ts")),
            )
        except (TypeError, ValueError):
            mismatches.append({"field": f"quotes[{token}].ts", "reason": "INVALID_OR_NAIVE_CLOCK"})
        compare(f"quotes[{token}].underlying", row.get("underlying"), native.get("underlying"))
        compare(f"quotes[{token}].expiry", str(row.get("expiry")), str(native.get("expiry")))
        compare(f"quotes[{token}].spot", row.get("spot"), native.get("spot"))
        for field in INSTRUMENT_FIELDS:
            legacy_value = row.get(field)
            native_value = instrument.get(field)
            if field == "expiry":
                legacy_value = str(legacy_value)
            compare(f"quotes[{token}].instrument.{field}", legacy_value, native_value)
        for field in QUOTE_FIELDS:
            compare(f"quotes[{token}].{field}", row.get(field), quote.get(field))

        # payload_json is the normalized tick-state mapping, not the original
        # decoded provider tick. Compare its clocks only when actually present.
        payload_json = row.get("payload_json")
        if payload_json:
            try:
                tick_state = json.loads(payload_json)
            except (TypeError, json.JSONDecodeError):
                mismatches.append({"field": f"quotes[{token}].payload_json", "reason": "INVALID_JSON"})
                continue
            if not isinstance(tick_state, dict):
                mismatches.append({"field": f"quotes[{token}].payload_json", "reason": "NOT_AN_OBJECT"})
                continue
            for field in ("exchange_ts", "trade_ts", "received_at"):
                tick_clock = tick_state.get(field)
                native_clock = quote.get(field)
                if tick_clock is not None:
                    try:
                        compare(
                            f"quotes[{token}].{field}",
                            _utc(tick_clock),
                            _utc(native_clock),
                        )
                    except (TypeError, ValueError):
                        mismatches.append({"field": f"quotes[{token}].{field}", "reason": "INVALID_OR_MISSING_CLOCK"})

    return mismatches


def _read_legacy(
    path: Path,
    *,
    duckdb_threads: int,
    duckdb_memory_limit: str,
    metrics: dict[str, float | int] | None = None,
) -> tuple[dict[tuple[str, str, str, str], dict[str, Any]], int]:
    read_started = perf_counter()
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError(f"OPTION_STREAM_SOURCE_BRONZE_NOT_FOUND:{path}")
    try:
        from migration.build_option_stream_silver import read_bronze_payload
    except ModuleNotFoundError:
        try:
            from scripts.migration.build_option_stream_silver import read_bronze_payload
        except ModuleNotFoundError:
            from build_option_stream_silver import read_bronze_payload

    inventory: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    historical_count = 0
    with duckdb.connect(str(path), read_only=True) as conn:
        conn.execute(f"SET threads = {duckdb_threads}")
        conn.execute(f"SET memory_limit = '{duckdb_memory_limit}'")
        conn.execute("BEGIN TRANSACTION")
        BronzeEventStore(conn).verify_target()
        scan_started = perf_counter()
        rows = conn.execute(
            """
            SELECT e.capture_event_id, e.envelope_hash, e.payload_hash,
                   e.capture_session_id, e.payload, b.batch_fingerprint,
                   e.source, e.payload_format, e.origin_kind, e.envelope_json,
                   e.first_batch_key, e.first_job_id, e.recorded_at,
                   e.ingest_sequence, b.committed_at
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            WHERE (e.source=? AND e.payload_format=? AND e.origin_kind='live_provider')
               OR (e.source=? AND e.payload_format=? AND e.origin_kind='historical_import')
            ORDER BY e.ingest_sequence, e.capture_event_id
            """,
            [LEGACY_SOURCE, LEGACY_FORMAT, HISTORICAL_SOURCE, HISTORICAL_FORMAT],
        ).fetchall()
        scan_seconds = perf_counter() - scan_started
        payload_verification_started = perf_counter()
        live_verified_count = 0
        for row in rows:
            (
                event_id,
                envelope_hash,
                snapshot_id,
                session_id,
                payload_value,
                fingerprint,
                source,
                fmt,
                origin,
                envelope_json,
                source_batch_key,
                source_first_job_id,
                source_recorded_at,
                source_ingest_sequence,
                source_batch_committed_at,
            ) = row
            if origin == "historical_import":
                historical_count += 1
                continue
            if source != LEGACY_SOURCE or fmt != LEGACY_FORMAT:
                raise ValueError("OPTION_STREAM_LIVE_SOURCE_CONTRACT_MISMATCH")
            provisional = json.loads(bytes(payload_value))
            source_label = provisional.get("source_label")
            if not isinstance(source_label, str):
                raise ValueError("OPTION_STREAM_SOURCE_LABEL_MISSING")
            payload = read_bronze_payload(
                conn,
                source_label=source_label,
                snapshot_id=str(snapshot_id),
                capture_event_id=str(event_id),
                envelope_hash=str(envelope_hash),
                expected_recording_fingerprint=str(fingerprint),
            )
            document = json.loads(payload)
            snapshot = document.get("snapshot")
            if not isinstance(snapshot, dict):
                raise ValueError("OPTION_STREAM_SNAPSHOT_MISSING")
            key = _snapshot_key(str(session_id), snapshot, native=False)
            if key in inventory:
                raise ValueError("OPTION_STREAM_DUPLICATE_SNAPSHOT_KEY")
            inventory[key] = {
                "capture_event_id": str(event_id),
                "envelope_hash": str(envelope_hash),
                "snapshot_id": str(snapshot_id),
                "recording_fingerprint": str(fingerprint),
                "document_bytes": payload,
                "envelope_json": str(envelope_json),
                "source_batch_key": str(source_batch_key),
                "source_first_job_id": str(source_first_job_id),
                "source_recorded_at": source_recorded_at,
                "source_ingest_sequence": int(source_ingest_sequence),
                "source_batch_committed_at": source_batch_committed_at,
                "document": document,
            }
            live_verified_count += 1
        payload_verification_seconds = perf_counter() - payload_verification_started
        conn.execute("COMMIT")
    if metrics is not None:
        metrics.update(
            {
                "rows_scanned": len(rows),
                "live_recordings_verified": live_verified_count,
                "historical_recordings_excluded": historical_count,
                "scan_seconds": round(scan_seconds, 6),
                "payload_verification_seconds": round(payload_verification_seconds, 6),
                "total_seconds": round(perf_counter() - read_started, 6),
            }
        )
    return inventory, historical_count


def _read_native(
    conn: duckdb.DuckDBPyConnection,
    *,
    progress_interval: int = 1_000,
) -> tuple[
    dict[tuple[str, str, str, str], dict[str, Any]],
    list[dict[str, Any]],
    dict[str, int | float],
]:
    read_started = perf_counter()
    query_started = perf_counter()
    rows = conn.execute(
        """
        SELECT capture_event_id, envelope_hash, ingest_sequence, source,
               capture_session_id, source_record_id, received_at, recorded_at,
               exchange_ts, payload, payload_hash, payload_format, origin_kind,
               envelope_json, first_batch_key, first_job_id
        FROM bronze.event_variants
        WHERE source=? AND payload_format=? AND origin_kind='live_provider'
        ORDER BY ingest_sequence, capture_event_id
        """,
        [NATIVE_SOURCE, NATIVE_FORMAT],
    ).fetchall()
    query_seconds = perf_counter() - query_started
    validation_started = perf_counter()
    inventory: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    recording_errors: dict[tuple[str, str], dict[str, Any]] = {}
    validation_cache: dict[str, Any] = {"sessions": {}, "segments": {}}
    event_id_counts: dict[str, int] = {}
    for raw_row in rows:
        event_id = str(raw_row[0])
        event_id_counts[event_id] = event_id_counts.get(event_id, 0) + 1
    for row_number, event_row in enumerate(rows, start=1):
        event_id = str(event_row[0])
        envelope_hash = str(event_row[1])
        session_id = str(event_row[4])
        snapshot_id = str(event_row[10])
        if event_id_counts[event_id] != 1:
            exc = NativeBronzeRejected("NATIVE_BRONZE_EVENT_MISSING_OR_CONFLICTED")
            error_key = (session_id, str(exc))
            error_entry = recording_errors.setdefault(
                error_key,
                {
                    "session": session_id,
                    "reason": str(exc),
                    "rejected_count": 0,
                    "sample_events": [],
                },
            )
            error_entry["rejected_count"] += 1
            if len(error_entry["sample_events"]) < 20:
                error_entry["sample_events"].append(
                    {"capture_event_id": event_id, "envelope_hash": envelope_hash}
                )
            if progress_interval > 0 and row_number % progress_interval == 0:
                print(
                    json.dumps(
                        {
                            "event": "NATIVE_RECONCILIATION_PROGRESS",
                            "recordings_examined": row_number,
                            "recordings_total": len(rows),
                            "accepted": len(inventory),
                            "rejected": sum(item["rejected_count"] for item in recording_errors.values()),
                            "sessions_checked": len(validation_cache["sessions"]),
                            "segments_checked": len(validation_cache["segments"]),
                        },
                        sort_keys=True,
                    ),
                    file=sys.stderr,
                    flush=True,
                )
            continue
        payload_value = event_row[9]
        provisional = json.loads(bytes(payload_value))
        source_label = provisional.get("source_label")
        if not isinstance(source_label, str):
            raise ValueError("NATIVE_OPTION_CHAIN_SOURCE_LABEL_MISSING")
        try:
            _fingerprint, verified_payload = read_recording_owner(
                conn,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=event_id,
                envelope_hash=envelope_hash,
                validation_cache=validation_cache,
                event_row=event_row,
            )
        except NativeBronzeRejected as exc:
            # Never bypass native lineage verification. Preserve the rejected
            # event as explicit failed evidence and continue auditing peers.
            error_key = (str(session_id), str(exc))
            error_entry = recording_errors.setdefault(
                error_key,
                {
                    "session": str(session_id),
                    "reason": str(exc),
                    "rejected_count": 0,
                    "sample_events": [],
                },
            )
            error_entry["rejected_count"] += 1
            if len(error_entry["sample_events"]) < 20:
                error_entry["sample_events"].append(
                    {
                        "capture_event_id": str(event_id),
                        "envelope_hash": str(envelope_hash),
                    }
                )
            if progress_interval > 0 and row_number % progress_interval == 0:
                print(
                    json.dumps(
                        {
                            "event": "NATIVE_RECONCILIATION_PROGRESS",
                            "recordings_examined": row_number,
                            "recordings_total": len(rows),
                            "accepted": len(inventory),
                            "rejected": sum(item["rejected_count"] for item in recording_errors.values()),
                            "sessions_checked": len(validation_cache["sessions"]),
                            "segments_checked": len(validation_cache["segments"]),
                        },
                        sort_keys=True,
                    ),
                    file=sys.stderr,
                    flush=True,
                )
            continue
        document = json.loads(verified_payload)
        snapshot = document.get("snapshot")
        if not isinstance(snapshot, dict):
            raise ValueError("NATIVE_OPTION_CHAIN_SNAPSHOT_MISSING")
        key = _snapshot_key(str(session_id), snapshot, native=True)
        if key in inventory:
            raise ValueError("NATIVE_OPTION_CHAIN_DUPLICATE_SNAPSHOT_KEY")
        inventory[key] = {
            "capture_event_id": str(event_id),
            "envelope_hash": str(envelope_hash),
            "snapshot_id": str(snapshot_id),
            "document": document,
        }
        if progress_interval > 0 and row_number % progress_interval == 0:
            print(
                json.dumps(
                    {
                        "event": "NATIVE_RECONCILIATION_PROGRESS",
                        "recordings_examined": row_number,
                        "recordings_total": len(rows),
                        "accepted": len(inventory),
                        "rejected": sum(item["rejected_count"] for item in recording_errors.values()),
                        "sessions_checked": len(validation_cache["sessions"]),
                        "segments_checked": len(validation_cache["segments"]),
                    },
                    sort_keys=True,
                ),
                file=sys.stderr,
                flush=True,
            )
    cache_stats = validation_cache.get("stats", {})
    stats = {
        "recordings_examined": len(rows),
        "event_rows_preloaded": len(rows),
        "per_event_event_row_queries_avoided": len(rows),
        "ambiguous_event_id_count": sum(count > 1 for count in event_id_counts.values()),
        "recordings_rejected": sum(item["rejected_count"] for item in recording_errors.values()),
        "sessions_checked": len(validation_cache["sessions"]),
        "sessions_rejected": sum("error" in item for item in validation_cache["sessions"].values()),
        "segments_checked": len(validation_cache["segments"]),
        "segments_rejected": sum("error" in item for item in validation_cache["segments"].values()),
        "session_cache_hits": int(cache_stats.get("session_cache_hits", 0)),
        "session_cache_misses": int(cache_stats.get("session_cache_misses", 0)),
        "segment_cache_hits": int(cache_stats.get("segment_cache_hits", 0)),
        "segment_cache_misses": int(cache_stats.get("segment_cache_misses", 0)),
        "query_seconds": round(query_seconds, 6),
        "validation_seconds": round(perf_counter() - validation_started, 6),
        "total_seconds": round(perf_counter() - read_started, 6),
    }
    return inventory, list(recording_errors.values()), stats


def _verify_migration_receipt(
    conn: duckdb.DuckDBPyConnection,
    legacy: dict[str, Any],
) -> None:
    receipts = conn.execute(
        """
        SELECT source_batch_key, source_batch_fingerprint, source_first_job_id,
               source_recorded_at, source_ingest_sequence, source_batch_committed_at,
               target_batch_key, target_batch_fingerprint, target_first_job_id, status
        FROM medallion_audit.option_stream_bronze_migrations
        WHERE source_capture_event_id=? AND source_envelope_hash=?
        """,
        [legacy["capture_event_id"], legacy["envelope_hash"]],
    ).fetchall()
    if len(receipts) != 1 or receipts[0][9] not in {"MIGRATED", "EXACT_RETRY"}:
        raise ValueError("OPTION_STREAM_OWNER_MIGRATION_RECEIPT_MISSING_OR_INVALID")
    (
        source_batch_key,
        source_fingerprint,
        source_first_job_id,
        source_recorded_at,
        source_sequence,
        source_batch_committed_at,
        target_batch_key,
        target_fingerprint,
        target_job_id,
        _status,
    ) = receipts[0]
    if (
        source_batch_key != legacy["source_batch_key"]
        or source_fingerprint != legacy["recording_fingerprint"]
        or source_first_job_id != legacy["source_first_job_id"]
        or source_recorded_at != legacy["source_recorded_at"]
        or source_sequence != legacy["source_ingest_sequence"]
        or source_batch_committed_at != legacy["source_batch_committed_at"]
    ):
        raise ValueError("OPTION_STREAM_OWNER_MIGRATION_SOURCE_LINEAGE_MISMATCH")
    target = conn.execute(
        """
        SELECT e.payload, e.envelope_json, e.first_batch_key, e.first_job_id,
               b.batch_fingerprint, e.source, e.payload_format, e.origin_kind
        FROM bronze.event_variants e
        JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
        WHERE e.capture_event_id=? AND e.envelope_hash=?
        LIMIT 2
        """,
        [legacy["capture_event_id"], legacy["envelope_hash"]],
    ).fetchall()
    if (
        len(target) != 1
        or bytes(target[0][0]) != legacy["document_bytes"]
        or target[0][1] != legacy["envelope_json"]
        or target[0][2] != target_batch_key
        or target[0][3] != target_job_id
        or target[0][4] != target_fingerprint
        or target[0][4] != legacy["recording_fingerprint"]
        or target[0][5] != LEGACY_SOURCE
        or target[0][6] != LEGACY_FORMAT
        or target[0][7] != "live_provider"
    ):
        raise ValueError("OPTION_STREAM_OWNER_MIGRATION_TARGET_MISMATCH")


def _verify_migration_receipts_batch(
    conn: duckdb.DuckDBPyConnection,
    legacy_items: list[tuple[tuple[str, str, str, str], dict[str, Any]]],
    *,
    batch_size: int,
) -> tuple[list[dict[str, str]], int, int]:
    """Verify receipt and target-event lineage with bounded set-based queries.

    The old implementation issued two SQL queries per matched snapshot. This
    implementation performs two queries per bounded batch while preserving
    exact cardinality and field/hash checks for every requested event.
    """
    if batch_size < 1:
        raise ValueError("MIGRATION_RECEIPT_BATCH_SIZE_INVALID")

    errors: list[dict[str, str]] = []
    receipt_query_batches = 0
    target_query_batches = 0

    for offset in range(0, len(legacy_items), batch_size):
        batch = legacy_items[offset : offset + batch_size]
        values_sql = ",".join("(?, ?)" for _ in batch)
        parameters: list[str] = []
        for _key, legacy in batch:
            parameters.extend([str(legacy["capture_event_id"]), str(legacy["envelope_hash"])])

        requested = (
            "WITH requested(capture_event_id, envelope_hash) AS "
            f"(VALUES {values_sql}) "
        )
        receipts_by_pin: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        receipt_rows = conn.execute(
            requested
            + """
            SELECT r.source_capture_event_id, r.source_envelope_hash,
                   r.source_batch_key, r.source_batch_fingerprint, r.source_first_job_id,
                   r.source_recorded_at, r.source_ingest_sequence, r.source_batch_committed_at,
                   r.target_batch_key, r.target_batch_fingerprint, r.target_first_job_id, r.status
            FROM medallion_audit.option_stream_bronze_migrations r
            JOIN requested q
              ON q.capture_event_id=r.source_capture_event_id
             AND q.envelope_hash=r.source_envelope_hash
            """,
            parameters,
        ).fetchall()
        receipt_query_batches += 1
        for row in receipt_rows:
            pin = (str(row[0]), str(row[1]))
            receipts_by_pin.setdefault(pin, []).append(tuple(row[2:]))

        targets_by_pin: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        target_rows = conn.execute(
            requested
            + """
            SELECT e.capture_event_id, e.envelope_hash, e.payload, e.envelope_json,
                   e.first_batch_key, e.first_job_id, b.batch_fingerprint,
                   e.source, e.payload_format, e.origin_kind
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            JOIN requested q
              ON q.capture_event_id=e.capture_event_id
             AND q.envelope_hash=e.envelope_hash
            """,
            parameters,
        ).fetchall()
        target_query_batches += 1
        for row in target_rows:
            pin = (str(row[0]), str(row[1]))
            targets_by_pin.setdefault(pin, []).append(tuple(row[2:]))

        for key, legacy in batch:
            pin = (str(legacy["capture_event_id"]), str(legacy["envelope_hash"]))
            receipts = receipts_by_pin.get(pin, [])
            if len(receipts) != 1 or receipts[0][9] not in {"MIGRATED", "EXACT_RETRY"}:
                errors.append(
                    {
                        "session": key[0],
                        "timestamp": key[1],
                        "reason": "OPTION_STREAM_OWNER_MIGRATION_RECEIPT_MISSING_OR_INVALID",
                    }
                )
                continue

            (
                source_batch_key,
                source_fingerprint,
                source_first_job_id,
                source_recorded_at,
                source_sequence,
                source_batch_committed_at,
                target_batch_key,
                target_fingerprint,
                target_job_id,
                _status,
            ) = receipts[0]
            if (
                source_batch_key != legacy["source_batch_key"]
                or source_fingerprint != legacy["recording_fingerprint"]
                or source_first_job_id != legacy["source_first_job_id"]
                or source_recorded_at != legacy["source_recorded_at"]
                or source_sequence != legacy["source_ingest_sequence"]
                or source_batch_committed_at != legacy["source_batch_committed_at"]
            ):
                errors.append(
                    {
                        "session": key[0],
                        "timestamp": key[1],
                        "reason": "OPTION_STREAM_OWNER_MIGRATION_SOURCE_LINEAGE_MISMATCH",
                    }
                )
                continue

            targets = targets_by_pin.get(pin, [])
            if (
                len(targets) != 1
                or bytes(targets[0][0]) != legacy["document_bytes"]
                or targets[0][1] != legacy["envelope_json"]
                or targets[0][2] != target_batch_key
                or targets[0][3] != target_job_id
                or targets[0][4] != target_fingerprint
                or targets[0][4] != legacy["recording_fingerprint"]
                or targets[0][5] != LEGACY_SOURCE
                or targets[0][6] != LEGACY_FORMAT
                or targets[0][7] != "live_provider"
            ):
                errors.append(
                    {
                        "session": key[0],
                        "timestamp": key[1],
                        "reason": "OPTION_STREAM_OWNER_MIGRATION_TARGET_MISMATCH",
                    }
                )

    return errors, receipt_query_batches, target_query_batches


def reconcile(
    source_path: Path,
    owner_path: Path,
    *,
    duckdb_threads: int = 4,
    duckdb_memory_limit: str = "2GB",
    progress_interval: int = 1_000,
    receipt_batch_size: int = 250,
) -> dict[str, Any]:
    total_started = perf_counter()
    effective = MedallionReconciliationSettings(
        duckdb_threads=duckdb_threads,
        duckdb_memory_limit=duckdb_memory_limit,
        progress_interval=progress_interval,
        receipt_batch_size=receipt_batch_size,
    )
    legacy_metrics: dict[str, float | int] = {}
    legacy_inventory, historical_count = _read_legacy(
        source_path,
        duckdb_threads=effective.duckdb_threads,
        duckdb_memory_limit=effective.duckdb_memory_limit,
        metrics=legacy_metrics,
    )
    if owner_path.is_symlink() or not owner_path.is_file():
        raise FileNotFoundError(f"UNIFIED_MEDALLION_DB_NOT_FOUND:{owner_path}")
    with duckdb.connect(str(owner_path), read_only=True) as owner:
        owner.execute(f"SET threads = {effective.duckdb_threads}")
        owner.execute(f"SET memory_limit = '{effective.duckdb_memory_limit}'")
        owner.execute("BEGIN TRANSACTION")
        BronzeEventStore(owner).verify_target()
        native_inventory, native_recording_errors, native_validation_stats = _read_native(
            owner,
            progress_interval=effective.progress_interval,
        )
        matching_started = perf_counter()
        matched = sorted(set(legacy_inventory) & set(native_inventory))
        missing_native = sorted(set(legacy_inventory) - set(native_inventory))
        native_only = sorted(set(native_inventory) - set(legacy_inventory))
        matching_seconds = perf_counter() - matching_started
        mismatches: list[dict[str, Any]] = []
        migration_errors: list[dict[str, str]] = []
        receipt_started = perf_counter()
        matched_legacy_items = [
            (key, legacy)
            for key, legacy in legacy_inventory.items()
            if key in native_inventory
        ]
        migration_receipts_checked = len(matched_legacy_items)
        (
            migration_errors,
            receipt_query_batches,
            target_query_batches,
        ) = _verify_migration_receipts_batch(
            owner,
            matched_legacy_items,
            batch_size=effective.receipt_batch_size,
        )
        receipt_seconds = perf_counter() - receipt_started
        comparison_started = perf_counter()
        for key, legacy in legacy_inventory.items():
            native = native_inventory.get(key)
            if native is None:
                continue
            mismatches.extend(
                {
                    "session": key[0],
                    "timestamp": key[1],
                    "expiry": key[2],
                    "underlying": key[3],
                    **item,
                }
                for item in compare_snapshot_documents(legacy["document"], native["document"])
            )
        comparison_seconds = perf_counter() - comparison_started
        owner.execute("COMMIT")

    complete = (
        bool(legacy_inventory)
        and not missing_native
        and not native_only
        and not migration_errors
        and not native_recording_errors
        and not mismatches
    )
    report: dict[str, Any] = {
        "schema_version": "option-stream-native-quote-reconciliation@5",
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "PASS" if complete else "FAIL",
        "legacy_live_snapshot_count": len(legacy_inventory),
        "native_snapshot_count": len(native_inventory),
        "matched_snapshot_count": len(matched),
        "missing_native_snapshots": [
            {"session": key[0], "timestamp": key[1], "expiry": key[2], "underlying": key[3]} for key in missing_native
        ],
        "native_only_snapshot_count": len(native_only),
        "native_only_snapshots": [
            {"session": key[0], "timestamp": key[1], "expiry": key[2], "underlying": key[3]} for key in native_only
        ],
        "historical_legacy_events_excluded": historical_count,
        "derived_fields_excluded_from_provider_parity": ["iv", "delta", "gamma", "vega", "theta", "quote_status"],
        "migration_receipt_errors": migration_errors,
        "native_recording_errors": native_recording_errors,
        "native_recording_validation": native_validation_stats,
        "reconciliation_counts": {
            "legacy_rows_scanned": int(legacy_metrics.get("rows_scanned", 0)),
            "legacy_live_recordings_verified": int(legacy_metrics.get("live_recordings_verified", 0)),
            "migration_receipts_checked": migration_receipts_checked,
            "migration_receipt_query_batches": receipt_query_batches,
            "migration_target_query_batches": target_query_batches,
            "quote_comparisons_completed": len(matched),
            "quote_field_mismatches": len(mismatches),
        },
        "reconciliation_timings_seconds": {
            "legacy_scan": float(legacy_metrics.get("scan_seconds", 0.0)),
            "legacy_payload_verification": float(legacy_metrics.get("payload_verification_seconds", 0.0)),
            "legacy_total": float(legacy_metrics.get("total_seconds", 0.0)),
            "native_query": float(native_validation_stats.get("query_seconds", 0.0)),
            "native_validation": float(native_validation_stats.get("validation_seconds", 0.0)),
            "native_total": float(native_validation_stats.get("total_seconds", 0.0)),
            "inventory_matching": round(matching_seconds, 6),
            "migration_receipt_verification": round(receipt_seconds, 6),
            "quote_comparison": round(comparison_seconds, 6),
            "total": round(perf_counter() - total_started, 6),
        },
        "reconciliation_resources": {
            "duckdb_threads": effective.duckdb_threads,
            "duckdb_memory_limit": effective.duckdb_memory_limit,
            "progress_interval": effective.progress_interval,
            "receipt_batch_size": effective.receipt_batch_size,
        },
        "quote_field_mismatches": mismatches,
        "sidecar_retirement_authorized": False,
        "producer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    canonical = json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    report["report_sha256"] = _sha(canonical)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--option-stream-bronze-db", type=Path, required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--threads", type=int, help="Override medallion.reconciliation.duckdb_threads")
    parser.add_argument("--memory-limit", help="Override medallion.reconciliation.duckdb_memory_limit")
    parser.add_argument("--progress-every", type=int, help="Override medallion.reconciliation.progress_interval")
    parser.add_argument(
        "--receipt-batch-size",
        type=int,
        help="Override medallion.reconciliation.receipt_batch_size",
    )
    args = parser.parse_args(argv)
    requested_source = args.option_stream_bronze_db.expanduser()
    requested_owner = args.owner_db.expanduser()
    output = args.output.expanduser()
    if requested_source.is_symlink() or requested_owner.is_symlink() or output.is_symlink():
        parser.error("Database and output paths must not be symlinks")
    source_path, owner_path = requested_source.resolve(), requested_owner.resolve()
    if source_path == owner_path or output.resolve() in {source_path, owner_path}:
        parser.error("Source, owner and output paths must be distinct")
    configured = get_settings().medallion.reconciliation
    effective = MedallionReconciliationSettings(
        duckdb_threads=args.threads if args.threads is not None else configured.duckdb_threads,
        duckdb_memory_limit=args.memory_limit if args.memory_limit is not None else configured.duckdb_memory_limit,
        progress_interval=args.progress_every if args.progress_every is not None else configured.progress_interval,
        receipt_batch_size=(
            args.receipt_batch_size
            if args.receipt_batch_size is not None
            else configured.receipt_batch_size
        ),
    )
    report = reconcile(
        source_path,
        owner_path,
        duckdb_threads=effective.duckdb_threads,
        duckdb_memory_limit=effective.duckdb_memory_limit,
        progress_interval=effective.progress_interval,
        receipt_batch_size=effective.receipt_batch_size,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())

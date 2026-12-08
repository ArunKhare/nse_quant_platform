"""Reconcile option-stream Bronze sidecars against the unified Medallion Bronze store.

All databases are opened read-only. The report is an acceptance artifact, not a
cutover command: it never changes source or target stores and never retires a
writer or sidecar.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze import BronzeEventStore

LIVE_SOURCE = "kite_live_option_stream"
HISTORICAL_SOURCE = "legacy_option_stream_historical_import"
LIVE_FORMAT = "live-option-stream-snapshot@2"
HISTORICAL_FORMAT = "legacy-option-stream-snapshot@1"
EVENT_FIELDS = (
    "payload_hash",
    "source",
    "capture_session_id",
    "source_record_id",
    "received_at",
    "exchange_ts",
    "payload_format",
    "origin_kind",
    "envelope_json",
    "payload_sha256",
    "batch_fingerprint",
)


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")



def _instant(value: Any) -> str | None:
    if value is None:
        return None
    if not hasattr(value, "tzinfo") or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("BRONZE_TIMESTAMP_NOT_TIMEZONE_AWARE")
    return value.astimezone(UTC).isoformat()


def _validate_event_integrity(
    *,
    capture_event_id: str,
    envelope_hash: str,
    source: str,
    capture_session_id: str,
    source_record_id: str,
    received_at: Any,
    exchange_ts: Any,
    payload_format: str,
    origin_kind: str,
    envelope_json: str,
    payload: bytes,
    payload_hash: str,
) -> None:
    payload_digest = _sha(payload)
    if payload_hash != payload_digest:
        raise ValueError(f"BRONZE_PAYLOAD_HASH_INVALID:{capture_event_id}")
    expected_event_id = _sha(
        json.dumps(
            [source, capture_session_id, source_record_id],
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )
    if capture_event_id != expected_event_id:
        raise ValueError(f"BRONZE_CAPTURE_EVENT_ID_INVALID:{capture_event_id}")
    try:
        envelope = json.loads(envelope_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"BRONZE_ENVELOPE_JSON_INVALID:{capture_event_id}") from exc
    expected_fields = {
        "envelope_version": 1,
        "source": source,
        "capture_session_id": capture_session_id,
        "source_record_id": source_record_id,
        "received_at": _instant(received_at),
        "payload_hash": payload_digest,
        "payload_format": payload_format,
        "origin_kind": origin_kind,
        "exchange_ts": _instant(exchange_ts),
    }
    if (
        not isinstance(envelope, dict)
        or any(envelope.get(key) != value for key, value in expected_fields.items())
        or "provider_event_id" not in envelope
        or "instrument_ref" not in envelope
        or json.dumps(
            envelope, sort_keys=True, separators=(",", ":"), allow_nan=False
        ) != envelope_json
    ):
        raise ValueError(f"BRONZE_ENVELOPE_CONTENT_INVALID:{capture_event_id}")
    if envelope_hash != _sha(envelope_json.encode("utf-8")):
        raise ValueError(f"BRONZE_ENVELOPE_HASH_INVALID:{capture_event_id}")


def _verify_batch_fingerprints(
    conn: duckdb.DuckDBPyConnection, batch_keys: set[str], *, label: str
) -> None:
    for batch_key in sorted(batch_keys):
        batch = conn.execute(
            """
            SELECT batch_fingerprint, input_file_hash, input_events,
                   inserted_variants, exact_retries, conflict_variants
            FROM bronze.ingest_batches WHERE batch_key=?
            """,
            [batch_key],
        ).fetchone()
        if batch is None:
            raise ValueError(f"{label}_BATCH_MISSING:{batch_key}")
        artifact = conn.execute(
            "SELECT artifact_bytes FROM bronze.input_artifacts WHERE artifact_hash=?",
            [batch[1]],
        ).fetchone()
        if artifact is None:
            raise ValueError(f"{label}_BATCH_ARTIFACT_MISSING:{batch_key}")
        artifact_bytes = bytes(artifact[0])
        artifact_hash = _sha(artifact_bytes)
        if artifact_hash != batch[1]:
            raise ValueError(f"{label}_BATCH_ARTIFACT_HASH_INVALID:{batch_key}")
        event_rows = conn.execute(
            """
            SELECT capture_event_id, envelope_hash
            FROM bronze.event_variants
            WHERE first_batch_key=?
            ORDER BY ingest_sequence, capture_event_id, envelope_hash
            """,
            [batch_key],
        ).fetchall()
        if int(batch[2]) != len(event_rows):
            raise ValueError(f"{label}_BATCH_EVENT_SET_INCOMPLETE:{batch_key}")
        if int(batch[3]) + int(batch[4]) + int(batch[5]) != int(batch[2]):
            raise ValueError(f"{label}_BATCH_ACCOUNTING_INVALID:{batch_key}")
        expected = _sha(
            json.dumps(
                {
                    "input_file_hash": artifact_hash,
                    "events": [(row[0], row[1]) for row in event_rows],
                },
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        )
        if expected != batch[0]:
            raise ValueError(f"{label}_BATCH_FINGERPRINT_INVALID:{batch_key}")


def _read_inventory(path: Path) -> dict[tuple[str, str], dict[str, Any]]:
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError(f"OPTION_STREAM_SOURCE_BRONZE_NOT_FOUND:{path}")
    with duckdb.connect(str(path), read_only=True) as conn:
        BronzeEventStore(conn).verify_target()
        rows = conn.execute(
            """
            SELECT e.capture_event_id, e.envelope_hash, e.payload_hash, e.source,
                   e.capture_session_id, e.source_record_id, e.received_at,
                   e.exchange_ts, e.payload_format, e.origin_kind, e.envelope_json,
                   e.payload, b.batch_fingerprint, e.recorded_at, e.ingest_sequence,
                   b.committed_at, e.first_batch_key, e.first_job_id
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            WHERE (e.source=? AND e.payload_format=? AND e.origin_kind='live_provider')
               OR (e.source=? AND e.payload_format=? AND e.origin_kind='historical_import')
            ORDER BY e.ingest_sequence, e.capture_event_id, e.envelope_hash
            """,
            [LIVE_SOURCE, LIVE_FORMAT, HISTORICAL_SOURCE, HISTORICAL_FORMAT],
        ).fetchall()
        batch_keys = {str(row[16]) for row in rows}
        _verify_batch_fingerprints(conn, batch_keys, label="SOURCE")
    inventory: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        key = (str(row[0]), str(row[1]))
        _validate_event_integrity(
            capture_event_id=str(row[0]), envelope_hash=str(row[1]),
            source=str(row[3]), capture_session_id=str(row[4]),
            source_record_id=str(row[5]), received_at=row[6], exchange_ts=row[7],
            payload_format=str(row[8]), origin_kind=str(row[9]),
            envelope_json=str(row[10]), payload=bytes(row[11]), payload_hash=str(row[2]),
        )
        payload_hash = _sha(bytes(row[11]))
        record = {
            "capture_event_id": row[0],
            "envelope_hash": row[1],
            "payload_hash": row[2],
            "source": row[3],
            "capture_session_id": row[4],
            "source_record_id": row[5],
            "received_at": row[6].isoformat() if row[6] is not None else None,
            "exchange_ts": row[7].isoformat() if row[7] is not None else None,
            "payload_format": row[8],
            "origin_kind": row[9],
            "envelope_json": row[10],
            "payload_sha256": payload_hash,
            "batch_fingerprint": row[12],
            "recorded_at": row[13].isoformat() if row[13] is not None else None,
            "ingest_sequence": row[14],
            "batch_committed_at": row[15].isoformat() if row[15] is not None else None,
        }
        if record["payload_hash"] != record["payload_sha256"]:
            raise ValueError(f"SOURCE_BRONZE_PAYLOAD_HASH_INVALID:{key[0]}:{key[1]}")
        previous = inventory.get(key)
        if previous is not None and previous != record:
            raise ValueError(f"SOURCE_SIDE_CAR_DUPLICATE_CONFLICT:{key[0]}:{key[1]}")
        inventory[key] = record
    return inventory


def _read_target(path: Path) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError(f"UNIFIED_MEDALLION_DB_NOT_FOUND:{path}")
    with duckdb.connect(str(path), read_only=True) as conn:
        BronzeEventStore(conn).verify_target()
        rows = conn.execute(
            """
            SELECT e.capture_event_id, e.envelope_hash, e.payload_hash, e.source,
                   e.capture_session_id, e.source_record_id, e.received_at,
                   e.exchange_ts, e.payload_format, e.origin_kind, e.envelope_json,
                   e.payload, b.batch_fingerprint, e.recorded_at, e.ingest_sequence,
                   b.committed_at, e.first_batch_key, e.first_job_id
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            WHERE (e.source=? AND e.payload_format=? AND e.origin_kind='live_provider')
               OR (e.source=? AND e.payload_format=? AND e.origin_kind='historical_import')
            ORDER BY e.ingest_sequence, e.capture_event_id, e.envelope_hash
            """,
            [LIVE_SOURCE, LIVE_FORMAT, HISTORICAL_SOURCE, HISTORICAL_FORMAT],
        ).fetchall()
        target_batch_keys = {
            str(row[16]) for row in rows
        }
        _verify_batch_fingerprints(conn, target_batch_keys, label="TARGET")
        receipts: dict[tuple[str, str], dict[str, Any]] = {}
        for table in (
            "option_stream_bronze_migrations",
            "option_stream_historical_bronze_migrations",
        ):
            exists = conn.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema='medallion_audit' AND table_name=?",
                [table],
            ).fetchone()
            if exists is None or exists[0] != 1:
                continue
            for row in conn.execute(
                f"SELECT source_capture_event_id, source_envelope_hash, "
                "source_batch_fingerprint, target_batch_fingerprint, status, "
                "source_recorded_at, source_ingest_sequence, source_batch_committed_at, "
                "target_batch_key, target_first_job_id "
                f"FROM medallion_audit.{table}"
            ).fetchall():
                key = (str(row[0]), str(row[1]))
                if key in receipts:
                    raise ValueError(f"DUPLICATE_MIGRATION_RECEIPT:{key[0]}:{key[1]}")
                receipts[key] = {
                    "source_batch_fingerprint": row[2],
                    "target_batch_fingerprint": row[3],
                    "status": row[4],
                    "source_recorded_at": row[5].isoformat() if row[5] is not None else None,
                    "source_ingest_sequence": row[6],
                    "source_batch_committed_at": row[7].isoformat() if row[7] is not None else None,
                    "target_batch_key": row[8],
                    "target_first_job_id": row[9],
                }
    target: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        key = (str(row[0]), str(row[1]))
        _validate_event_integrity(
            capture_event_id=str(row[0]), envelope_hash=str(row[1]),
            source=str(row[3]), capture_session_id=str(row[4]),
            source_record_id=str(row[5]), received_at=row[6], exchange_ts=row[7],
            payload_format=str(row[8]), origin_kind=str(row[9]),
            envelope_json=str(row[10]), payload=bytes(row[11]), payload_hash=str(row[2]),
        )
        payload_hash = _sha(bytes(row[11]))
        target[key] = {
            "capture_event_id": row[0],
            "envelope_hash": row[1],
            "payload_hash": row[2],
            "source": row[3],
            "capture_session_id": row[4],
            "source_record_id": row[5],
            "received_at": row[6].isoformat() if row[6] is not None else None,
            "exchange_ts": row[7].isoformat() if row[7] is not None else None,
            "payload_format": row[8],
            "origin_kind": row[9],
            "envelope_json": row[10],
            "payload_sha256": _sha(bytes(row[11])),
            "batch_fingerprint": row[12],
            "recorded_at": row[13].isoformat() if row[13] is not None else None,
            "ingest_sequence": row[14],
            "batch_committed_at": row[15].isoformat() if row[15] is not None else None,
            "first_batch_key": row[16],
            "first_job_id": row[17],
        }
    return target, receipts


def reconcile(source_paths: list[Path], owner_path: Path) -> dict[str, Any]:
    source_inventory: dict[tuple[str, str], dict[str, Any]] = {}
    per_source: list[dict[str, Any]] = []
    for path in source_paths:
        inventory = _read_inventory(path)
        per_source.append({"path": str(path), "event_count": len(inventory)})
        for key, record in inventory.items():
            previous = source_inventory.get(key)
            if previous is not None and previous != record:
                raise ValueError(f"CROSS_SIDECAR_SOURCE_CONFLICT:{key[0]}:{key[1]}")
            source_inventory[key] = record

    target_inventory, receipts = _read_target(owner_path)
    missing: list[str] = []
    mismatched: list[dict[str, Any]] = []
    receipt_errors: list[str] = []
    for key, source in source_inventory.items():
        target = target_inventory.get(key)
        label = f"{key[0]}:{key[1]}"
        if target is None:
            missing.append(label)
            continue
        differences = {
            field: {"source": source[field], "target": target[field]}
            for field in EVENT_FIELDS
            if source[field] != target[field]
        }
        if differences:
            mismatched.append({"key": label, "differences": differences})
        receipt = receipts.get(key)
        if receipt is None:
            receipt_errors.append(f"MIGRATION_RECEIPT_MISSING:{label}")
        else:
            if receipt["status"] not in {"MIGRATED", "EXACT_RETRY"}:
                receipt_errors.append(f"MIGRATION_RECEIPT_NOT_ACCEPTED:{label}:{receipt['status']}")
            if receipt["source_batch_fingerprint"] != source["batch_fingerprint"]:
                receipt_errors.append(f"SOURCE_FINGERPRINT_RECEIPT_MISMATCH:{label}")
            if receipt["target_batch_fingerprint"] != source["batch_fingerprint"]:
                receipt_errors.append(f"TARGET_FINGERPRINT_RECEIPT_MISMATCH:{label}")
            if receipt["target_batch_key"] != target["first_batch_key"]:
                receipt_errors.append(f"TARGET_BATCH_KEY_RECEIPT_MISMATCH:{label}")
            if receipt["target_first_job_id"] != target["first_job_id"]:
                receipt_errors.append(f"TARGET_FIRST_JOB_RECEIPT_MISMATCH:{label}")
            for receipt_field, source_field in (
                ("source_recorded_at", "recorded_at"),
                ("source_ingest_sequence", "ingest_sequence"),
                ("source_batch_committed_at", "batch_committed_at"),
            ):
                if receipt[receipt_field] != source[source_field]:
                    receipt_errors.append(f"SOURCE_CLOCK_RECEIPT_MISMATCH:{label}:{receipt_field}")

    source_keys = set(source_inventory)
    target_keys = set(target_inventory)
    target_only = sorted(f"{key[0]}:{key[1]}" for key in target_keys - source_keys)
    status = (
        "PASS"
        if not missing and not mismatched and not receipt_errors and not target_only
        else "FAIL"
    )
    report: dict[str, Any] = {
        "schema_version": "option-stream-bronze-reconciliation@1",
        "generated_at": datetime.now(UTC).isoformat(),
        "status": status,
        "source_sidecars": per_source,
        "source_event_count": len(source_inventory),
        "target_event_count": len(target_inventory),
        "matched_event_count": len(source_keys & target_keys),
        "missing_in_unified": sorted(missing),
        "source_target_mismatches": mismatched,
        "migration_receipt_errors": sorted(receipt_errors),
        "target_only_events": target_only,
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = _sha(_json_bytes(report))
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-bronze-db", type=Path, action="append", required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    requested_sources = [path.expanduser() for path in args.source_bronze_db]
    requested_owner = args.owner_db.expanduser()
    if any(path.is_symlink() for path in requested_sources) or requested_owner.is_symlink():
        parser.error("Database paths must not be symlinks")
    resolved_sources = [path.resolve() for path in requested_sources]
    owner_path = requested_owner.resolve()
    if owner_path in resolved_sources or len(set(resolved_sources)) != len(resolved_sources):
        parser.error("Source sidecars must be unique and distinct from --owner-db")
    output = args.output.expanduser()
    if output.is_symlink():
        parser.error("--output must not be a symlink")
    if output.resolve() in {*resolved_sources, owner_path}:
        parser.error("--output must be distinct from every database path")
    report = reconcile(resolved_sources, owner_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())

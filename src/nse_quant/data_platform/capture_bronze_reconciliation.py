"""Read-only reconciliation of sealed Kite capture sessions to unified Bronze receipts."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze import BronzeEventStore, qualified_bronze_name
from nse_quant.data_platform.capture_health import inspect_capture
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_kite_capture import verify_sealed_session


def reconcile_capture_session(
    *,
    session_dir: Path,
    medallion_db: Path,
    acknowledgement_manifest_root: Path,
) -> dict[str, Any]:
    """Compare one immutable journal session with its committed Bronze receipts.

    All database access is read-only. The function does not repair, drain, normalize,
    initialize or mutate either source journal or Medallion database.
    """
    source = session_dir.expanduser()
    database = medallion_db.expanduser()
    manifest_root = acknowledgement_manifest_root.expanduser()
    if source.is_symlink() or not source.is_dir():
        raise ValueError("CAPTURE_SESSION_DIRECTORY_MISSING_OR_UNSAFE")
    if database.is_symlink() or not database.is_file():
        raise ValueError("MEDALLION_DATABASE_MISSING_OR_UNSAFE")
    if manifest_root.is_symlink():
        raise ValueError("ACKNOWLEDGEMENT_MANIFEST_ROOT_UNSAFE")

    health = inspect_capture(source)
    if not health.automatic_ingestion_allowed:
        return {
            "status": "CAPTURE_NOT_CLEAN",
            "session_id": health.session_id,
            "capture_health_status": health.status,
            "capture_audit_state": health.audit_state,
            "capture_issues": list(health.issues),
            "decision_eligibility_asserted": False,
        }

    start = json.loads((source / "session_start.json").read_text(encoding="utf-8"))
    source_contracts = {
        ("kite_websocket", "live_provider"),
        ("kite_rest_historical", "historical_import"),
    }
    expected_source = start.get("source")
    expected_origin_kind = start.get("origin_kind")
    if (expected_source, expected_origin_kind) not in source_contracts:
        return {
            "status": "UNSUPPORTED_CAPTURE_SOURCE_CONTRACT",
            "source": expected_source,
            "origin_kind": expected_origin_kind,
            "decision_eligibility_asserted": False,
        }

    final = json.loads((source / "session_final.json").read_text(encoding="utf-8"))
    session_id = str(final["capture_session_id"])
    segments = verify_sealed_session(
        source,
        acknowledgement_manifest_root=manifest_root,
    )
    expected_records = sum(segment.records for segment in segments)
    conn = duckdb.connect(str(database), read_only=True)
    try:
        BronzeEventStore(conn).verify_target()
        receipts = conn.execute(
            """
            SELECT ingestion_job_id, manifest_sha256, segment_count, record_count
            FROM medallion_audit.capture_session_receipts
            WHERE capture_session_id=?
            """,
            [session_id],
        ).fetchall()
        if len(receipts) != 1:
            return {
                "status": "SESSION_RECEIPT_MISSING_OR_DUPLICATE",
                "session_id": session_id,
                "sealed_segment_count": len(segments),
                "sealed_record_count": expected_records,
                "session_receipt_count": len(receipts),
                "decision_eligibility_asserted": False,
            }
        ingestion_job_id, manifest_sha256, receipt_segments, receipt_records = receipts[0]
        if (
            not isinstance(ingestion_job_id, str)
            or not ingestion_job_id
            or not isinstance(manifest_sha256, str)
            or re.fullmatch(r"[a-f0-9]{64}", manifest_sha256) is None
            or receipt_segments != len(segments)
            or receipt_records != expected_records
        ):
            return {
                "status": "SESSION_RECEIPT_MISMATCH",
                "session_id": session_id,
                "ingestion_job_id": ingestion_job_id,
                "receipt_segment_count": receipt_segments,
                "sealed_segment_count": len(segments),
                "receipt_record_count": receipt_records,
                "sealed_record_count": expected_records,
                "decision_eligibility_asserted": False,
            }

        manifest_path = manifest_root / f"{manifest_sha256}.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            return {
                "status": "SESSION_MANIFEST_MISSING_OR_UNSAFE",
                "session_id": session_id,
                "manifest_sha256": manifest_sha256,
                "decision_eligibility_asserted": False,
            }
        if manifest_path.stat().st_size > 4_194_304:
            return {
                "status": "SESSION_MANIFEST_SIZE_LIMIT",
                "session_id": session_id,
                "manifest_sha256": manifest_sha256,
                "decision_eligibility_asserted": False,
            }
        manifest_bytes = manifest_path.read_bytes()
        if hashlib.sha256(manifest_bytes).hexdigest() != manifest_sha256:
            return {
                "status": "SESSION_MANIFEST_HASH_MISMATCH",
                "session_id": session_id,
                "manifest_sha256": manifest_sha256,
                "decision_eligibility_asserted": False,
            }
        try:
            manifest = json.loads(manifest_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError):
            manifest = None
        expected_manifest_segments = [
            {"file": segment.path.name, "sha256": segment.sha256, "records": segment.records}
            for segment in segments
        ]
        if (
            not isinstance(manifest, dict)
            or manifest.get("command") != "medallion.ingest_kite_session@1"
            or manifest.get("session_id") != session_id
            or manifest.get("segments") != expected_manifest_segments
        ):
            return {
                "status": "SESSION_MANIFEST_CONTENT_MISMATCH",
                "session_id": session_id,
                "manifest_sha256": manifest_sha256,
                "decision_eligibility_asserted": False,
            }

        parent_job = conn.execute(
            """
            SELECT j.command_name, e.state
            FROM medallion_audit.jobs AS j
            JOIN medallion_audit.job_events AS e ON e.job_id=j.job_id
            WHERE j.job_id=?
            ORDER BY e.event_index DESC
            LIMIT 1
            """,
            [ingestion_job_id],
        ).fetchone()
        if parent_job != ("medallion.ingest_kite_session@1", "SUCCEEDED"):
            return {
                "status": "SESSION_INGESTION_AUDIT_NOT_SUCCEEDED",
                "session_id": session_id,
                "ingestion_job_id": ingestion_job_id,
                "ingestion_command": parent_job[0] if parent_job else None,
                "ingestion_audit_state": parent_job[1] if parent_job else None,
                "decision_eligibility_asserted": False,
            }

        preloaded = MedallionCaptureConsumer._preload_session_segment_receipts(
            conn,
            session_id=session_id,
        )
        expected_names = {segment.path.name for segment in segments}
        if set(preloaded) != expected_names:
            return {
                "status": "SEGMENT_RECEIPT_SET_MISMATCH",
                "session_id": session_id,
                "expected_segments": sorted(expected_names),
                "received_segments": sorted(preloaded),
                "decision_eligibility_asserted": False,
            }

        segment_results: list[dict[str, Any]] = []
        for segment in segments:
            validated = MedallionCaptureConsumer._validate_preloaded_segment_rows(
                preloaded.get(segment.path.name, []),
                session_id=session_id,
                segment=segment,
            )
            if validated is None:
                return {
                    "status": "SEGMENT_RECEIPT_NOT_COMMITTED",
                    "session_id": session_id,
                    "segment": segment.path.name,
                    "decision_eligibility_asserted": False,
                }
            job_id, receipt = validated
            segment_results.append(
                {
                    "segment": segment.path.name,
                    "sha256": segment.sha256,
                    "records": segment.records,
                    "batch_key": receipt.batch_key,
                    "ingestion_job_id": job_id,
                    "inserted_variants": receipt.inserted_variants,
                    "exact_retries": receipt.exact_retries,
                    "conflict_variants": receipt.conflict_variants,
                }
            )

        variants = qualified_bronze_name(conn, "event_variants")
        bronze_counts = conn.execute(
            f"""
            SELECT count(*) AS rows,
                   count(DISTINCT capture_event_id) AS event_ids,
                   count(DISTINCT source_record_id) AS source_records,
                   count(*) FILTER (WHERE source <> ? OR origin_kind <> ?) AS wrong_source_rows
            FROM {variants}
            WHERE capture_session_id=?
            """,
            [expected_source, expected_origin_kind, session_id],
        ).fetchone()
        if bronze_counts is None:
            return {
                "status": "BRONZE_EVENT_RECONCILIATION_QUERY_RETURNED_NO_ROW",
                "session_id": session_id,
                "decision_eligibility_asserted": False,
            }
        conflict_row = conn.execute(
            f"""
            SELECT count(*) FROM (
                SELECT capture_event_id
                FROM {variants}
                WHERE capture_session_id=?
                GROUP BY capture_event_id
                HAVING count(*) > 1
            )
            """,
            [session_id],
        ).fetchone()
        if conflict_row is None:
            return {
                "status": "BRONZE_CONFLICT_RECONCILIATION_QUERY_RETURNED_NO_ROW",
                "session_id": session_id,
                "decision_eligibility_asserted": False,
            }
        conflict_count = conflict_row[0]
        row_count, event_ids, source_records, wrong_source_rows = bronze_counts
        if (
            row_count != expected_records
            or event_ids != expected_records
            or source_records != expected_records
            or wrong_source_rows != 0
            or conflict_count != 0
        ):
            return {
                "status": "BRONZE_EVENT_RECONCILIATION_MISMATCH",
                "session_id": session_id,
                "sealed_record_count": expected_records,
                "bronze_row_count": row_count,
                "distinct_event_ids": event_ids,
                "distinct_source_records": source_records,
                "wrong_source_rows": wrong_source_rows,
                "conflicting_event_ids": conflict_count,
                "decision_eligibility_asserted": False,
            }

        return {
            "status": "PASS",
            "session_id": session_id,
            "capture_health_status": health.status,
            "capture_audit_state": health.audit_state,
            "ingestion_job_id": ingestion_job_id,
            "session_manifest_sha256": manifest_sha256,
            "sealed_segment_count": len(segments),
            "sealed_record_count": expected_records,
            "bronze_row_count": row_count,
            "distinct_event_ids": event_ids,
            "distinct_source_records": source_records,
            "conflicting_event_ids": conflict_count,
            "segments": segment_results,
            "decision_eligibility_asserted": False,
            "trading_authority": False,
        }
    finally:
        conn.close()

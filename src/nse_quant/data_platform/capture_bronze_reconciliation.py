"""Read-only reconciliation of sealed Kite capture sessions to unified Bronze receipts."""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze import BronzeEventStore, qualified_bronze_name
from nse_quant.data_platform.capture_health import inspect_capture
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    is_sha256_hex,
    loads,
    sha256_hex,
)
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_kite_capture import verify_sealed_session


def _instrument_coverage_report(
    *,
    source: Path,
    segments: tuple[Any, ...],
    conn: Any,
    variants_table: str,
    session_id: str,
    expected_source: str,
    final: dict[str, Any],
) -> dict[str, Any]:
    """Reconcile pinned live subscription tokens across journal, Bronze and Silver."""
    manifest_path = source / "instrument_manifest.json"
    if expected_source != "kite_websocket":
        return {
            "status": "UNAVAILABLE_LEGACY_SESSION",
            "reason": "NOT_A_LIVE_WEBSOCKET_SESSION",
            "decision_eligibility_asserted": False,
        }
    if not manifest_path.exists() and final.get("instrument_manifest_sha256") is None:
        return {
            "status": "UNAVAILABLE_LEGACY_SESSION",
            "reason": "NO_PINNED_LIVE_INSTRUMENT_MANIFEST",
            "decision_eligibility_asserted": False,
        }
    if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.stat().st_size > 4_194_304:
        return {"status": "INSTRUMENT_MANIFEST_MISSING_OR_UNSAFE"}
    manifest_bytes = manifest_path.read_bytes()
    manifest_sha256 = sha256_hex(manifest_bytes)
    if final.get("instrument_manifest_sha256") != manifest_sha256:
        return {"status": "INSTRUMENT_MANIFEST_HASH_MISMATCH"}
    try:
        manifest = loads(manifest_bytes)
    except (UnicodeDecodeError, JSONDecodeError):
        return {"status": "INSTRUMENT_MANIFEST_INVALID"}
    instruments = manifest.get("instruments") if isinstance(manifest, dict) else None
    if (
        not isinstance(instruments, dict)
        or manifest.get("manifest_version") != 1
        or manifest.get("capture_session_id") != session_id
        or not instruments
    ):
        return {"status": "INSTRUMENT_MANIFEST_CONTENT_INVALID"}
    for token, instrument_ref in instruments.items():
        if (
            not isinstance(token, str)
            or not token.isdigit()
            or int(token) <= 0
            or not isinstance(instrument_ref, str)
            or not instrument_ref.strip()
            or instrument_ref.split(":")[-1] != token
        ):
            return {"status": "INSTRUMENT_MANIFEST_IDENTITY_INVALID"}
    if len(set(instruments.values())) != len(instruments):
        return {"status": "INSTRUMENT_MANIFEST_DUPLICATE_IDENTITY"}

    journal_by_record: dict[str, tuple[str, str]] = {}
    for segment in segments:
        with segment.path.open("rb") as handle:
            for raw_line in handle:
                envelope = loads(raw_line)
                if envelope.get("payload_format") != "kite_decoded_tick_json@1":
                    continue
                payload = loads(base64.b64decode(envelope["payload_base64"], validate=True))
                token_value = payload.get("instrument_token") if isinstance(payload, dict) else None
                if type(token_value) is not int or token_value <= 0:
                    return {"status": "JOURNAL_TICK_TOKEN_INVALID"}
                token = str(token_value)
                instrument_ref = envelope.get("instrument_ref")
                if token not in instruments or instrument_ref != instruments[token]:
                    return {"status": "JOURNAL_INSTRUMENT_IDENTITY_MISMATCH"}
                record_id = envelope.get("source_record_id")
                if not isinstance(record_id, str) or record_id in journal_by_record:
                    return {"status": "JOURNAL_SOURCE_RECORD_ID_INVALID_OR_DUPLICATE"}
                journal_by_record[record_id] = (token, instrument_ref)

    bronze_by_record: dict[str, tuple[str, str, str]] = {}
    bronze_rows = conn.execute(
        f"""
        SELECT capture_event_id, source_record_id, payload, envelope_json
        FROM {variants_table}
        WHERE capture_session_id=? AND source=? AND payload_format=?
        ORDER BY ingest_sequence
        """,
        [session_id, "kite_websocket", "kite_decoded_tick_json@1"],
    ).fetchall()
    for event_id, record_id, payload_value, envelope_json in bronze_rows:
        payload = loads(bytes(payload_value))
        envelope = loads(envelope_json)
        token_value = payload.get("instrument_token") if isinstance(payload, dict) else None
        token = str(token_value) if type(token_value) is int else ""
        instrument_ref = envelope.get("instrument_ref")
        if token not in instruments or instrument_ref != instruments[token] or record_id in bronze_by_record:
            return {"status": "BRONZE_INSTRUMENT_IDENTITY_MISMATCH"}
        bronze_by_record[record_id] = (str(event_id), token, instrument_ref)

    if set(journal_by_record) != set(bronze_by_record):
        return {
            "status": "JOURNAL_BRONZE_TICK_SET_MISMATCH",
            "journal_tick_count": len(journal_by_record),
            "bronze_tick_count": len(bronze_by_record),
        }
    for record_id, identity in journal_by_record.items():
        if identity != bronze_by_record[record_id][1:]:
            return {"status": "JOURNAL_BRONZE_INSTRUMENT_IDENTITY_MISMATCH"}

    silver_table = conn.execute(
        """
        SELECT count(*) FROM information_schema.tables
        WHERE table_schema='silver' AND table_name='market_observations'
        """
    ).fetchone()
    if silver_table is None or silver_table[0] != 1:
        return {"status": "SILVER_MARKET_OBSERVATIONS_MISSING"}
    silver_rows = conn.execute(
        """
        SELECT capture_event_id, source_record_id, instrument_token, instrument_ref
        FROM silver.market_observations
        WHERE capture_session_id=?
        """,
        [session_id],
    ).fetchall()
    silver_by_record: dict[str, tuple[str, str, str]] = {}
    for event_id, record_id, token_value, instrument_ref in silver_rows:
        token = str(token_value)
        if token not in instruments or instrument_ref != instruments[token] or record_id in silver_by_record:
            return {"status": "SILVER_INSTRUMENT_IDENTITY_MISMATCH"}
        silver_by_record[record_id] = (str(event_id), token, instrument_ref)
    if silver_by_record != {
        record_id: (event_id, token, instrument_ref)
        for record_id, (event_id, token, instrument_ref) in bronze_by_record.items()
    }:
        return {
            "status": "BRONZE_SILVER_TICK_SET_OR_IDENTITY_MISMATCH",
            "bronze_tick_count": len(bronze_by_record),
            "silver_tick_count": len(silver_by_record),
        }

    counts: dict[str, dict[str, Any]] = {
        token: {
            "instrument_ref": instrument_ref,
            "journal_observations": 0,
            "bronze_observations": 0,
            "silver_observations": 0,
            "observation_status": "ZERO_OBSERVATIONS",
            "interpretation": "NO_OBSERVATION_IN_SESSION_INACTIVITY_OR_DELIVERY_GAP_UNRESOLVED",
        }
        for token, instrument_ref in instruments.items()
    }
    for token, _ in journal_by_record.values():
        counts[token]["journal_observations"] += 1
    for _, token, _ in bronze_by_record.values():
        counts[token]["bronze_observations"] += 1
    for _, token, _ in silver_by_record.values():
        counts[token]["silver_observations"] += 1
    for item in counts.values():
        if item["journal_observations"] or item["bronze_observations"] or item["silver_observations"]:
            item["observation_status"] = "OBSERVED"
            item["interpretation"] = "OBSERVATION_RECONCILED_ACROSS_JOURNAL_BRONZE_SILVER"
    return {
        "status": "PASS",
        "instrument_manifest_sha256": manifest_sha256,
        "subscribed_instrument_count": len(instruments),
        "journal_tick_count": len(journal_by_record),
        "bronze_tick_count": len(bronze_by_record),
        "silver_tick_count": len(silver_by_record),
        "zero_observation_count": sum(item["observation_status"] == "ZERO_OBSERVATIONS" for item in counts.values()),
        "instruments": counts,
        "delivery_completeness_asserted": False,
    }


def reconcile_capture_session(
    *,
    session_dir: Path,
    medallion_db: Path,
    acknowledgement_manifest_root: Path,
    allow_interrupted_recovery: bool = False,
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
    if manifest_root.is_symlink() or not manifest_root.is_dir():
        raise ValueError("ACKNOWLEDGEMENT_MANIFEST_ROOT_MISSING_OR_UNSAFE")

    health = inspect_capture(source)
    interrupted_recovery = False
    if not health.automatic_ingestion_allowed:
        final_for_health = loads((source / "session_final.json").read_text(encoding="utf-8"))
        allowed_recovery_issues = {"AUDIT_NOT_SUCCEEDED"}
        interrupted_recovery = (
            allow_interrupted_recovery
            and isinstance(final_for_health, dict)
            and final_for_health.get("status") == "INTERRUPTED"
            and health.audit_state in {"SUCCEEDED", "FAILED", "CANCELLED"}
            and set(health.issues).issubset(allowed_recovery_issues)
        )
        if not interrupted_recovery:
            return {
                "status": "CAPTURE_NOT_CLEAN",
                "session_id": health.session_id,
                "capture_health_status": health.status,
                "capture_audit_state": health.audit_state,
                "capture_issues": list(health.issues),
                "decision_eligibility_asserted": False,
            }

    start = loads((source / "session_start.json").read_text(encoding="utf-8"))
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

    final = loads((source / "session_final.json").read_text(encoding="utf-8"))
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
            or not is_sha256_hex(manifest_sha256)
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
        if sha256_hex(manifest_bytes) != manifest_sha256:
            return {
                "status": "SESSION_MANIFEST_HASH_MISMATCH",
                "session_id": session_id,
                "manifest_sha256": manifest_sha256,
                "decision_eligibility_asserted": False,
            }
        try:
            manifest = loads(manifest_bytes)
        except (UnicodeDecodeError, JSONDecodeError):
            manifest = None
        expected_manifest_segments = [
            {"file": segment.path.name, "sha256": segment.sha256, "records": segment.records} for segment in segments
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

        instrument_coverage = _instrument_coverage_report(
            source=source,
            segments=segments,
            conn=conn,
            variants_table=variants,
            session_id=session_id,
            expected_source=expected_source,
            final=final,
        )
        if instrument_coverage["status"] not in {"PASS", "UNAVAILABLE_LEGACY_SESSION"}:
            return {
                "status": "INSTRUMENT_COVERAGE_RECONCILIATION_MISMATCH",
                "session_id": session_id,
                "instrument_coverage": instrument_coverage,
                "decision_eligibility_asserted": False,
                "trading_authority": False,
            }

        return {
            "status": "PASS",
            "session_id": session_id,
            "instrument_coverage": instrument_coverage,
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

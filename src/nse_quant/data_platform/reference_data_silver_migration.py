"""Exact-byte reconciliation and migration for legacy reference-data Silver.

The migration never re-normalizes source observations. It verifies the Bronze
batch and immutable Silver/audit lineage, then copies the original rows into the
unified Medallion owner. Source stores remain untouched.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from typing import Any

from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch\nfrom nse_quant.data_platform.reference_data_silver import _verify_audit

ASSESSMENTS = "reference_data_assessments"
RECORDS = "reference_data_records"
_FREEZE_TABLE = "rbi_session_rate_freezes"


def _tables(conn: Any) -> set[tuple[str, str]]:
    return {
        (str(row[0]), str(row[1]))
        for row in conn.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_catalog=current_database()"
        ).fetchall()
    }


def _required(conn: Any, schema: str, table: str, code: str) -> None:
    if (schema, table) not in _tables(conn):
        raise ValueError(code)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _assessment_rows(conn: Any) -> list[tuple[Any, ...]]:
    _required(conn, "silver", ASSESSMENTS, "REFERENCE_MIGRATION_ASSESSMENTS_MISSING")
    return conn.execute(
        f"SELECT revision_id,input_revision_id,normalizer_id,normalizer_version,"
        f"batch_key,manifest_sha256,context,context_sha256,supersedes_json,"
        f"first_job_id,recorded_at FROM silver.{ASSESSMENTS} ORDER BY revision_id"
    ).fetchall()


def _record_rows(conn: Any, revision_id: str) -> list[tuple[Any, ...]]:
    _required(conn, "silver", RECORDS, "REFERENCE_MIGRATION_RECORDS_MISSING")
    return conn.execute(
        f"SELECT revision_id,ordinal,source_observation_id,record_bytes,"
        f"record_sha256,recorded_at FROM silver.{RECORDS} "
        "WHERE revision_id=? ORDER BY ordinal",
        [revision_id],
    ).fetchall()


def _validate_assessment(
    bronze: Any, row: tuple[Any, ...], records: list[tuple[Any, ...]]
) -> dict[str, Any]:
    (
        revision_id, input_revision_id, normalizer_id, normalizer_version,
        batch_key, manifest_sha, context_raw, context_sha, supersedes_json,
        first_job_id, _recorded_at,
    ) = row
    context = bytes(context_raw)
    if _sha(context) != context_sha:
        raise ValueError("REFERENCE_MIGRATION_CONTEXT_HASH_MISMATCH")
    try:
        document = json.loads(context)
        supersedes = json.loads(supersedes_json)
    except (TypeError, ValueError) as exc:
        raise ValueError("REFERENCE_MIGRATION_ASSESSMENT_DOCUMENT_INVALID") from exc
    if (
        not isinstance(document, dict)
        or document.get("version") != "provider-reference-data-silver@1"
        or document.get("batch_key") != batch_key
        or document.get("manifest_sha256") != manifest_sha
        or document.get("normalizer_id") != normalizer_id
        or document.get("normalizer_version") != normalizer_version
        or not isinstance(supersedes, list)
        or any(not isinstance(item, str) or len(item) != 64 for item in supersedes)
        or _sha(_canonical([
            "provider-reference-data-silver@1",
            input_revision_id,
            normalizer_version,
            context_sha,
        ])) != revision_id
    ):
        raise ValueError("REFERENCE_MIGRATION_ASSESSMENT_IDENTITY_MISMATCH")
    if not isinstance(first_job_id, str) or not first_job_id:
        raise ValueError("REFERENCE_MIGRATION_AUDIT_REFERENCE_MISSING")
    source = read_reference_data_batch(
        bronze, batch_key=str(batch_key), expected_manifest_sha256=str(manifest_sha)
    )
    if (
        document.get("provider_id") != source.get("provider_id")
        or document.get("dataset") != source.get("dataset")
        or document.get("subject") != source.get("subject")
        or document.get("source_record_ids")
        != [item["source_record_id"] for item in source["records"]]
        or document.get("source_payload_hashes")
        != [item["payload_sha256"] for item in source["records"]]
    ):
        raise ValueError("REFERENCE_MIGRATION_BRONZE_CONTEXT_MISMATCH")
    expected_record_hashes = document.get("normalized_record_hashes")
    if not isinstance(expected_record_hashes, list) or len(expected_record_hashes) != len(records):
        raise ValueError("REFERENCE_MIGRATION_RECORD_COVERAGE_MISMATCH")
    for ordinal, item in enumerate(records):
        raw = bytes(item[3])
        if (
            item[0] != revision_id
            or item[1] != ordinal
            or item[2] != json.loads(raw).get("source_record_id")
            or _sha(raw) != item[4]
            or item[4] != expected_record_hashes[ordinal]
        ):
            raise ValueError("REFERENCE_MIGRATION_RECORD_HASH_OR_ORDER_MISMATCH")
    return {
        "revision_id": str(revision_id),
        "dataset": str(source["dataset"]),
        "subject": str(source["subject"]),
        "provider_id": str(source["provider_id"]),
        "batch_key": str(batch_key),
        "manifest_sha256": str(manifest_sha),
        "record_count": len(records),
        "normalizer_id": str(normalizer_id),
        "normalizer_version": str(normalizer_version),
        "first_job_id": str(first_job_id),
        "supersedes": supersedes,
    }


def _job_closure(source: Any, roots: set[str]) -> dict[str, tuple[tuple[Any, ...], list[tuple[Any, ...]]]]:
    _required(source, "medallion_audit", "jobs", "REFERENCE_MIGRATION_SOURCE_AUDIT_MISSING")
    _required(source, "medallion_audit", "job_events", "REFERENCE_MIGRATION_SOURCE_AUDIT_MISSING")
    pending = list(roots)
    found: dict[str, tuple[tuple[Any, ...], list[tuple[Any, ...]]]] = {}
    while pending:
        job_id = pending.pop()
        if job_id in found:
            continue
        jobs = source.execute(
            "SELECT job_id,parent_job_id,command_name,actor_id,scope_ref,code_revision,"
            "config_hash,created_at FROM medallion_audit.jobs WHERE job_id=? LIMIT 2",
            [job_id],
        ).fetchall()
        if len(jobs) != 1:
            raise ValueError("REFERENCE_MIGRATION_SOURCE_AUDIT_JOB_MISSING_OR_AMBIGUOUS")
        events = source.execute(
            "SELECT job_id,event_index,state,recorded_at,reason_code "
            "FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index",
            [job_id],
        ).fetchall()
        if not events:
            raise ValueError("REFERENCE_MIGRATION_SOURCE_AUDIT_EVENTS_MISSING")
        found[job_id] = (jobs[0], events)
        parent = jobs[0][1]
        if parent is not None:
            pending.append(str(parent))
    return found


def _same_or_insert(conn: Any, table: str, key_column: str, key: str, values: tuple[Any, ...]) -> bool:
    columns = {
        "jobs": "job_id,parent_job_id,command_name,actor_id,scope_ref,code_revision,config_hash,created_at",
        "job_events": "job_id,event_index,state,recorded_at,reason_code",
    }
    selected = columns[table]
    existing = conn.execute(
        f"SELECT {selected} FROM medallion_audit.{table} WHERE {key_column}=?"
        + (" ORDER BY event_index" if table == "job_events" else ""),
        [key],
    ).fetchall()
    expected = [values] if table == "jobs" else list(values)
    if existing:
        if existing != expected:
            raise ValueError("REFERENCE_MIGRATION_AUDIT_ID_CONFLICT")
        return False
    if table == "jobs":
        conn.execute("INSERT INTO medallion_audit.jobs VALUES (?,?,?,?,?,?,?,?)", list(values))
    else:
        conn.executemany(
            "INSERT INTO medallion_audit.job_events VALUES (?,?,?,?,?)",
            [tuple(item) for item in values],
        )
    return True


def inventory_reference_data_silver(legacy_bronze: Any, legacy_silver: Any, target: Any) -> dict[str, Any]:
    """Read-only inventory with source/target Bronze and immutable lineage checks."""
    source_rows = _assessment_rows(legacy_silver)
    target_rows = _assessment_rows(target) if ("silver", ASSESSMENTS) in _tables(target) else []
    target_by_revision = {str(row[0]): row for row in target_rows}
    datasets: Counter[str] = Counter()
    valid_revisions = 0
    missing_target_batches: list[str] = []
    source_jobs: set[str] = set()\n    source_freeze_rows: list[tuple[Any, ...]] = []\n    if ("silver", _FREEZE_TABLE) in _tables(legacy_silver):\n        source_freeze_rows = legacy_silver.execute(\n            f"SELECT session_freeze_id,underlying,session_id,methodology_id,session_frozen_at,"\n            f"record_sha256,record_bytes,audit_job_id,recorded_at FROM silver.{_FREEZE_TABLE} "
            "ORDER BY session_freeze_id"\n        ).fetchall()\n        for freeze in source_freeze_rows:\n            if _sha(bytes(freeze[6])) != freeze[5]:\n                raise ValueError("REFERENCE_MIGRATION_FREEZE_HASH_MISMATCH")\n            source_jobs.add(str(freeze[7]))
    record_total = 0
    for row in source_rows:
        records = _record_rows(legacy_silver, str(row[0]))
        detail = _validate_assessment(legacy_bronze, legacy_silver, row, records)
        datasets[detail["dataset"]] += 1
        source_jobs.add(detail["first_job_id"])
        record_total += detail["record_count"]
        target_source = read_reference_data_batch(
            target, batch_key=detail["batch_key"],
            expected_manifest_sha256=detail["manifest_sha256"],
        )
        legacy_source = read_reference_data_batch(
            legacy_bronze, batch_key=detail["batch_key"],
            expected_manifest_sha256=detail["manifest_sha256"],
        )
        if target_source != legacy_source:
            raise ValueError("REFERENCE_MIGRATION_TARGET_BRONZE_PARITY_MISMATCH")
        valid_revisions += 1
        existing = target_by_revision.get(detail["revision_id"])
        if existing is None:
            missing_target_batches.append(detail["revision_id"])
        elif tuple(existing) != tuple(row):
            raise ValueError("REFERENCE_MIGRATION_TARGET_REVISION_CONFLICT")
    freezes = 0
    if ("silver", _FREEZE_TABLE) in _tables(legacy_silver):
        freezes = int(legacy_silver.execute(
            f"SELECT count(*) FROM silver.{_FREEZE_TABLE}"
        ).fetchone()[0])
    return {
        "status": "READY" if valid_revisions == len(source_rows) else "BLOCKED",
        "source_assessment_count": len(source_rows),
        "source_record_count": record_total,
        "target_assessment_count": len(target_rows),
        "missing_target_revision_count": len(missing_target_batches),
        "missing_target_revision_ids": sorted(missing_target_batches),
        "dataset_assessment_counts": dict(sorted(datasets.items())),
        "source_audit_root_count": len(source_jobs),
        "source_freeze_count": freezes,\n        "source_freeze_rows": source_freeze_rows,
        "decision_eligibility_asserted": False,
    }


def migrate_reference_data_silver(
    legacy_bronze: Any, legacy_silver: Any, target: Any
) -> dict[str, Any]:
    """Copy verified immutable assessment and audit rows; never normalize or overwrite."""
    if legacy_silver is target or legacy_bronze is target:
        raise ValueError("REFERENCE_MIGRATION_SOURCE_TARGET_CONNECTIONS_MUST_BE_DISTINCT")
    inventory = inventory_reference_data_silver(legacy_bronze, legacy_silver, target)
    rows = _assessment_rows(legacy_silver)
    all_records = {str(row[0]): _record_rows(legacy_silver, str(row[0])) for row in rows}
    freeze_rows = inventory["source_freeze_rows"]\n    audit = _job_closure(legacy_silver, {str(row[9]) for row in rows} | {str(row[7]) for row in freeze_rows})
    inserted_assessments = 0
    inserted_records = 0
    inserted_jobs = 0
    inserted_events = 0\n    inserted_freezes = 0
    target.execute("BEGIN TRANSACTION")
    try:
        for job_id in sorted(audit):
            job, events = audit[job_id]
            inserted_jobs += int(_same_or_insert(target, "jobs", "job_id", job_id, tuple(job)))
            inserted_events += int(_same_or_insert(
                target, "job_events", "job_id", job_id, tuple(tuple(item) for item in events)
            ))
        for row in rows:
            revision_id = str(row[0])
            existing = target.execute(
                f"SELECT revision_id,input_revision_id,normalizer_id,normalizer_version,"
                f"batch_key,manifest_sha256,context,context_sha256,supersedes_json,"
                f"first_job_id,recorded_at FROM silver.{ASSESSMENTS} WHERE revision_id=?",
                [revision_id],
            ).fetchall()
            if existing:
                if len(existing) != 1 or tuple(existing[0]) != tuple(row):
                    raise ValueError("REFERENCE_MIGRATION_TARGET_REVISION_CONFLICT")
            else:
                target.execute(
                    f"INSERT INTO silver.{ASSESSMENTS} VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    list(row),
                )
                inserted_assessments += 1
            for record in all_records[revision_id]:
                target_existing = target.execute(
                    f"SELECT revision_id,ordinal,source_observation_id,record_bytes,"
                    f"record_sha256,recorded_at FROM silver.{RECORDS} "
                    "WHERE revision_id=? AND ordinal=?",
                    [revision_id, record[1]],
                ).fetchall()
                if target_existing:
                    if len(target_existing) != 1 or tuple(target_existing[0]) != tuple(record):
                        raise ValueError("REFERENCE_MIGRATION_TARGET_RECORD_CONFLICT")
                else:
                    target.execute(
                        f"INSERT INTO silver.{RECORDS} VALUES (?,?,?,?,?,?)",
                        list(record),
                    )
                    inserted_records += 1
        target.execute("COMMIT")
    except BaseException:
        target.execute("ROLLBACK")
        raise
    return {
        **inventory,
        "status": "MIGRATED",
        "inserted_assessment_count": inserted_assessments,
        "inserted_record_count": inserted_records,
        "inserted_audit_job_count": inserted_jobs,
        "inserted_audit_event_count": inserted_events,\n        "inserted_freeze_count": inserted_freezes,
        "exact_retry": inserted_assessments == 0 and inserted_records == 0 and inserted_freezes == 0,
        "decision_eligibility_asserted": False,
    }

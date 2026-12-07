"""Exact-byte reconciliation and migration for legacy reference-data Silver.

The migration never re-normalizes source observations. It verifies Bronze
batches and immutable Silver/audit lineage, then copies original rows into the
unified Medallion owner. Source stores remain untouched.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from typing import Any

from nse_quant.data_platform.reference_data_bronze_reader import read_reference_data_batch
from nse_quant.data_platform.reference_data_silver import _verify_audit
from nse_quant.data_platform.reference_supersession import AssessmentNode, resolve_supersession
from nse_quant.data_platform.rbi_session_freeze_store import replay as replay_rbi_freeze

ASSESSMENTS = "reference_data_assessments"
RECORDS = "reference_data_records"
FREEZES = "rbi_session_rate_freezes"


def _tables(conn: Any) -> set[tuple[str, str]]:
    return {
        (str(row[0]), str(row[1]))
        for row in conn.execute(
            "SELECT table_schema,table_name FROM information_schema.tables "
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


def _bronze_parity(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """Compare source pins and payloads, excluding store-local audit clocks."""
    scalar_fields = (
        "version", "batch_key", "manifest_sha256", "source_label", "provider_id",
        "dataset", "subject", "from_dt", "to_dt", "acquisition_id", "batch_fingerprint",
    )
    if any(left.get(field) != right.get(field) for field in scalar_fields):
        return False
    record_fields = (
        "source_record_id", "capture_event_id", "envelope_hash", "payload_sha256",
        "payload", "source_available_at", "received_at",
    )
    left_records = left.get("records")
    right_records = right.get("records")
    if not isinstance(left_records, tuple) or not isinstance(right_records, tuple):
        return False
    return len(left_records) == len(right_records) and all(
        all(a.get(field) == b.get(field) for field in record_fields)
        for a, b in zip(left_records, right_records, strict=True)
    )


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


def _freeze_rows(conn: Any) -> list[tuple[Any, ...]]:
    if ("silver", FREEZES) not in _tables(conn):
        return []
    return conn.execute(
        f"SELECT session_freeze_id,underlying,session_id,methodology_id,"
        f"session_frozen_at,record_sha256,record_bytes,audit_job_id,recorded_at "
        f"FROM silver.{FREEZES} ORDER BY session_freeze_id"
    ).fetchall()


def _validate_assessment(
    bronze: Any, audit_reader: Any, row: tuple[Any, ...], records: list[tuple[Any, ...]]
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
            "provider-reference-data-silver@1", batch_key, manifest_sha, normalizer_id
        ])) != input_revision_id
        or _sha(_canonical([
            "provider-reference-data-silver@1", input_revision_id, normalizer_version, context_sha
        ])) != revision_id
    ):
        raise ValueError("REFERENCE_MIGRATION_ASSESSMENT_IDENTITY_MISMATCH")
    if not isinstance(first_job_id, str) or not first_job_id:
        raise ValueError("REFERENCE_MIGRATION_AUDIT_REFERENCE_MISSING")
    _verify_audit(audit_reader, first_job_id, str(revision_id), str(context_sha))
    source = read_reference_data_batch(
        bronze, batch_key=str(batch_key), expected_manifest_sha256=str(manifest_sha)
    )
    if (
        document.get("provider_id") != source.get("provider_id")
        or document.get("dataset") != source.get("dataset")
        or document.get("subject") != source.get("subject")
        or document.get("source_record_ids") != [item["source_record_id"] for item in source["records"]]
        or document.get("source_payload_hashes") != [item["payload_sha256"] for item in source["records"]]
    ):
        raise ValueError("REFERENCE_MIGRATION_BRONZE_CONTEXT_MISMATCH")
    expected_hashes = document.get("normalized_record_hashes")
    if not isinstance(expected_hashes, list) or len(expected_hashes) != len(records):
        raise ValueError("REFERENCE_MIGRATION_RECORD_COVERAGE_MISMATCH")
    for ordinal, item in enumerate(records):
        raw = bytes(item[3])
        try:
            source_record_id = json.loads(raw).get("source_record_id")
        except (TypeError, ValueError) as exc:
            raise ValueError("REFERENCE_MIGRATION_RECORD_DOCUMENT_INVALID") from exc
        if (
            item[0] != revision_id
            or item[1] != ordinal
            or item[2] != source_record_id
            or _sha(raw) != item[4]
            or item[4] != expected_hashes[ordinal]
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
        "first_job_id": str(first_job_id),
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
        if jobs[0][1] is not None:
            pending.append(str(jobs[0][1]))
    return found


def _copy_audit_job(conn: Any, job: tuple[Any, ...], events: list[tuple[Any, ...]]) -> tuple[int, int]:
    job_id = str(job[0])
    existing_job = conn.execute(
        "SELECT job_id,parent_job_id,command_name,actor_id,scope_ref,code_revision,"
        "config_hash,created_at FROM medallion_audit.jobs WHERE job_id=?",
        [job_id],
    ).fetchall()
    if existing_job:
        if len(existing_job) != 1 or tuple(existing_job[0]) != tuple(job):
            raise ValueError("REFERENCE_MIGRATION_AUDIT_JOB_CONFLICT")
        inserted_job = 0
    else:
        conn.execute("INSERT INTO medallion_audit.jobs VALUES (?,?,?,?,?,?,?,?)", list(job))
        inserted_job = 1
    existing_events = conn.execute(
        "SELECT job_id,event_index,state,recorded_at,reason_code "
        "FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index",
        [job_id],
    ).fetchall()
    if existing_events:
        if [tuple(item) for item in existing_events] != [tuple(item) for item in events]:
            raise ValueError("REFERENCE_MIGRATION_AUDIT_EVENTS_CONFLICT")
        inserted_events = 0
    else:
        conn.executemany(
            "INSERT INTO medallion_audit.job_events VALUES (?,?,?,?,?)",
            [list(item) for item in events],
        )
        inserted_events = len(events)
    return inserted_job, inserted_events


def inventory_reference_data_silver(legacy_bronze: Any, legacy_silver: Any, target: Any) -> dict[str, Any]:
    """Read-only inventory and exact source/target Bronze parity check."""
    source_rows = _assessment_rows(legacy_silver)
    target_rows = _assessment_rows(target) if ("silver", ASSESSMENTS) in _tables(target) else []
    target_by_revision = {str(row[0]): row for row in target_rows}
    datasets: Counter[str] = Counter()
    missing: list[str] = []
    roots: set[str] = set()
    record_count = 0
    history: dict[str, list[AssessmentNode]] = {}
    for row in source_rows:
        records = _record_rows(legacy_silver, str(row[0]))
        detail = _validate_assessment(legacy_bronze, legacy_silver, row, records)
        datasets[detail["dataset"]] += 1
        roots.add(detail["first_job_id"])
        history.setdefault(str(row[1]), []).append(
            AssessmentNode(str(row[0]), str(row[1]), tuple(json.loads(row[8])))
        )
        record_count += detail["record_count"]
        source_batch = read_reference_data_batch(
            legacy_bronze, batch_key=detail["batch_key"],
            expected_manifest_sha256=detail["manifest_sha256"],
        )
        target_batch = read_reference_data_batch(
            target, batch_key=detail["batch_key"],
            expected_manifest_sha256=detail["manifest_sha256"],
        )
        if source_batch != target_batch:
            raise ValueError("REFERENCE_MIGRATION_TARGET_BRONZE_PARITY_MISMATCH")
        existing = target_by_revision.get(detail["revision_id"])
        if existing is None:
            missing.append(detail["revision_id"])
        elif tuple(existing) != tuple(row):
            raise ValueError("REFERENCE_MIGRATION_TARGET_REVISION_CONFLICT")

    for nodes in history.values():
        resolution = resolve_supersession(tuple(nodes), nodes[0].revision_id)
        if (
            resolution.reason_code not in {"ACTIVE_PINNED_ASSESSMENT", "ASSESSMENT_SUPERSEDED"}
            or len(resolution.active_revision_ids) != 1
        ):
            raise ValueError("REFERENCE_MIGRATION_SUPERSESSION_GRAPH_INVALID")

    freezes = _freeze_rows(legacy_silver)
    for freeze in freezes:
        replay_rbi_freeze(legacy_silver, underlying=str(freeze[1]), session_id=str(freeze[2]))
        roots.add(str(freeze[7]))
        if _sha(bytes(freeze[6])) != freeze[5]:
            raise ValueError("REFERENCE_MIGRATION_FREEZE_HASH_MISMATCH")
        target_freezes = _freeze_rows(target)
        matching = [item for item in target_freezes if item[0] == freeze[0]]
        if matching and (len(matching) != 1 or tuple(matching[0]) != tuple(freeze)):
            raise ValueError("REFERENCE_MIGRATION_TARGET_FREEZE_CONFLICT")

    return {
        "status": "READY",
        "source_assessment_count": len(source_rows),
        "source_record_count": record_count,
        "target_assessment_count": len(target_rows),
        "missing_target_revision_count": len(missing),
        "missing_target_revision_ids": sorted(missing),
        "dataset_assessment_counts": dict(sorted(datasets.items())),
        "source_audit_root_count": len(roots),
        "source_freeze_count": len(freezes),
        "decision_eligibility_asserted": False,
    }


def migrate_reference_data_silver(
    legacy_bronze: Any, legacy_silver: Any, target: Any
) -> dict[str, Any]:
    """Copy verified immutable assessment, freeze and audit rows without re-normalizing."""
    if legacy_silver is target:
        raise ValueError("REFERENCE_MIGRATION_SOURCE_TARGET_SILVER_MUST_BE_DISTINCT")
    inventory = inventory_reference_data_silver(legacy_bronze, legacy_silver, target)
    assessment_rows = _assessment_rows(legacy_silver)
    records_by_revision = {
        str(row[0]): _record_rows(legacy_silver, str(row[0])) for row in assessment_rows
    }
    freezes = _freeze_rows(legacy_silver)
    roots = {str(row[9]) for row in assessment_rows} | {str(row[7]) for row in freezes}
    audit = _job_closure(legacy_silver, roots)
    inserted_assessments = inserted_records = inserted_jobs = inserted_events = inserted_freezes = 0

    target.execute("BEGIN TRANSACTION")
    try:
        for job_id in sorted(audit):
            job, events = audit[job_id]
            jobs_added, events_added = _copy_audit_job(target, job, events)
            inserted_jobs += jobs_added
            inserted_events += events_added

        for row in assessment_rows:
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
                    f"INSERT INTO silver.{ASSESSMENTS} VALUES (?,?,?,?,?,?,?,?,?,?,?)", list(row)
                )
                inserted_assessments += 1
            for record in records_by_revision[revision_id]:
                prior = target.execute(
                    f"SELECT revision_id,ordinal,source_observation_id,record_bytes,"
                    f"record_sha256,recorded_at FROM silver.{RECORDS} "
                    "WHERE revision_id=? AND ordinal=?",
                    [revision_id, record[1]],
                ).fetchall()
                if prior:
                    if len(prior) != 1 or tuple(prior[0]) != tuple(record):
                        raise ValueError("REFERENCE_MIGRATION_TARGET_RECORD_CONFLICT")
                else:
                    target.execute(
                        f"INSERT INTO silver.{RECORDS} VALUES (?,?,?,?,?,?)", list(record)
                    )
                    inserted_records += 1

        for freeze in freezes:
            _required(target, "silver", FREEZES, "REFERENCE_MIGRATION_TARGET_FREEZE_TABLE_MISSING")
            prior = target.execute(
                f"SELECT session_freeze_id,underlying,session_id,methodology_id,"
                f"session_frozen_at,record_sha256,record_bytes,audit_job_id,recorded_at "
                f"FROM silver.{FREEZES} WHERE session_freeze_id=?",
                [freeze[0]],
            ).fetchall()
            if prior:
                if len(prior) != 1 or tuple(prior[0]) != tuple(freeze):
                    raise ValueError("REFERENCE_MIGRATION_TARGET_FREEZE_CONFLICT")
            else:
                target.execute(f"INSERT INTO silver.{FREEZES} VALUES (?,?,?,?,?,?,?,?,?)", list(freeze))
                inserted_freezes += 1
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
        "inserted_audit_event_count": inserted_events,
        "inserted_freeze_count": inserted_freezes,
        "exact_retry": not any((
            inserted_assessments, inserted_records, inserted_jobs, inserted_events, inserted_freezes
        )),
        "decision_eligibility_asserted": False,
    }

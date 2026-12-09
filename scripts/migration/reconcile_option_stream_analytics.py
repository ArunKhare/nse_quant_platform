"""Read-only option-stream Silver/Gold lineage and semantic parity reconciliation."""

from __future__ import annotations

import hashlib
import json
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.option_stream_gold import COMMAND as OPTION_STREAM_GOLD_COMMAND
from nse_quant.data_platform.option_stream_gold import _verify_silver_audit
from scripts.migration.build_option_stream_silver import (
    live_bronze_snapshot_ids,
    read_bronze_payload,
)

REVISION_COLUMNS = (
    "revision_id",
    "bronze_snapshot_id",
    "bronze_capture_event_id",
    "bronze_envelope_hash",
    "bronze_recording_fingerprint",
    "bronze_source_label",
    "context_sha256",
    "observation_count",
    "quarantined_count",
)
OBSERVATION_COLUMNS = (
    "source_ordinal",
    "bronze_snapshot_id",
    "bronze_capture_event_id",
    "bronze_envelope_hash",
    "bronze_recording_fingerprint",
    "bronze_source_label",
    "ts",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "tradingsymbol",
    "instrument_token",
    "lot_size",
    "spot",
    "ltp",
    "bid",
    "ask",
    "volume",
    "oi",
    "iv",
    "delta",
    "gamma",
    "vega",
    "theta",
    "quote_status",
    "payload_json",
    "quality_status",
    "quality_reason",
)


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _silver_job_verified(
    conn: Any,
    *,
    job_id: str,
    revision_id: str,
    context_sha256: str,
) -> bool:
    try:
        return _verify_silver_audit(
            conn,
            job_id=job_id,
            revision_id=revision_id,
            context_sha256=context_sha256,
        )
    except (ValueError, duckdb.Error):
        return False


def _gold_job_verified(
    conn: Any,
    *,
    feature_revision_id: str,
    feature_context_sha256: str,
    job_id: str,
) -> bool:
    jobs = conn.execute(
        "SELECT command_name, scope_ref, config_hash, parent_job_id "
        "FROM medallion_audit.jobs WHERE job_id=?",
        [job_id],
    ).fetchall()
    history = conn.execute(
        "SELECT event_index, state FROM medallion_audit.job_events "
        "WHERE job_id=? ORDER BY event_index",
        [job_id],
    ).fetchall()
    return (
        jobs
        == [(
            OPTION_STREAM_GOLD_COMMAND,
            "sha256:" + feature_revision_id,
            feature_context_sha256,
            None,
        )]
        and [(row[0], row[1]) for row in history]
        == [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
    )


def _normalized_feature(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, (bytes, bytearray)):
        raise ValueError("OPTION_STREAM_FEATURE_CONTEXT_INVALID")
    value = json.loads(bytes(raw))
    if not isinstance(value, dict):
        raise ValueError("OPTION_STREAM_FEATURE_CONTEXT_INVALID")
    value.pop("silver_audit_job_id", None)
    return value


def _revision_rows(conn: Any) -> list[tuple[Any, ...]]:
    columns = ", ".join(REVISION_COLUMNS) + ", recorded_at, job_id"
    return conn.execute(
        f"SELECT {columns} FROM silver.option_stream_revisions ORDER BY revision_id"
    ).fetchall()


def _observations(conn: Any, revision_id: str) -> list[tuple[Any, ...]]:
    columns = ", ".join(OBSERVATION_COLUMNS)
    return conn.execute(
        f"SELECT {columns} FROM silver.option_stream_observations "
        "WHERE revision_id=? ORDER BY source_ordinal",
        [revision_id],
    ).fetchall()


def _feature_set(conn: Any, revision_id: str) -> tuple[Any, ...] | None:
    rows = conn.execute(
        """
        SELECT feature_revision_id, silver_revision_id, feature_context,
               feature_context_sha256
        FROM gold.option_chain_feature_sets
        WHERE silver_revision_id=?
        """,
        [revision_id],
    ).fetchall()
    if len(rows) > 1:
        raise ValueError("OPTION_STREAM_GOLD_REVISION_CONFLICT")
    return rows[0] if rows else None


def _feature_observations(conn: Any, feature_revision_id: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        """
        SELECT feature_ordinal, feature_record
        FROM gold.option_chain_feature_observations
        WHERE feature_revision_id=?
        ORDER BY feature_ordinal
        """,
        [feature_revision_id],
    ).fetchall()


def _revision_set_differences(
    source_silver_ids: set[str],
    target_silver_ids: set[str],
    source_gold_ids: set[str],
    target_gold_ids: set[str],
) -> dict[str, list[str]]:
    """Return target-only/source-only Silver and Gold revision identities."""
    return {
        "target_only_silver_revisions": sorted(target_silver_ids - source_silver_ids),
        "source_only_silver_revisions": sorted(source_silver_ids - target_silver_ids),
        "target_only_gold_revisions": sorted(target_gold_ids - source_gold_ids),
        "source_only_gold_revisions": sorted(source_gold_ids - target_gold_ids),
    }



def _uses_unified_silver(source_silver_path: Path, owner_db_path: Path) -> bool:
    """Return whether the Silver source is the unified owner database."""
    return source_silver_path.expanduser().resolve() == owner_db_path.expanduser().resolve()


def reconcile_option_stream_analytics(
    source_bronze_path: Path,
    source_silver_path: Path,
    source_gold_path: Path,
    owner_db_path: Path,
) -> dict[str, Any]:
    """Compare all audited legacy Silver/Gold revisions with exact unified results."""
    paths = (source_bronze_path, source_silver_path, source_gold_path, owner_db_path)
    if any(path.is_symlink() or not path.is_file() for path in paths):
        raise ValueError("OPTION_STREAM_PARITY_DATABASE_MISSING_OR_UNSAFE")
    resolved = tuple(path.resolve() for path in paths)
    if resolved[0] in {resolved[2], resolved[3]} or resolved[2] == resolved[3]:
        raise ValueError("OPTION_STREAM_PARITY_BRONZE_GOLD_OWNER_PATH_CONFLICT")
    unified_silver = _uses_unified_silver(source_silver_path, owner_db_path)
    if not unified_silver and len(set(resolved)) != 4:
        raise ValueError("OPTION_STREAM_PARITY_DATABASES_MUST_BE_DISTINCT")
    source_hashes = [_sha_file(path) for path in resolved[:3]]
    missing_silver: list[str] = []
    missing_source_silver: list[str] = []
    silver_mismatches: list[str] = []
    missing_gold: list[str] = []
    gold_mismatches: list[str] = []
    with ExitStack() as stack:
        source_bronze = stack.enter_context(
            duckdb.connect(str(resolved[0]), read_only=True)
        )
        source_gold = stack.enter_context(
            duckdb.connect(str(resolved[2]), read_only=True)
        )
        owner = stack.enter_context(
            duckdb.connect(str(resolved[3]), read_only=True)
        )
        source_silver = (
            owner
            if unified_silver
            else stack.enter_context(
                duckdb.connect(str(resolved[1]), read_only=True)
            )
        )
        BronzeEventStore(source_bronze).verify_target()
        BronzeEventStore(owner).verify_target()
        revisions = _revision_rows(source_silver)
        target_revisions = {row[0]: row for row in _revision_rows(owner)}
        revision_pins = {
            (row[5], row[1], row[2], row[3], row[4])
            for row in revisions
        }
        source_candidates = live_bronze_snapshot_ids(source_bronze)
        for pins in source_candidates:
            if tuple(pins) not in revision_pins:
                missing_source_silver.append(":".join(pins))
        for revision in revisions:
            (
                revision_id, snapshot_id, capture_event_id, envelope_hash,
                recording_fingerprint, source_label, context_sha256,
                observation_count, _quarantined_count, _recorded_at, source_job_id,
            ) = revision
            if not isinstance(source_job_id, str) or not _silver_job_verified(
                source_silver,
                job_id=source_job_id,
                revision_id=revision_id,
                context_sha256=context_sha256,
            ):
                silver_mismatches.append(f"{revision_id}:SOURCE_AUDIT")
                continue
            try:
                read_bronze_payload(
                    source_bronze,
                    source_label=source_label,
                    snapshot_id=snapshot_id,
                    capture_event_id=capture_event_id,
                    envelope_hash=envelope_hash,
                    expected_recording_fingerprint=recording_fingerprint,
                )
            except (ValueError, KeyError, TypeError) as exc:
                silver_mismatches.append(f"{revision_id}:BRONZE:{type(exc).__name__}")
                continue
            target_revision = target_revisions.get(revision_id)
            if target_revision is None:
                missing_silver.append(revision_id)
                continue
            if tuple(target_revision[: len(REVISION_COLUMNS)]) != tuple(
                revision[: len(REVISION_COLUMNS)]
            ):
                silver_mismatches.append(revision_id)
                continue
            source_observations = _observations(source_silver, revision_id)
            target_observations = _observations(owner, revision_id)
            if (
                len(source_observations) != observation_count
                or len(target_observations) != observation_count
                or source_observations != target_observations
            ):
                silver_mismatches.append(f"{revision_id}:OBSERVATIONS")
                continue
            target_job_id = target_revision[-1]
            if not isinstance(target_job_id, str) or not _silver_job_verified(
                owner,
                job_id=target_job_id,
                revision_id=revision_id,
                context_sha256=context_sha256,
            ):
                silver_mismatches.append(f"{revision_id}:TARGET_AUDIT")
                continue

            source_feature = _feature_set(source_gold, revision_id)
            target_feature = _feature_set(owner, revision_id)
            if source_feature is None or target_feature is None:
                missing_gold.append(revision_id)
                continue
            source_feature_id, source_silver_id, source_context, source_context_sha = source_feature
            target_feature_id, target_silver_id, target_context, target_context_sha = target_feature
            if (
                source_silver_id != revision_id
                or target_silver_id != revision_id
                or _sha(bytes(source_context)) != source_context_sha
                or _sha(bytes(target_context)) != target_context_sha
                or source_feature_id != target_feature_id
                or b'"silver_audit_verified":true' not in bytes(source_context)
                or b'"silver_audit_verified":true' not in bytes(target_context)
                or b'"decision_eligibility_asserted":false' not in bytes(source_context)
                or b'"decision_eligibility_asserted":false' not in bytes(target_context)
                or _normalized_feature(source_context) != _normalized_feature(target_context)
            ):
                gold_mismatches.append(revision_id)
                continue
            source_attempts = source_gold.execute(
                "SELECT job_id FROM gold.option_chain_feature_attempts WHERE feature_revision_id=?",
                [source_feature_id],
            ).fetchall()
            target_attempts = owner.execute(
                "SELECT job_id FROM gold.option_chain_feature_attempts WHERE feature_revision_id=?",
                [target_feature_id],
            ).fetchall()
            source_gold_verified = any(
                _gold_job_verified(
                    source_gold,
                    feature_revision_id=source_feature_id,
                    feature_context_sha256=source_context_sha,
                    job_id=attempt[0],
                )
                for attempt in source_attempts
            )
            target_gold_verified = any(
                _gold_job_verified(
                    owner,
                    feature_revision_id=target_feature_id,
                    feature_context_sha256=target_context_sha,
                    job_id=attempt[0],
                )
                for attempt in target_attempts
            )
            if not source_gold_verified or not target_gold_verified:
                gold_mismatches.append(f"{revision_id}:AUDIT")
                continue
            source_features = _feature_observations(source_gold, source_feature_id)
            target_features = _feature_observations(owner, target_feature_id)
            if (
                len(source_features) != len(target_features)
                or [
                    (row[0], _normalized_feature(row[1])) for row in source_features
                ]
                != [
                    (row[0], _normalized_feature(row[1])) for row in target_features
                ]
            ):
                gold_mismatches.append(f"{revision_id}:FEATURES")

        source_revision_ids = {str(row[0]) for row in revisions}
        target_revision_ids = {str(row[0]) for row in target_revisions.values()}
        source_gold_revision_ids = {
            str(row[0])
            for row in source_gold.execute(
                "SELECT silver_revision_id FROM gold.option_chain_feature_sets"
            ).fetchall()
        }
        target_gold_revision_ids = {
            str(row[0])
            for row in owner.execute(
                "SELECT silver_revision_id FROM gold.option_chain_feature_sets"
            ).fetchall()
        }
        source_gold_orphans = len(source_gold_revision_ids - source_revision_ids)
        target_gold_orphans = len(target_gold_revision_ids - target_revision_ids)
        revision_differences = _revision_set_differences(
            source_revision_ids,
            target_revision_ids,
            source_gold_revision_ids,
            target_gold_revision_ids,
        )
    source_stable = all(
        _sha_file(path) == digest
        for path, digest in zip(resolved[:3], source_hashes, strict=True)
    )
    complete = (
        source_stable
        and bool(revisions)
        and not missing_silver
        and not missing_source_silver
        and not silver_mismatches
        and not missing_gold
        and not gold_mismatches
        and source_gold_orphans == 0
        and target_gold_orphans == 0
        and not any(revision_differences.values())
    )
    report = {
        "schema_version": "option-stream-silver-gold-reconciliation@1",
        "source_bronze_database_sha256": source_hashes[0],
        "source_silver_database_sha256": source_hashes[1],
        "source_silver_storage_layout": (
            "UNIFIED_OWNER" if unified_silver else "LEGACY_SIDECAR"
        ),
        "silver_comparison_mode": (
            "OWNER_SELF_AUDIT_AND_BRONZE_LINEAGE"
            if unified_silver
            else "LEGACY_TO_UNIFIED_SEMANTIC_PARITY"
        ),
        "source_gold_database_sha256": source_hashes[2],
        "source_live_bronze_candidate_count": len(source_candidates),
        "source_silver_revision_count": len(revisions),
        "target_silver_revision_count": len(target_revisions),
        "missing_silver_revisions": sorted(missing_silver),
        "missing_source_silver_revisions": sorted(missing_source_silver),
        "source_gold_orphan_count": source_gold_orphans,
        "target_gold_orphan_count": target_gold_orphans,
        **revision_differences,
        "silver_replay_mismatches": sorted(silver_mismatches),
        "missing_gold_revisions": sorted(missing_gold),
        "gold_replay_mismatches": sorted(gold_mismatches),
        "source_files_stable": source_stable,
        "status": "PASS" if complete else "FAIL",
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return report


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

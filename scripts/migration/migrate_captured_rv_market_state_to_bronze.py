"""Import replay-verified immutable market-state snapshots into unified Bronze.

Source JSON and referenced history artifacts are hash-verified before import.
The configured Medallion owner performs all target writes under its exclusive
store lock. No feature is recalculated and no decision eligibility is asserted.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform.bronze import BronzeEvent
from nse_quant.data_platform.medallion_capture_consumer import (
    CAPTURED_RV_MAX_SNAPSHOT_BYTES,
    configured_consumer,
)

MAX_SNAPSHOT_BYTES = CAPTURED_RV_MAX_SNAPSHOT_BYTES
MAX_BATCH_ARTIFACT_BYTES = 16 * 1024 * 1024
METHOD_ID = (
    "DuckDBStore.refresh_latest_spot_feature@1;"
    "max_closes=51;min_closes=3;simple_pct_returns;sample_std;"
    "annualization=sqrt(252*375)"
)
REPLAY_STATUSES = {"MATCH", "INSUFFICIENT", "NO_CAPTURED_RV"}
RECOVERY_STATUS = "REPLAY_MATCH_FULL_INPUT_VERIFIED"


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _has_symlink_component(path: Path) -> bool:
    candidate = path.expanduser()
    return any(part.is_symlink() for part in (candidate, *candidate.parents))


def _sha256_file(path: Path) -> tuple[str, int, int]:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"CAPTURED_RV_SOURCE_FILE_MISSING_OR_UNSAFE:{path}")
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError(f"CAPTURED_RV_SOURCE_FILE_CHANGED_DURING_HASH:{path}")
    return digest.hexdigest(), before.st_size, before.st_mtime_ns


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("CAPTURED_RV_DUPLICATE_JSON_KEY")
        result[key] = value
    return result


def _read_json(raw: bytes) -> dict[str, Any]:
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    if not isinstance(value, dict):
        raise ValueError("CAPTURED_RV_JSON_OBJECT_REQUIRED")
    return value


def _aware_datetime(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"CAPTURED_RV_{field.upper()}_MISSING")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"CAPTURED_RV_{field.upper()}_MUST_BE_AWARE")
    return parsed


def _resolve_inside(root: Path, value: object, field: str) -> Path:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"CAPTURED_RV_{field.upper()}_PATH_MISSING")
    candidate = Path(value)
    raw_path = candidate if candidate.is_absolute() else root / candidate
    if _has_symlink_component(raw_path):
        raise ValueError(f"CAPTURED_RV_{field.upper()}_PATH_SYMLINK")
    resolved = raw_path.resolve()
    try:
        resolved.relative_to(root.resolve())
    except ValueError as exc:
        raise ValueError(f"CAPTURED_RV_{field.upper()}_PATH_ESCAPES_ROOT") from exc
    if any(part.is_symlink() for part in (resolved, *resolved.parents)):
        raise ValueError(f"CAPTURED_RV_{field.upper()}_PATH_SYMLINK")
    return resolved


def _cached_file_hash(
    path: Path,
    cache: dict[Path, tuple[str, int, int]],
) -> tuple[str, int, int]:
    if path not in cache:
        cache[path] = _sha256_file(path)
    return cache[path]


def _verify_history_manifest(
    root: Path,
    snapshot: dict[str, Any],
    hash_cache: dict[Path, tuple[str, int, int]],
) -> str:
    reference = snapshot.get("history_manifest")
    if not isinstance(reference, dict):
        raise ValueError("CAPTURED_RV_HISTORY_MANIFEST_MISSING")
    relative = (
        reference.get("manifest_path")
        or reference.get("path")
        or reference.get("relative_path")
    )
    manifest_path = _resolve_inside(root, relative, "history_manifest")
    expected = reference.get("sha256") or reference.get("manifest_sha256")
    if not isinstance(expected, str) or len(expected) != 64:
        raise ValueError("CAPTURED_RV_HISTORY_MANIFEST_HASH_MISSING")
    actual, _size, _mtime = _cached_file_hash(manifest_path, hash_cache)
    if actual != expected.lower():
        raise ValueError("CAPTURED_RV_HISTORY_MANIFEST_HASH_MISMATCH")
    manifest_raw = manifest_path.read_bytes()
    if _sha256(manifest_raw) != actual:
        raise ValueError("CAPTURED_RV_HISTORY_MANIFEST_CHANGED_AFTER_HASH")
    manifest = _read_json(manifest_raw)
    datasets = manifest.get("datasets")
    if not isinstance(datasets, dict):
        raise ValueError("CAPTURED_RV_HISTORY_DATASETS_MISSING")
    candle_dataset = datasets.get("spot_candles_1m")
    if not isinstance(candle_dataset, dict):
        raise ValueError("CAPTURED_RV_SPOT_CANDLES_DATASET_MISSING")
    files = candle_dataset.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("CAPTURED_RV_SPOT_CANDLE_FILES_MISSING")
    for metadata in files:
        if not isinstance(metadata, dict):
            raise ValueError("CAPTURED_RV_PARQUET_METADATA_INVALID")
        relative_file = metadata.get("path") or metadata.get("relative_path")
        artifact_path = _resolve_inside(root, relative_file, "parquet")
        expected_file_hash = (
            metadata.get("sha256") or metadata.get("file_sha256")
        )
        if not isinstance(expected_file_hash, str) or len(expected_file_hash) != 64:
            raise ValueError("CAPTURED_RV_PARQUET_HASH_MISSING")
        actual_file_hash, _size, _mtime = _cached_file_hash(
            artifact_path, hash_cache
        )
        if actual_file_hash != expected_file_hash.lower():
            raise ValueError("CAPTURED_RV_PARQUET_HASH_MISMATCH")
    return actual


def _csv_rows(path: Path) -> dict[str, dict[str, str]]:
    if _has_symlink_component(path) or not path.is_file():
        raise ValueError(f"CAPTURED_RV_AUDIT_FILE_MISSING_OR_UNSAFE:{path}")
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    result: dict[str, dict[str, str]] = {}
    for row in rows:
        snapshot_id = row.get("snapshot_id")
        if not snapshot_id or snapshot_id in result:
            raise ValueError(f"CAPTURED_RV_AUDIT_ID_MISSING_OR_DUPLICATE:{path}")
        result[snapshot_id] = row
    return result


def _finite_rv(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("CAPTURED_RV_VALUE_MUST_BE_NUMERIC")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ValueError("CAPTURED_RV_VALUE_MUST_BE_FINITE_AND_NONNEGATIVE")
    return result


def prepare_import(
    *,
    root: Path,
    replay_audit: Path,
    recovery_audit: Path,
) -> tuple[tuple[BronzeEvent, ...], bytes, dict[str, Any]]:
    """Validate source coverage and produce deterministic immutable Bronze events."""
    root = root.expanduser()
    if _has_symlink_component(root):
        raise ValueError("CAPTURED_RV_SNAPSHOT_ROOT_MISSING_OR_UNSAFE")
    root = root.resolve()
    snapshot_dir = root / "snapshots"
    if not snapshot_dir.is_dir() or snapshot_dir.is_symlink():
        raise ValueError("CAPTURED_RV_SNAPSHOT_ROOT_MISSING_OR_UNSAFE")

    replay_rows = _csv_rows(replay_audit)
    recovery_rows = _csv_rows(recovery_audit)
    snapshot_paths = sorted(snapshot_dir.glob("*.json"))
    if not snapshot_paths:
        raise ValueError("CAPTURED_RV_SNAPSHOT_FILES_EMPTY")
    snapshot_ids = {path.stem for path in snapshot_paths}
    if snapshot_ids != set(replay_rows):
        raise ValueError("CAPTURED_RV_REPLAY_AUDIT_COVERAGE_MISMATCH")

    insufficient_ids = {
        snapshot_id
        for snapshot_id, row in replay_rows.items()
        if row.get("status") == "INSUFFICIENT"
    }
    if set(recovery_rows) != insufficient_ids:
        raise ValueError("CAPTURED_RV_RECOVERY_AUDIT_COVERAGE_MISMATCH")
    if any(row.get("status") != RECOVERY_STATUS for row in recovery_rows.values()):
        raise ValueError("CAPTURED_RV_RECOVERY_REPLAY_NOT_FULL_INPUT_VERIFIED")
    if any(row.get("status") not in REPLAY_STATUSES for row in replay_rows.values()):
        raise ValueError("CAPTURED_RV_INITIAL_REPLAY_HAS_UNACCEPTED_STATUS")

    hash_cache: dict[Path, tuple[str, int, int]] = {}
    events: list[BronzeEvent] = []
    source_manifest_rows: list[dict[str, Any]] = []
    measurement_count = 0
    absent_count = 0

    for snapshot_path in snapshot_paths:
        source_hash, size_bytes, mtime_ns = _sha256_file(snapshot_path)
        if size_bytes > MAX_SNAPSHOT_BYTES:
            raise ValueError("CAPTURED_RV_SNAPSHOT_BYTE_BOUND")
        raw = snapshot_path.read_bytes()
        if _sha256(raw) != source_hash:
            raise ValueError("CAPTURED_RV_SNAPSHOT_CHANGED_AFTER_HASH")
        snapshot = _read_json(raw)
        if snapshot.get("decision_eligibility_asserted") is not False:
            raise ValueError("CAPTURED_RV_SNAPSHOT_DECISION_ELIGIBILITY_NOT_FALSE")
        snapshot_id = snapshot_path.stem
        if snapshot.get("snapshot_id") != snapshot_id:
            raise ValueError("CAPTURED_RV_SNAPSHOT_ID_MISMATCH")
        run_id = snapshot.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("CAPTURED_RV_RUN_ID_MISSING")
        source_ts = _aware_datetime(snapshot.get("source_ts"), "source_ts")
        published_at = _aware_datetime(snapshot.get("published_at"), "published_at")
        feature = ((snapshot.get("spot") or {}).get("latest_feature") or {})
        if not isinstance(feature, dict):
            raise ValueError("CAPTURED_RV_LATEST_FEATURE_INVALID")
        option_features = snapshot.get("option_features") or {}
        feature_id = option_features.get("feature_id") if isinstance(option_features, dict) else None
        underlying = feature.get("symbol")
        if not underlying and feature_id:
            underlying = str(feature_id).split(":", 1)[0]
        if not isinstance(underlying, str) or not underlying.strip():
            raise ValueError("CAPTURED_RV_UNDERLYING_MISSING")

        captured_value = feature.get("rv_1m_30")
        replay_row = replay_rows[snapshot_id]
        recovery_row = recovery_rows.get(snapshot_id)
        if captured_value is None:
            if replay_row.get("status") != "NO_CAPTURED_RV":
                raise ValueError("CAPTURED_RV_AUDIT_ABSENCE_DISAGREEMENT")
            measurement_status = "MISSING_CAPTURED_VALUE"
            measurement_value = None
            absent_count += 1
        else:
            measurement_value = _finite_rv(captured_value)
            if replay_row.get("status") == "MATCH":
                audit_value = float(replay_row["captured_rv_1m_30"])
            elif replay_row.get("status") == "INSUFFICIENT" and recovery_row is not None:
                audit_value = float(recovery_row["captured_rv"])
            else:
                raise ValueError("CAPTURED_RV_AUDIT_VALUE_DISAGREEMENT")
            if not math.isclose(measurement_value, audit_value, rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError("CAPTURED_RV_AUDIT_VALUE_MISMATCH")
            measurement_status = "REPLAY_VERIFIED"
            measurement_count += 1

        manifest_hash = _verify_history_manifest(root, snapshot, hash_cache)
        events.append(
            BronzeEvent(
                source="market_state_snapshot",
                capture_session_id=run_id,
                source_record_id=snapshot_id,
                received_at=published_at,
                payload=raw,
                payload_format="market-state-snapshot@1",
                origin_kind="legacy_snapshot",
                exchange_ts=source_ts,
                instrument_ref=underlying,
            )
        )
        source_manifest_rows.append(
            {
                "relative_path": snapshot_path.relative_to(root).as_posix(),
                "snapshot_id": snapshot_id,
                "file_size_bytes": size_bytes,
                "file_mtime_ns": mtime_ns,
                "source_sha256": source_hash,
                "history_manifest_sha256": manifest_hash,
                "measurement_name": "spot.latest_feature.rv_1m_30",
                "measurement_status": measurement_status,
                "measurement_value": measurement_value,
                "measurement_ts": feature.get("ts"),
                "refreshed_at": feature.get("refreshed_at"),
                "source_ts": snapshot["source_ts"],
                "published_at": snapshot["published_at"],
                "run_id": run_id,
                "underlying": underlying,
                "method_id": METHOD_ID,
                "methodology_status": "REPLAY_VERIFIED" if measurement_value is not None else "NO_CAPTURED_VALUE",
                "decision_eligibility_asserted": False,
            }
        )

    if measurement_count + absent_count != len(events):
        raise ValueError("CAPTURED_RV_SOURCE_MEASUREMENT_TOTAL_MISMATCH")
    artifact_document = {
        "schema_version": "captured-rv-market-state-source-manifest@1",
        "method_id": METHOD_ID,
        "snapshot_count": len(events),
        "measurement_count": measurement_count,
        "absent_measurement_count": absent_count,
        "initial_replay_audit_sha256": _sha256(replay_audit.read_bytes()),
        "recovery_audit_sha256": _sha256(recovery_audit.read_bytes()),
        "source_files": source_manifest_rows,
        "decision_eligibility_asserted": False,
    }
    artifact = json.dumps(
        artifact_document, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()
    if len(artifact) > MAX_BATCH_ARTIFACT_BYTES:
        raise ValueError("CAPTURED_RV_SOURCE_MANIFEST_BYTE_BOUND")
    batch_key = "captured-rv-market-state-v1-" + _sha256(artifact)
    summary = {
        "status": "PLANNED",
        "snapshot_count": len(events),
        "measurement_count": measurement_count,
        "absent_measurement_count": absent_count,
        "source_manifest_sha256": _sha256(artifact),
        "batch_key": batch_key,
        "method_id": METHOD_ID,
        "decision_eligibility_asserted": False,
    }
    return tuple(events), artifact, summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/market_state"))
    parser.add_argument("--replay-audit", type=Path, default=Path("reports/captured-rv-replay-audit.csv"))
    parser.add_argument("--recovery-audit", type=Path, default=Path("reports/captured-rv-recovery-audit.csv"))
    parser.add_argument("--actor-id", default="captured-rv-market-state-migration")
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--output", type=Path, default=Path("reports/captured-rv-bronze-import.json"))
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)

    if not args.actor_id.strip():
        parser.error("--actor-id cannot be empty")
    if len(args.code_revision) != 40 or any(
        character not in "0123456789abcdef" for character in args.code_revision
    ):
        parser.error("--code-revision must be a lowercase 40-character Git SHA")
    output = args.output.expanduser()
    if _has_symlink_component(output):
        parser.error("Output must not traverse symlink components")

    events, artifact, summary = prepare_import(
        root=args.root.expanduser(),
        replay_audit=args.replay_audit.expanduser(),
        recovery_audit=args.recovery_audit.expanduser(),
    )
    if not args.execute:
        print(json.dumps(summary, sort_keys=True, indent=2))
        return 0

    consumer = configured_consumer(
        code_revision=args.code_revision,
        actor=args.actor_id,
        poll_seconds=1.0,
        enable_native_surface=False,
    )
    result = consumer.import_captured_rv_market_state_batch(
        events=events,
        input_artifact=artifact,
        batch_key=str(summary["batch_key"]),
        source_snapshot_count=int(summary["snapshot_count"]),
        captured_measurement_count=int(summary["measurement_count"]),
        absent_measurement_count=int(summary["absent_measurement_count"]),
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(
        json.dumps(result, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(output)
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0 if result.get("status") == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())

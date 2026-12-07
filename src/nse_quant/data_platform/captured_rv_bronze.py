"""Exact Bronze preservation of historical RV fields embedded in market_state_v1 snapshots.

The source JSON bytes remain the Bronze event payload. Two measurement rows
retain the distinct spot and option RV projections; this module never writes
Silver/Gold or asserts current analytical truth or decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore

VERSION = "captured-rv-market-state-bronze@1"
COMMAND = "ingest.captured_rv_market_state_snapshot@1"
SOURCE = "captured_market_state_snapshot"
PAYLOAD_FORMAT = "market_state_v1"
MEASUREMENTS = (
    "spot.latest_feature.rv_1m_30",
    "option_features.realized_vol",
)
MAX_SOURCE_BYTES = 1_048_576
DEFINITION = (
    VERSION,
    COMMAND,
    SOURCE,
    PAYLOAD_FORMAT,
    MEASUREMENTS,
    "exact original source JSON bytes; no canonical reserialization",
    "spot RV: 30 one-minute log returns; sample stddev; sqrt(252*375)",
    "option RV: simple percentage returns; sample stddev; sqrt(252); historical window unpinned",
    "historical evidence only; no Silver/Gold; no decision eligibility",
)


class Rejected(ValueError):
    """The source snapshot does not satisfy the retained-evidence contract."""


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _finite_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise Rejected("NONFINITE_SOURCE_JSON")
    return parsed


def _pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in items:
        if key in result:
            raise Rejected("DUPLICATE_SOURCE_JSON_KEY")
        result[key] = value
    return result


def _aware(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise Rejected(f"SOURCE_TIMESTAMP_REQUIRED:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise Rejected(f"SOURCE_TIMESTAMP_INVALID:{field}") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise Rejected(f"SOURCE_TIMESTAMP_MUST_BE_AWARE:{field}")
    return parsed.astimezone(UTC)


def _measurement_value(value: object, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise Rejected(f"MEASUREMENT_NUMERIC_VALUE_REQUIRED:{field}")
    result = float(value)
    if not math.isfinite(result):
        raise Rejected(f"MEASUREMENT_FINITE_VALUE_REQUIRED:{field}")
    return result


def _object(value: object, field: str) -> dict[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise Rejected(f"SOURCE_OBJECT_REQUIRED:{field}")
    return value


def decode_source(raw: bytes, *, filename: str) -> dict[str, Any]:
    """Validate identity/clocks and extract both independent historical RV values."""
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_SOURCE_BYTES:
        raise Rejected("SOURCE_SNAPSHOT_BYTE_BOUND")
    if not isinstance(filename, str) or not filename.endswith(".json"):
        raise Rejected("SOURCE_SNAPSHOT_FILENAME_INVALID")
    try:
        document = json.loads(
            raw,
            object_pairs_hook=_pairs,
            parse_float=_finite_float,
            parse_constant=lambda _value: (_ for _ in ()).throw(Rejected("NONFINITE_SOURCE_JSON")),
        )
    except Rejected:
        raise
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
        raise Rejected("SOURCE_SNAPSHOT_JSON_INVALID") from None
    if not isinstance(document, dict):
        raise Rejected("SOURCE_SNAPSHOT_OBJECT_REQUIRED")
    snapshot_id = document.get("snapshot_id")
    if (
        not isinstance(snapshot_id, str)
        or re.fullmatch(r"[a-f0-9]{32}", snapshot_id) is None
        or filename != f"{snapshot_id}.json"
    ):
        raise Rejected("SOURCE_SNAPSHOT_ID_FILENAME_MISMATCH")
    if document.get("schema_version") != PAYLOAD_FORMAT:
        raise Rejected("SOURCE_SNAPSHOT_SCHEMA_UNSUPPORTED")
    run_id = document.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise Rejected("SOURCE_RUN_ID_REQUIRED")
    if document.get("decision_eligibility_asserted") is not False:
        raise Rejected("SOURCE_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")

    source_ts = _aware(document.get("source_ts"), "source_ts")
    published_at = _aware(document.get("published_at"), "published_at")
    if source_ts > published_at:
        raise Rejected("SOURCE_PUBLICATION_PRECEDES_SOURCE_CLOCK")

    spot = _object(document.get("spot"), "spot")
    latest_feature = _object(spot.get("latest_feature"), "spot.latest_feature") if spot else None
    spot_value = _measurement_value(
        latest_feature.get("rv_1m_30") if latest_feature else None,
        MEASUREMENTS[0],
    )
    spot_ts = (
        _aware(latest_feature["ts"], "spot.latest_feature.ts")
        if latest_feature and latest_feature.get("ts") is not None
        else None
    )
    spot_refreshed = (
        _aware(latest_feature["refreshed_at"], "spot.latest_feature.refreshed_at")
        if latest_feature and latest_feature.get("refreshed_at") is not None
        else None
    )
    if spot_value is not None and spot_ts is None:
        raise Rejected("SPOT_RV_MEASUREMENT_CLOCK_REQUIRED")
    if spot_ts is not None and spot_ts > source_ts:
        raise Rejected("SPOT_RV_MEASUREMENT_AFTER_SOURCE_CLOCK")
    if spot_refreshed is not None and spot_refreshed > source_ts:
        raise Rejected("SPOT_RV_REFRESH_AFTER_SOURCE_CLOCK")

    option_features = _object(document.get("option_features"), "option_features")
    option_value = _measurement_value(
        option_features.get("realized_vol") if option_features else None,
        MEASUREMENTS[1],
    )
    option_ts = (
        _aware(option_features["ts"], "option_features.ts")
        if option_features and option_features.get("ts") is not None
        else None
    )
    if option_value is not None and option_ts is None:
        raise Rejected("OPTION_RV_MEASUREMENT_CLOCK_REQUIRED")
    if option_ts is not None and option_ts > source_ts:
        raise Rejected("OPTION_RV_MEASUREMENT_AFTER_SOURCE_CLOCK")

    return {
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "source_ts": source_ts,
        "published_at": published_at,
        "source_sha256": _sha(raw),
        "measurements": (
            {
                "measurement_name": MEASUREMENTS[0],
                "measurement_value": spot_value,
                "measurement_ts": spot_ts,
                "refreshed_at": spot_refreshed,
                "method_id": "spot-rv-1m-30-log-return-sample-std-annualized-252x375@1",
                "methodology_status": "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_UNPINNED",
            },
            {
                "measurement_name": MEASUREMENTS[1],
                "measurement_value": option_value,
                "measurement_ts": option_ts,
                "refreshed_at": None,
                "method_id": "option-rv-simple-return-sample-std-annualized-252@1",
                "methodology_status": "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_AND_WINDOW_UNPINNED",
            },
        ),
    }


def initialize(conn: Any) -> None:
    """Initialize only the two Bronze-owned preservation tables."""
    store = BronzeEventStore(conn)
    store.initialize()
    AuditLedger(conn).initialize()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.captured_rv_measurements (
            snapshot_id VARCHAR NOT NULL,
            capture_event_id VARCHAR NOT NULL,
            envelope_hash VARCHAR NOT NULL,
            measurement_name VARCHAR NOT NULL,
            measurement_value DOUBLE,
            measurement_status VARCHAR NOT NULL,
            measurement_ts TIMESTAMPTZ,
            refreshed_at TIMESTAMPTZ,
            source_ts TIMESTAMPTZ NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            run_id VARCHAR NOT NULL,
            method_id VARCHAR NOT NULL,
            methodology_status VARCHAR NOT NULL,
            source_sha256 VARCHAR NOT NULL,
            first_job_id VARCHAR NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL,
            PRIMARY KEY (snapshot_id, measurement_name)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.captured_rv_source_files (
            relative_path VARCHAR PRIMARY KEY,
            snapshot_id VARCHAR NOT NULL UNIQUE,
            file_size_bytes BIGINT NOT NULL,
            file_mtime_ns BIGINT NOT NULL,
            source_sha256 VARCHAR NOT NULL,
            capture_event_id VARCHAR NOT NULL,
            envelope_hash VARCHAR NOT NULL,
            first_job_id VARCHAR NOT NULL,
            imported_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    expected_columns = {
        "captured_rv_measurements": (
            "snapshot_id", "capture_event_id", "envelope_hash", "measurement_name",
            "measurement_value", "measurement_status", "measurement_ts", "refreshed_at", "source_ts",
            "published_at", "run_id", "method_id", "methodology_status",
            "source_sha256", "first_job_id", "decision_eligibility_asserted",
        ),
        "captured_rv_source_files": (
            "relative_path", "snapshot_id", "file_size_bytes", "file_mtime_ns",
            "source_sha256", "capture_event_id", "envelope_hash", "first_job_id",
            "imported_at",
        ),
    }
    for table, expected in expected_columns.items():
        actual = tuple(
            str(row[0])
            for row in conn.execute(f"DESCRIBE bronze.{table}").fetchall()
        )
        if actual != expected:
            raise Rejected("CAPTURED_RV_BRONZE_SCHEMA_MISMATCH")


def preserve_snapshot_file(
    conn: Any,
    *,
    source_root: Path,
    source_path: Path,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Preserve one immutable market_state_v1 file and its two RV measurements."""
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise Rejected("CAPTURED_RV_ACTOR_REQUIRED")
    if not isinstance(code_revision, str) or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None:
        raise Rejected("CAPTURED_RV_CODE_REVISION_REQUIRED")
    root = source_root.expanduser()
    path = source_path.expanduser()
    if any(part.is_symlink() for part in (root, *root.parents)) or any(
        part.is_symlink() for part in (path, *path.parents)
    ):
        raise Rejected("CAPTURED_RV_SYMLINK_REJECTED")
    resolved_root = root.resolve()
    resolved_path = path.resolve()
    if resolved_root not in resolved_path.parents or not resolved_path.is_file():
        raise Rejected("CAPTURED_RV_SOURCE_PATH_OUTSIDE_ROOT")
    relative_path = resolved_path.relative_to(resolved_root).as_posix()
    stat = resolved_path.stat()
    if stat.st_size <= 0 or stat.st_size > MAX_SOURCE_BYTES:
        raise Rejected("SOURCE_SNAPSHOT_BYTE_BOUND")
    current = conn.execute(
        """
        SELECT snapshot_id, file_size_bytes, file_mtime_ns, source_sha256,
               capture_event_id, envelope_hash
        FROM bronze.captured_rv_source_files
        WHERE relative_path=?
        """,
        [relative_path],
    ).fetchone()
    if current is not None and current[1] == stat.st_size and current[2] == stat.st_mtime_ns:
        return {
            "status": "ALREADY_RECORDED",
            "snapshot_id": current[0],
            "source_sha256": current[3],
            "capture_event_id": current[4],
            "envelope_hash": current[5],
            "measurement_count": 2,
            "decision_eligibility_asserted": False,
        }

    raw = resolved_path.read_bytes()
    after_read = resolved_path.stat()
    if (
        after_read.st_size != stat.st_size
        or after_read.st_mtime_ns != stat.st_mtime_ns
        or len(raw) != stat.st_size
    ):
        raise Rejected("CAPTURED_RV_SOURCE_CHANGED_DURING_READ")
    decoded = decode_source(raw, filename=resolved_path.name)
    snapshot_id = decoded["snapshot_id"]
    if current is not None and current[0] != snapshot_id:
        raise Rejected("CAPTURED_RV_SOURCE_PATH_IDENTITY_CHANGED")
    source_sha256 = decoded["source_sha256"]
    source_label = f"market_state_snapshot:{snapshot_id}"
    capture_session_id = _sha(_canonical([VERSION, source_label]))
    event = BronzeEvent(
        SOURCE,
        capture_session_id,
        snapshot_id,
        decoded["published_at"],
        raw,
        PAYLOAD_FORMAT,
        "legacy_snapshot",
        exchange_ts=decoded["source_ts"],
    )
    batch_key = _sha(_canonical([VERSION, snapshot_id]))
    store = BronzeEventStore(conn)
    store.verify_target()
    ledger = AuditLedger(conn)
    expected_fingerprint = _sha(
        _canonical(
            {
                "input_file_hash": source_sha256,
                "events": [(event.capture_event_id, event.envelope_hash)],
            }
        )
    )
    existing_batch = conn.execute(
        "SELECT batch_fingerprint FROM bronze.ingest_batches WHERE batch_key=?",
        [batch_key],
    ).fetchone()
    if existing_batch is not None and existing_batch[0] != expected_fingerprint:
        raise Rejected("CAPTURED_RV_EXISTING_BATCH_CONFLICT")
    artifact = conn.execute(
        "SELECT artifact_bytes FROM bronze.input_artifacts WHERE artifact_hash=?",
        [source_sha256],
    ).fetchone()
    if artifact is not None and bytes(artifact[0]) != raw:
        raise Rejected("CAPTURED_RV_INPUT_ARTIFACT_CONFLICT")
    existing_variant = conn.execute(
        """
        SELECT envelope_hash, payload, payload_hash, envelope_json
        FROM bronze.event_variants
        WHERE capture_event_id=?
        """,
        [event.capture_event_id],
    ).fetchall()
    if existing_batch is not None and len(existing_variant) != 1:
        raise Rejected("CAPTURED_RV_EXISTING_BATCH_EVENT_MISSING")
    if existing_batch is None and existing_variant:
        raise Rejected("CAPTURED_RV_ORPHAN_EVENT_VARIANT")
    if existing_variant and (
        existing_variant[0][0] != event.envelope_hash
        or bytes(existing_variant[0][1]) != raw
        or existing_variant[0][2] != source_sha256
        or existing_variant[0][3] != event.envelope_json
    ):
        raise Rejected("CAPTURED_RV_EXISTING_EVENT_CONFLICT")

    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + batch_key,
        code_revision=code_revision,
        config_hash=_sha(_canonical([DEFINITION, snapshot_id, source_sha256])),
    )
    with ledger.execution(job_id):
        receipt = store.append_batch(
            (event,),
            batch_key=batch_key,
            input_artifact=raw,
            job_id=job_id,
        )
        if receipt.conflict_variants:
            raise Rejected("CAPTURED_RV_BRONZE_EVENT_VARIANT_CONFLICT")
        conn.execute("BEGIN TRANSACTION")
        try:
            for measurement in decoded["measurements"]:
                values = (
                    snapshot_id,
                    event.capture_event_id,
                    event.envelope_hash,
                    measurement["measurement_name"],
                    measurement["measurement_value"],
                    "PRESENT" if measurement["measurement_value"] is not None else "MISSING",
                    measurement["measurement_ts"],
                    measurement["refreshed_at"],
                    decoded["source_ts"],
                    decoded["published_at"],
                    decoded["run_id"],
                    measurement["method_id"],
                    measurement["methodology_status"],
                    source_sha256,
                    False,
                )
                existing = conn.execute(
                    """
                    SELECT snapshot_id,capture_event_id,envelope_hash,measurement_name,
                           measurement_value,measurement_status,measurement_ts,refreshed_at,source_ts,
                           published_at,run_id,method_id,methodology_status,source_sha256,
                           decision_eligibility_asserted
                    FROM bronze.captured_rv_measurements
                    WHERE snapshot_id=? AND measurement_name=?
                    """,
                    [snapshot_id, measurement["measurement_name"]],
                ).fetchone()
                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO bronze.captured_rv_measurements
                        (snapshot_id,capture_event_id,envelope_hash,measurement_name,
                         measurement_value,measurement_status,measurement_ts,refreshed_at,source_ts,
                         published_at,run_id,method_id,methodology_status,source_sha256,
                         first_job_id,decision_eligibility_asserted)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        """,
                        [*values[:14], job_id, False],
                    )
                elif tuple(existing) != values:
                    raise Rejected("CAPTURED_RV_MEASUREMENT_FIRST_WRITE_CONFLICT")

            source_row = conn.execute(
                """
                SELECT snapshot_id,source_sha256,capture_event_id,envelope_hash
                FROM bronze.captured_rv_source_files WHERE relative_path=?
                """,
                [relative_path],
            ).fetchone()
            if source_row is None:
                conn.execute(
                    """
                    INSERT INTO bronze.captured_rv_source_files
                    VALUES (?,?,?,?,?,?,?,?,?)
                    """,
                    [
                        relative_path,
                        snapshot_id,
                        stat.st_size,
                        stat.st_mtime_ns,
                        source_sha256,
                        event.capture_event_id,
                        event.envelope_hash,
                        job_id,
                        datetime.now(UTC),
                    ],
                )
            elif source_row != (snapshot_id, source_sha256, event.capture_event_id, event.envelope_hash):
                raise Rejected("CAPTURED_RV_SOURCE_FILE_FIRST_WRITE_CONFLICT")
            else:
                conn.execute(
                    """
                    UPDATE bronze.captured_rv_source_files
                    SET file_size_bytes=?, file_mtime_ns=?
                    WHERE relative_path=?
                    """,
                    [stat.st_size, stat.st_mtime_ns, relative_path],
                )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    return {
        "status": "ALREADY_RECORDED" if receipt.already_committed else "RECORDED",
        "snapshot_id": snapshot_id,
        "source_sha256": source_sha256,
        "capture_event_id": event.capture_event_id,
        "envelope_hash": event.envelope_hash,
        "batch_fingerprint": receipt.batch_fingerprint,
        "measurement_count": 2,
        "present_measurements": sum(item["measurement_value"] is not None for item in decoded["measurements"]),
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }

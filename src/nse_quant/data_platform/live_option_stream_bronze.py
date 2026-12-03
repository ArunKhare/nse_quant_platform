"""Live enriched option-stream Bronze capture owned by the Kite process.

The capture rows are built from the in-memory, timestamped provider batch.
Calculated IV/Greeks remain explicitly derived fields in this legacy enriched
contract; native raw option-chain snapshots use a separate Bronze contract.
This module writes only the dedicated append-only Bronze database.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.native_option_chain_snapshot import canonical, json_safe

VERSION = "live-option-stream-bronze@2"
COMMAND = "ingest.live_option_stream_snapshot@2"
SOURCE = "kite_live_option_stream"
PAYLOAD_FORMAT = "live-option-stream-snapshot@2"
MAX_ROWS = 10_000


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def resolve_code_revision() -> str:
    """Resolve the deployed Git revision without inventing a synthetic identity."""
    for name in ("NSE_QUANT_CODE_REVISION", "GIT_COMMIT", "SOURCE_VERSION"):
        value = os.environ.get(name)
        if value is not None:
            if re.fullmatch(r"[a-f0-9]{40}", value) is None:
                raise ValueError("OPTION_STREAM_BRONZE_CODE_REVISION_INVALID")
            return value
    repository_root = Path(__file__).resolve().parents[3]
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=repository_root,
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError("OPTION_STREAM_BRONZE_CODE_REVISION_UNAVAILABLE") from exc
    revision = result.stdout.strip()
    if re.fullmatch(r"[a-f0-9]{40}", revision) is None:
        raise ValueError("OPTION_STREAM_BRONZE_CODE_REVISION_INVALID")
    return revision


def option_stream_bronze_path(settings: Any) -> Path:
    """Resolve the dedicated option-stream Bronze file under the governed root."""
    medallion = getattr(settings, "medallion", None)
    if medallion is None or medallion.enabled is not True or medallion.bronze.enabled is not True:
        raise ValueError("OPTION_STREAM_MEDALLION_BRONZE_DISABLED")
    return (
        Path(medallion.bronze.root_path).expanduser()
        / "option_stream"
        / "option_stream_bronze.duckdb"
    )


def _snapshot_payload(
    *,
    underlying: str,
    snapshot_ts: datetime,
    expiry: date,
    run_id: str,
    rows: list[dict[str, Any]],
) -> tuple[str, bytes]:
    if not isinstance(underlying, str) or not underlying or underlying != underlying.strip():
        raise ValueError("OPTION_STREAM_UNDERLYING_REQUIRED")
    if not isinstance(run_id, str) or not run_id or run_id != run_id.strip():
        raise ValueError("OPTION_STREAM_CAPTURE_RUN_REQUIRED")
    if (
        not isinstance(snapshot_ts, datetime)
        or snapshot_ts.tzinfo is None
        or snapshot_ts.utcoffset() is None
    ):
        raise ValueError("OPTION_STREAM_AWARE_CAPTURE_TIMESTAMP_REQUIRED")
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
        raise ValueError("OPTION_STREAM_ROW_BOUND")
    normalized_rows: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict) or row.get("underlying") != underlying:
            raise ValueError("OPTION_STREAM_ROW_UNDERLYING_MISMATCH")
        row_ts = row.get("ts")
        if not isinstance(row_ts, datetime) or row_ts.tzinfo is None or row_ts.utcoffset() is None:
            raise ValueError("OPTION_STREAM_ROW_TIMESTAMP_INVALID")
        if row_ts.astimezone(UTC) != snapshot_ts.astimezone(UTC):
            raise ValueError("OPTION_STREAM_ROW_TIMESTAMP_MISMATCH")
        row_expiry = row.get("expiry")
        if isinstance(row_expiry, datetime):
            row_expiry = row_expiry.date()
        if row_expiry != expiry:
            raise ValueError("OPTION_STREAM_ROW_EXPIRY_MISMATCH")
        normalized_rows.append(dict(row))
    source_label = (
        f"kite_live_option_stream:{run_id}:"
        f"{snapshot_ts.astimezone(UTC).isoformat()}:{expiry.isoformat()}"
    )
    document = {
        "artifact_format": PAYLOAD_FORMAT,
        "source_label": source_label,
        "snapshot": {
            "underlying": underlying,
            "trading_date": snapshot_ts.astimezone(UTC).date().isoformat(),
            "snapshot_ts": snapshot_ts.astimezone(UTC).isoformat(),
            "expiry": expiry.isoformat(),
            "rows": normalized_rows,
        },
    }
    payload = canonical(json_safe(document))
    if len(payload) > 16_777_216:
        raise ValueError("OPTION_STREAM_SNAPSHOT_BYTE_BOUND")
    return source_label, payload


def build_live_option_stream_capture_rows(
    *,
    snapshots: list[Any],
    ticks: dict[int, dict[str, Any]],
) -> list[tuple[date, list[dict[str, Any]]]]:
    """Build the legacy enriched option-stream contract from the in-memory capture batch.

    This deliberately performs no database reads. The caller must refresh quote
    marks/analytics before invoking it; IV/Greeks remain derived fields and are
    not relabelled as raw provider observations.
    """
    grouped: dict[date, list[dict[str, Any]]] = {}
    for snapshot in snapshots:
        if (
            not isinstance(snapshot.ts, datetime)
            or snapshot.ts.tzinfo is None
            or snapshot.ts.utcoffset() is None
        ):
            raise ValueError("OPTION_STREAM_AWARE_CAPTURE_TIMESTAMP_REQUIRED")
        expiry = snapshot.expiry
        if isinstance(expiry, datetime):
            expiry = expiry.date()
        if not isinstance(expiry, date):
            raise ValueError("LIVE_OPTION_STREAM_EXPIRY_REQUIRED")
        for quote in snapshot.quotes:
            instrument = quote.instrument
            token = instrument.instrument_token
            tick = ticks.get(token, {})
            grouped.setdefault(expiry, []).append(
                {
                    "ts": snapshot.ts,
                    "underlying": snapshot.underlying,
                    "expiry": expiry,
                    "strike": instrument.strike,
                    "option_type": instrument.option_type.value,
                    "tradingsymbol": instrument.tradingsymbol,
                    "instrument_token": token,
                    "lot_size": instrument.lot_size,
                    "spot": snapshot.spot,
                    "ltp": tick.get("ltp", quote.ltp),
                    "bid": tick.get("bid", quote.bid),
                    "ask": tick.get("ask", quote.ask),
                    "volume": tick.get("volume", quote.volume),
                    "oi": tick.get("oi", quote.oi),
                    "iv": quote.iv,
                    "delta": quote.delta,
                    "gamma": quote.gamma,
                    "vega": quote.vega,
                    "theta": quote.theta,
                    "quote_status": "ready" if tick else "missing",
                    "payload_json": json.dumps(tick, default=str),
                }
            )
    return sorted(grouped.items(), key=lambda item: item[0])


def preserve_live_option_stream_snapshots(
    settings: Any,
    *,
    underlying: str,
    snapshot_ts: datetime,
    run_id: str,
    snapshots: list[tuple[date, list[dict[str, Any]]]],
    actor_id: str,
    code_revision: str,
) -> list[dict[str, Any]]:
    """Append one immutable live Bronze event per expiry after full prevalidation."""
    if not isinstance(actor_id, str) or not 1 <= len(actor_id.encode()) <= 128:
        raise ValueError("OPTION_STREAM_BRONZE_ACTOR_REQUIRED")
    if not isinstance(code_revision, str) or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None:
        raise ValueError("OPTION_STREAM_BRONZE_CODE_REVISION_REQUIRED")
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError("OPTION_STREAM_EXPIRY_SNAPSHOTS_REQUIRED")
    expiries = [item[0] for item in snapshots]
    if len(set(expiries)) != len(expiries):
        raise ValueError("OPTION_STREAM_DUPLICATE_EXPIRY_SNAPSHOT")

    prepared: list[tuple[str, bytes, str, str, BronzeEvent, int]] = []
    for expiry, rows in snapshots:
        source_label, payload = _snapshot_payload(
            underlying=underlying,
            snapshot_ts=snapshot_ts,
            expiry=expiry,
            run_id=run_id,
            rows=rows,
        )
        snapshot_id = _sha(payload)
        batch_key = _sha(canonical([COMMAND, source_label, snapshot_id]))
        event = BronzeEvent(
            source=SOURCE,
            capture_session_id=run_id,
            source_record_id=snapshot_id,
            received_at=snapshot_ts.astimezone(UTC),
            payload=payload,
            payload_format=PAYLOAD_FORMAT,
            origin_kind="live_provider",
        )
        prepared.append((source_label, payload, snapshot_id, batch_key, event, len(rows)))

    path = option_stream_bronze_path(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    receipts: list[dict[str, Any]] = []
    with duckdb.connect(str(path)) as bronze:
        ledger = AuditLedger(bronze)
        ledger.initialize()
        store = BronzeEventStore(bronze)
        store.initialize()
        for source_label, payload, snapshot_id, batch_key, event, row_count in prepared:
            expected_fingerprint = _sha(
                json.dumps(
                    {
                        "input_file_hash": snapshot_id,
                        "events": [(event.capture_event_id, event.envelope_hash)],
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode()
            )
            existing = bronze.execute(
                "SELECT batch_fingerprint,job_id FROM bronze.ingest_batches WHERE batch_key=?",
                [batch_key],
            ).fetchone()
            if existing is not None:
                if existing[0] != expected_fingerprint:
                    raise ValueError("OPTION_STREAM_BRONZE_BATCH_IDENTITY_CONFLICT")
                variants = bronze.execute(
                    "SELECT payload,payload_hash,capture_event_id,envelope_hash,origin_kind,"
                    "first_job_id,envelope_json FROM bronze.event_variants "
                    "WHERE capture_event_id=? AND envelope_hash=? LIMIT 2",
                    [event.capture_event_id, event.envelope_hash],
                ).fetchall()
                artifacts = bronze.execute(
                    "SELECT artifact_bytes,first_job_id FROM bronze.input_artifacts "
                    "WHERE artifact_hash=? LIMIT 2",
                    [snapshot_id],
                ).fetchall()
                audit = bronze.execute(
                    "SELECT command_name,scope_ref,config_hash,code_revision,parent_job_id "
                    "FROM medallion_audit.jobs WHERE job_id=? LIMIT 2",
                    [existing[1]],
                ).fetchall()
                history = bronze.execute(
                    "SELECT event_index,state FROM medallion_audit.job_events "
                    "WHERE job_id=? ORDER BY event_index",
                    [existing[1]],
                ).fetchall()
                expected_scope = _sha(canonical([VERSION, source_label]))
                expected_config = _sha(canonical([VERSION, PAYLOAD_FORMAT, snapshot_id]))
                if (
                    len(variants) != 1
                    or bytes(variants[0][0]) != payload
                    or variants[0][1] != snapshot_id
                    or variants[0][2:5] != (
                        event.capture_event_id,
                        event.envelope_hash,
                        "live_provider",
                    )
                    or variants[0][5] != existing[1]
                    or variants[0][6] != event.envelope_json
                    or len(artifacts) != 1
                    or bytes(artifacts[0][0]) != payload
                    or artifacts[0][1] != existing[1]
                    or len(audit) != 1
                    or audit[0][0] != COMMAND
                    or audit[0][1] != "sha256:" + expected_scope
                    or audit[0][2] != expected_config
                    or not isinstance(audit[0][3], str)
                    or re.fullmatch(r"[a-f0-9]{40}", audit[0][3]) is None
                    or audit[0][4] is not None
                    or [(item[0], item[1]) for item in history]
                    != [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
                ):
                    raise ValueError("OPTION_STREAM_BRONZE_EXISTING_RECORDING_INVALID")
                receipts.append(
                    {
                        "source_label": source_label,
                        "snapshot_id": snapshot_id,
                        "capture_event_id": event.capture_event_id,
                        "envelope_hash": event.envelope_hash,
                        "recording_fingerprint": existing[0],
                        "job_id": existing[1],
                        "row_count": row_count,
                        "expiry": source_label.rsplit(":", 1)[-1],
                        "origin_kind": "live_provider",
                        "decision_eligibility_asserted": False,
                        "status": "ALREADY_RECORDED",
                    }
                )
                continue
            scope = _sha(canonical([VERSION, source_label]))
            job_id = ledger.plan_job(
                command_name=COMMAND,
                actor_id=actor_id,
                code_revision=code_revision,
                scope_ref="sha256:" + scope,
                config_hash=_sha(canonical([VERSION, PAYLOAD_FORMAT, snapshot_id])),
            )
            with ledger.execution(job_id):
                receipt = store.append_batch(
                    (event,),
                    batch_key=batch_key,
                    input_artifact=payload,
                    job_id=job_id,
                    max_events=1,
                    max_payload_bytes=settings.medallion.bronze.max_payload_bytes,
                )
                if (
                    receipt.inserted_variants != 1
                    or receipt.exact_retries
                    or receipt.conflict_variants
                    or receipt.already_committed
                ):
                    raise ValueError("OPTION_STREAM_BRONZE_FIRST_WRITE_NOT_UNIQUE")
            receipts.append(
                {
                    "source_label": source_label,
                    "snapshot_id": snapshot_id,
                    "capture_event_id": event.capture_event_id,
                    "envelope_hash": event.envelope_hash,
                    "recording_fingerprint": expected_fingerprint,
                    "job_id": job_id,
                    "row_count": row_count,
                    "expiry": source_label.rsplit(":", 1)[-1],
                    "origin_kind": "live_provider",
                    "decision_eligibility_asserted": False,
                    "status": "RECORDED",
                }
            )
    return receipts


def preserve_live_option_stream_snapshot(
    settings: Any,
    *,
    underlying: str,
    snapshot_ts: datetime,
    expiry: date,
    run_id: str,
    rows: list[dict[str, Any]],
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Compatibility wrapper for a single-expiry live option-stream snapshot."""
    receipts = preserve_live_option_stream_snapshots(
        settings,
        underlying=underlying,
        snapshot_ts=snapshot_ts,
        run_id=run_id,
        snapshots=[(expiry, rows)],
        actor_id=actor_id,
        code_revision=code_revision,
    )
    return receipts[0]

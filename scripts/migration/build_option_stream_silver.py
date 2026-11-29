"""Build Silver option-stream observations from a dedicated Medallion Bronze database.

Safety:
- Reads only Bronze.
- Writes only to a dedicated Silver database.
- Accepts historical_import and explicitly captured live_provider option-stream snapshots.
- Never acquires live data or writes to operational stores.
- Idempotent by exact Bronze recording identity and Silver revision identity.
- Preserves missing values; does not fill, interpolate, or repair data.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.live_option_stream_bronze import (
    COMMAND as LIVE_BRONZE_COMMAND,
)
from nse_quant.data_platform.live_option_stream_bronze import (
    VERSION as LIVE_BRONZE_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    canonical,
    json_safe,
    sha,
)

SILVER_COMMAND = "normalize.option_stream_silver@2"
SILVER_VERSION = "option-stream-silver@2"
BRONZE_PAYLOAD_FORMAT = "legacy-option-stream-snapshot@1"
LIVE_BRONZE_PAYLOAD_FORMAT = "live-option-stream-snapshot@2"
LIVE_BRONZE_SOURCE = "kite_live_option_stream"

SILVER_DDL = """
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE IF NOT EXISTS silver.option_stream_observations (
    revision_id VARCHAR NOT NULL,
    source_ordinal BIGINT NOT NULL,
    bronze_snapshot_id VARCHAR NOT NULL,
    bronze_capture_event_id VARCHAR NOT NULL,
    bronze_envelope_hash VARCHAR NOT NULL,
    bronze_recording_fingerprint VARCHAR NOT NULL,
    bronze_source_label VARCHAR NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    underlying VARCHAR NOT NULL,
    expiry DATE,
    strike DOUBLE,
    option_type VARCHAR,
    tradingsymbol VARCHAR,
    instrument_token BIGINT,
    lot_size BIGINT,
    spot DOUBLE,
    ltp DOUBLE,
    bid DOUBLE,
    ask DOUBLE,
    volume BIGINT,
    oi BIGINT,
    iv DOUBLE,
    delta DOUBLE,
    gamma DOUBLE,
    vega DOUBLE,
    theta DOUBLE,
    quote_status VARCHAR,
    payload_json VARCHAR,
    quality_status VARCHAR NOT NULL,
    quality_reason VARCHAR,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (revision_id, source_ordinal)
);
CREATE TABLE IF NOT EXISTS silver.option_stream_revisions (
    revision_id VARCHAR PRIMARY KEY,
    bronze_snapshot_id VARCHAR NOT NULL,
    bronze_capture_event_id VARCHAR NOT NULL,
    bronze_envelope_hash VARCHAR NOT NULL,
    bronze_recording_fingerprint VARCHAR NOT NULL,
    bronze_source_label VARCHAR NOT NULL,
    context_sha256 VARCHAR NOT NULL,
    observation_count BIGINT NOT NULL,
    quarantined_count BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    job_id VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.option_stream_attempts (
    revision_id VARCHAR PRIMARY KEY,
    job_id VARCHAR NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);
"""


def ensure_silver(conn: duckdb.DuckDBPyConnection) -> None:
    AuditLedger(conn).initialize()
    conn.execute(SILVER_DDL)
    conn.execute("ALTER TABLE silver.option_stream_revisions ADD COLUMN IF NOT EXISTS job_id VARCHAR")


def bronze_snapshot_ids(
    bronze_conn: duckdb.DuckDBPyConnection,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
) -> list[tuple[str, str, str, str, str]]:
    """Return historical-import snapshots for the explicit migration CLI."""
    rows = bronze_conn.execute(
        """
        SELECT
            json_extract_string(decode(e.payload), '$.source_label') AS source_label,
            sha256(e.payload) AS snapshot_id,
            e.capture_event_id,
            e.envelope_hash,
            b.batch_fingerprint
        FROM bronze.event_variants AS e
        INNER JOIN bronze.ingest_batches AS b
            ON b.batch_key = e.first_batch_key
        WHERE e.origin_kind = 'historical_import'
          AND e.payload_format = ?
          AND e.source = 'legacy_option_stream_historical_import'
          AND json_extract_string(decode(e.payload), '$.snapshot.underlying') = ?
          AND e.received_at >= ?
          AND e.received_at < ?
        ORDER BY e.received_at
        """,
        [
            BRONZE_PAYLOAD_FORMAT,
            underlying,
            datetime.combine(start_date, datetime.min.time()).isoformat(),
            (datetime.combine(end_date, datetime.min.time()) + timedelta(days=1)).isoformat(),
        ],
    ).fetchall()
    return [(row[0], row[1], row[2], row[3], row[4]) for row in rows]


def live_bronze_snapshot_ids(
    bronze_conn: duckdb.DuckDBPyConnection,
) -> list[tuple[str, str, str, str, str]]:
    """Return exact live-provider snapshot pins in Bronze append order."""
    rows = bronze_conn.execute(
        """
        SELECT
            json_extract_string(decode(e.payload), '$.source_label'),
            sha256(e.payload),
            e.capture_event_id,
            e.envelope_hash,
            b.batch_fingerprint
        FROM bronze.event_variants AS e
        INNER JOIN bronze.ingest_batches AS b
            ON b.batch_key = e.first_batch_key
        WHERE e.origin_kind = 'live_provider'
          AND e.payload_format = ?
          AND e.source = ?
        ORDER BY e.ingest_sequence
        """,
        [LIVE_BRONZE_PAYLOAD_FORMAT, LIVE_BRONZE_SOURCE],
    ).fetchall()
    return [(row[0], row[1], row[2], row[3], row[4]) for row in rows]


def read_bronze_payload(
    bronze_conn: duckdb.DuckDBPyConnection,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    expected_recording_fingerprint: str | None = None,
) -> bytes:
    from nse_quant.data_platform.bronze import BronzeEvent

    rows = bronze_conn.execute(
        """
        SELECT e.payload, e.payload_hash, e.source, e.capture_session_id,
               e.source_record_id, e.received_at, e.exchange_ts,
               e.payload_format, e.origin_kind, e.envelope_json,
               e.first_batch_key, e.first_job_id, b.batch_fingerprint,
               b.input_file_hash, b.input_events, b.inserted_variants,
               b.exact_retries, b.conflict_variants, b.job_id, b.committed_at
        FROM bronze.event_variants AS e
        INNER JOIN bronze.ingest_batches AS b
            ON b.batch_key = e.first_batch_key
        WHERE e.capture_event_id = ? AND e.envelope_hash = ?
        LIMIT 2
        """,
        [capture_event_id, envelope_hash],
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("Expected exactly one Bronze variant for snapshot pins")
    (
        raw,
        payload_hash,
        source,
        session_id,
        source_record_id,
        received_at,
        exchange_ts,
        payload_format,
        origin_kind,
        envelope_json,
        batch_key,
        first_job_id,
        batch_fingerprint,
        input_file_hash,
        input_events,
        inserted_variants,
        exact_retries,
        conflict_variants,
        batch_job_id,
        batch_committed_at,
    ) = rows[0]
    payload = bytes(raw)
    if (
        sha(payload) != snapshot_id
        or sha(payload) != payload_hash
        or (expected_recording_fingerprint is not None and batch_fingerprint != expected_recording_fingerprint)
    ):
        raise ValueError("Bronze payload or recording fingerprint does not match exact pins")
    try:
        envelope = json.loads(envelope_json)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValueError("Bronze event envelope is malformed") from exc
    event = BronzeEvent(
        source=source,
        capture_session_id=session_id,
        source_record_id=source_record_id,
        received_at=received_at,
        payload=payload,
        payload_format=payload_format,
        origin_kind=origin_kind,
        exchange_ts=exchange_ts,
        provider_event_id=envelope.get("provider_event_id"),
        instrument_ref=envelope.get("instrument_ref"),
    )
    if (
        event.capture_event_id != capture_event_id
        or event.envelope_hash != envelope_hash
        or event.envelope_json != envelope_json
        or event.source_record_id != snapshot_id
        or event.origin_kind not in {"historical_import", "live_provider"}
        or (
            event.origin_kind == "historical_import"
            and (source != "legacy_option_stream_historical_import" or payload_format != BRONZE_PAYLOAD_FORMAT)
        )
        or (
            event.origin_kind == "live_provider"
            and (source != LIVE_BRONZE_SOURCE or payload_format != LIVE_BRONZE_PAYLOAD_FORMAT)
        )
        or not batch_key
    ):
        raise ValueError("Bronze event envelope or source contract mismatch")
    decoded = json.loads(payload)
    if decoded.get("source_label") != source_label or decoded.get("artifact_format") != payload_format:
        raise ValueError("Bronze payload source label or format does not match pins")
    if origin_kind == "live_provider":
        artifact_rows = bronze_conn.execute(
            "SELECT artifact_bytes,first_job_id FROM bronze.input_artifacts WHERE artifact_hash=? LIMIT 2",
            [snapshot_id],
        ).fetchall()
        if len(artifact_rows) != 1 or bytes(artifact_rows[0][0]) != payload or artifact_rows[0][1] != batch_job_id:
            raise ValueError("LIVE_OPTION_STREAM_BRONZE_INPUT_ARTIFACT_MISMATCH")
        expected_batch_key = sha(canonical([LIVE_BRONZE_COMMAND, source_label, snapshot_id]))
        expected_scope = sha(canonical([LIVE_BRONZE_VERSION, source_label]))
        expected_config = sha(canonical([LIVE_BRONZE_VERSION, LIVE_BRONZE_PAYLOAD_FORMAT, snapshot_id]))
        if (
            batch_key != expected_batch_key
            or first_job_id != batch_job_id
            or input_file_hash != snapshot_id
            or input_events != 1
            or inserted_variants != 1
            or exact_retries != 0
            or conflict_variants != 0
            or exchange_ts is not None
        ):
            raise ValueError("LIVE_OPTION_STREAM_BRONZE_BATCH_CONTRACT_MISMATCH")
        audit = bronze_conn.execute(
            "SELECT command_name,scope_ref,config_hash,code_revision,parent_job_id,created_at "
            "FROM medallion_audit.jobs WHERE job_id=? LIMIT 2",
            [batch_job_id],
        ).fetchall()
        if len(audit) != 1:
            raise ValueError("LIVE_OPTION_STREAM_BRONZE_AUDIT_JOB_MISSING")
        command, scope_ref, config_hash, code_revision, parent_job_id, created_at = audit[0]
        history = bronze_conn.execute(
            "SELECT event_index,state,recorded_at FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index",
            [batch_job_id],
        ).fetchall()
        if (
            command != LIVE_BRONZE_COMMAND
            or scope_ref != "sha256:" + expected_scope
            or config_hash != expected_config
            or not isinstance(code_revision, str)
            or len(code_revision) != 40
            or any(character not in "0123456789abcdef" for character in code_revision)
            or parent_job_id is not None
            or [(item[0], item[1]) for item in history] != [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
        ):
            raise ValueError("LIVE_OPTION_STREAM_BRONZE_AUDIT_BINDING_MISMATCH")
        planned_at, running_at, succeeded_at = (item[2] for item in history)
        snapshot_ts = datetime.fromisoformat(decoded["snapshot"]["snapshot_ts"])
        if (
            not created_at <= planned_at <= running_at <= succeeded_at
            or not running_at <= batch_committed_at <= succeeded_at
            or received_at.astimezone(UTC) != snapshot_ts.astimezone(UTC)
            or received_at.astimezone(UTC) > batch_committed_at.astimezone(UTC)
        ):
            raise ValueError("LIVE_OPTION_STREAM_BRONZE_AUDIT_CLOCK_MISMATCH")
    return payload


def normalize_row(
    row: dict[str, Any],
    *,
    source_ordinal: int,
    snapshot_ts: datetime,
    underlying: str,
) -> tuple[dict[str, Any], str | None]:
    def optional_float(key: str) -> float | None:
        value = row.get(key)
        if value is None:
            return None
        try:
            result = float(value)
        except (TypeError, ValueError):
            return None
        if result != result or result in (float("inf"), float("-inf")):
            return None
        return result

    def optional_int(key: str) -> int | None:
        value = row.get(key)
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def optional_text(key: str) -> str | None:
        value = row.get(key)
        return str(value) if value is not None else None

    expiry = row.get("expiry")
    if isinstance(expiry, datetime):
        expiry_date = expiry.date()
    elif isinstance(expiry, date):
        expiry_date = expiry
    elif isinstance(expiry, str):
        try:
            expiry_date = date.fromisoformat(expiry)
        except ValueError:
            expiry_date = None
    else:
        expiry_date = None

    observation: dict[str, Any] = {
        "source_ordinal": source_ordinal,
        "ts": snapshot_ts,
        "underlying": underlying,
        "expiry": expiry_date,
        "strike": optional_float("strike"),
        "option_type": optional_text("option_type"),
        "tradingsymbol": optional_text("tradingsymbol"),
        "instrument_token": optional_int("instrument_token"),
        "lot_size": optional_int("lot_size"),
        "spot": optional_float("spot"),
        "ltp": optional_float("ltp"),
        "bid": optional_float("bid"),
        "ask": optional_float("ask"),
        "volume": optional_int("volume"),
        "oi": optional_int("oi"),
        "iv": optional_float("iv"),
        "delta": optional_float("delta"),
        "gamma": optional_float("gamma"),
        "vega": optional_float("vega"),
        "theta": optional_float("theta"),
        "quote_status": optional_text("quote_status"),
        "payload_json": optional_text("payload_json"),
    }

    if expiry_date is None:
        return observation, "MISSING_OR_INVALID_EXPIRY"
    option_type = observation["option_type"]
    if option_type is not None and option_type not in {"CE", "PE"}:
        return observation, "INVALID_OPTION_TYPE"
    strike = observation["strike"]
    if strike is not None and strike < 0:
        return observation, "NEGATIVE_STRIKE"
    spot = observation["spot"]
    if spot is not None and spot <= 0:
        return observation, "NON_POSITIVE_SPOT"
    ltp = observation["ltp"]
    bid = observation["bid"]
    ask = observation["ask"]
    if (ltp is not None and ltp < 0) or (bid is not None and bid < 0) or (ask is not None and ask < 0):
        return observation, "NEGATIVE_PRICE"
    volume = observation["volume"]
    oi = observation["oi"]
    if (volume is not None and volume < 0) or (oi is not None and oi < 0):
        return observation, "NEGATIVE_VOLUME_OR_OI"
    return observation, None


def revision_id_for(
    *,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    recording_fingerprint: str,
) -> str:
    return sha(
        canonical(
            [
                SILVER_VERSION,
                SILVER_COMMAND,
                snapshot_id,
                capture_event_id,
                envelope_hash,
                recording_fingerprint,
            ]
        )
    )


def already_built(
    silver_conn: duckdb.DuckDBPyConnection,
    *,
    revision_id: str,
) -> bool:
    row = silver_conn.execute(
        "SELECT 1 FROM silver.option_stream_revisions WHERE revision_id = ?",
        [revision_id],
    ).fetchone()
    return row is not None


def build_silver_snapshot(
    bronze_conn: duckdb.DuckDBPyConnection | None,
    silver_conn: duckdb.DuckDBPyConnection,
    *,
    source_label: str,
    snapshot_id: str,
    capture_event_id: str,
    envelope_hash: str,
    recording_fingerprint: str,
    actor_id: str,
    code_revision: str,
    payload: bytes | None = None,
) -> dict[str, Any]:
    revision_id = revision_id_for(
        snapshot_id=snapshot_id,
        capture_event_id=capture_event_id,
        envelope_hash=envelope_hash,
        recording_fingerprint=recording_fingerprint,
    )
    if already_built(silver_conn, revision_id=revision_id):
        return {"revision_id": revision_id, "status": "SKIPPED"}

    if payload is None:
        if bronze_conn is None:
            raise ValueError("BRONZE_CONNECTION_REQUIRED_WHEN_PAYLOAD_NOT_PRELOADED")
        payload = read_bronze_payload(
            bronze_conn,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
            expected_recording_fingerprint=recording_fingerprint,
        )
    elif sha(payload) != snapshot_id:
        raise ValueError("Preloaded Bronze payload does not match exact snapshot pin")
    document = json.loads(payload)
    if (
        not isinstance(document, dict)
        or document.get("source_label") != source_label
        or document.get("artifact_format") not in {BRONZE_PAYLOAD_FORMAT, LIVE_BRONZE_PAYLOAD_FORMAT}
    ):
        raise ValueError("OPTION_STREAM_BRONZE_PAYLOAD_CONTRACT_MISMATCH")
    live_payload = document["artifact_format"] == LIVE_BRONZE_PAYLOAD_FORMAT
    snapshot = document.get("snapshot")
    expected_snapshot_keys = {"underlying", "trading_date", "snapshot_ts", "rows"}
    if live_payload:
        expected_snapshot_keys.add("expiry")
    if not isinstance(snapshot, dict) or set(snapshot) != expected_snapshot_keys:
        raise ValueError("OPTION_STREAM_BRONZE_SNAPSHOT_SCHEMA_MISMATCH")
    snapshot_ts = datetime.fromisoformat(snapshot["snapshot_ts"])
    if snapshot_ts.tzinfo is None or snapshot_ts.utcoffset() is None:
        raise ValueError("OPTION_STREAM_SNAPSHOT_TIMESTAMP_MUST_BE_AWARE")
    underlying = snapshot["underlying"]
    rows = snapshot["rows"]
    live_expiry = date.fromisoformat(snapshot["expiry"]) if live_payload else None
    expected_trading_date = (
        snapshot_ts.astimezone(UTC).date()
        if document["artifact_format"] == LIVE_BRONZE_PAYLOAD_FORMAT
        else snapshot_ts.date()
    )
    if (
        not isinstance(underlying, str)
        or not underlying.strip()
        or not isinstance(rows, list)
        or not 1 <= len(rows) <= 10_000
        or date.fromisoformat(snapshot["trading_date"]) != expected_trading_date
    ):
        raise ValueError("OPTION_STREAM_BRONZE_SNAPSHOT_CONTENT_INVALID")
    for row in rows:
        if not isinstance(row, dict) or row.get("underlying") != underlying:
            raise ValueError("OPTION_STREAM_BRONZE_ROW_UNDERLYING_MISMATCH")
        if live_payload and date.fromisoformat(row["expiry"]) != live_expiry:
            raise ValueError("OPTION_STREAM_BRONZE_ROW_EXPIRY_MISMATCH")
        row_ts = row.get("ts")
        if not isinstance(row_ts, str):
            raise ValueError("OPTION_STREAM_BRONZE_ROW_TIMESTAMP_MISSING")
        parsed_row_ts = datetime.fromisoformat(row_ts)
        if (
            parsed_row_ts.tzinfo is None
            or parsed_row_ts.utcoffset() is None
            or parsed_row_ts.astimezone(UTC) != snapshot_ts.astimezone(UTC)
        ):
            raise ValueError("OPTION_STREAM_BRONZE_ROW_TIMESTAMP_MISMATCH")

    observations: list[tuple[Any, ...]] = []
    quarantined = 0
    for ordinal, row in enumerate(rows):
        observation, reason = normalize_row(
            row,
            source_ordinal=ordinal,
            snapshot_ts=snapshot_ts,
            underlying=underlying,
        )
        quality_status = "QUARANTINED" if reason else "VALID"
        quarantined += int(reason is not None)
        observations.append(
            (
                revision_id,
                observation["source_ordinal"],
                snapshot_id,
                capture_event_id,
                envelope_hash,
                recording_fingerprint,
                source_label,
                observation["ts"],
                observation["underlying"],
                observation["expiry"],
                observation["strike"],
                observation["option_type"],
                observation["tradingsymbol"],
                observation["instrument_token"],
                observation["lot_size"],
                observation["spot"],
                observation["ltp"],
                observation["bid"],
                observation["ask"],
                observation["volume"],
                observation["oi"],
                observation["iv"],
                observation["delta"],
                observation["gamma"],
                observation["vega"],
                observation["theta"],
                observation["quote_status"],
                observation["payload_json"],
                quality_status,
                reason,
                None,
            )
        )

    context = canonical(
        json_safe(
            {
                "version": SILVER_VERSION,
                "command": SILVER_COMMAND,
                "bronze_pins": {
                    "source_label": source_label,
                    "snapshot_id": snapshot_id,
                    "capture_event_id": capture_event_id,
                    "envelope_hash": envelope_hash,
                    "recording_fingerprint": recording_fingerprint,
                },
                "observation_count": len(rows),
                "quarantined_count": quarantined,
            }
        )
    )
    context_hash = sha(context)

    ledger = AuditLedger(silver_conn)
    job_id = ledger.plan_job(
        command_name=SILVER_COMMAND,
        actor_id=actor_id,
        code_revision=code_revision,
        scope_ref="sha256:" + revision_id,
        config_hash=context_hash,
    )
    with ledger.execution(job_id):
        silver_conn.execute("BEGIN TRANSACTION")
        try:
            recorded_at = datetime.now(UTC)
            observations = [(*observation[:-1], recorded_at) for observation in observations]
            silver_conn.execute(
                """
                INSERT INTO silver.option_stream_revisions (
                    revision_id, bronze_snapshot_id, bronze_capture_event_id,
                    bronze_envelope_hash, bronze_recording_fingerprint,
                    bronze_source_label, context_sha256, observation_count,
                    quarantined_count, recorded_at, job_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    revision_id,
                    snapshot_id,
                    capture_event_id,
                    envelope_hash,
                    recording_fingerprint,
                    source_label,
                    context_hash,
                    len(rows),
                    quarantined,
                    recorded_at,
                    job_id,
                ],
            )
            silver_conn.executemany(
                """
                INSERT INTO silver.option_stream_observations (
                    revision_id, source_ordinal, bronze_snapshot_id,
                    bronze_capture_event_id, bronze_envelope_hash,
                    bronze_recording_fingerprint, bronze_source_label,
                    ts, underlying, expiry, strike, option_type, tradingsymbol,
                    instrument_token, lot_size, spot, ltp, bid, ask, volume, oi,
                    iv, delta, gamma, vega, theta, quote_status, payload_json,
                    quality_status, quality_reason, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                observations,
            )
            silver_conn.execute(
                "INSERT INTO silver.option_stream_attempts VALUES (?,?,?)",
                [revision_id, job_id, recorded_at],
            )
            silver_conn.execute("COMMIT")
        except BaseException:
            silver_conn.execute("ROLLBACK")
            raise

    return {
        "revision_id": revision_id,
        "status": "BUILT",
        "observation_count": len(rows),
        "quarantined_count": quarantined,
        "job_id": job_id,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-db", type=Path, required=True)
    parser.add_argument("--silver-db", type=Path, required=True)
    parser.add_argument("--underlying", default="NIFTY")
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--actor-id", default="silver-builder")
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--mode", choices=["dry-run", "apply"], default="dry-run")
    args = parser.parse_args()

    if args.start_date > args.end_date:
        raise ValueError("--start-date must be <= --end-date")
    if args.bronze_db.resolve() == args.silver_db.resolve():
        raise ValueError("--bronze-db and --silver-db must be different files")

    bronze_conn = duckdb.connect(str(args.bronze_db), read_only=True)
    silver_conn = duckdb.connect(str(args.silver_db))
    try:
        BronzeEventStore(bronze_conn).verify_target()
        ensure_silver(silver_conn)
        snapshots = bronze_snapshot_ids(
            bronze_conn,
            underlying=args.underlying,
            start_date=args.start_date,
            end_date=args.end_date,
        )
        print(f"Discovered {len(snapshots)} Bronze snapshots")

        built = skipped = failed = 0
        for source_label, snapshot_id, capture_event_id, envelope_hash, recording_fingerprint in snapshots:
            if args.mode == "dry-run":
                print(f"DRY-RUN snapshot_id={snapshot_id} source_label={source_label}")
                continue
            try:
                result = build_silver_snapshot(
                    bronze_conn,
                    silver_conn,
                    source_label=source_label,
                    snapshot_id=snapshot_id,
                    capture_event_id=capture_event_id,
                    envelope_hash=envelope_hash,
                    recording_fingerprint=recording_fingerprint,
                    actor_id=args.actor_id,
                    code_revision=args.code_revision,
                )
                if result["status"] == "SKIPPED":
                    skipped += 1
                    print(f"SKIPPED {snapshot_id}")
                else:
                    built += 1
                    print(
                        f"BUILT {snapshot_id} observations={result['observation_count']} "
                        f"quarantined={result['quarantined_count']}"
                    )
            except Exception as exc:
                failed += 1
                print(f"FAILED {snapshot_id} {type(exc).__name__}: {exc}")

        print(f"Complete: built={built} skipped={skipped} failed={failed} mode={args.mode}")
        return 0 if failed == 0 else 2
    finally:
        bronze_conn.close()
        silver_conn.close()


if __name__ == "__main__":
    raise SystemExit(main())

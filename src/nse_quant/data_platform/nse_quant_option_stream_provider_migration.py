"""Provider-only migration of legacy nse_quant.option_stream observations into Bronze.

The legacy table mixes provider observations, analytics and quality status. This
migration selects only the documented provider fields and preserves the earliest
retained normalized provider payload; it does not build Silver or Gold.
"""

from __future__ import annotations

import contextlib
import hashlib
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.json_codec import JSONDecodeError, canonical_hash_bytes, loads

COMMAND = "medallion.migrate_nse_quant_option_stream_provider_bronze@1"
SOURCE_TABLE = "main.option_stream"
PAYLOAD_FORMAT = "legacy-option-stream-provider-observation@1"
SOURCE_NAME = "kite_legacy_option_stream"
MAX_BATCH_SIZE = 50000
DERIVED_COLUMNS = frozenset({"iv", "delta", "gamma", "vega", "theta", "quote_status"})
SELECT_COLUMNS = (
    "run_id",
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
    "CAST(payload_json AS VARCHAR) AS payload_json",
)
REQUIRED_SOURCE_COLUMNS = frozenset(
    {
        "run_id",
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
    }
)

_PROJECTION_SCHEMA = pa.schema(
    [
        ("source_row_key", pa.string()),
        ("capture_event_id", pa.string()),
        ("envelope_hash", pa.string()),
        ("source", pa.string()),
        ("payload_hash", pa.string()),
        ("payload_format", pa.string()),
        ("schema_version", pa.int32()),
        ("run_id", pa.string()),
        ("snapshot_ts", pa.timestamp("us", tz="UTC")),
        ("received_at", pa.timestamp("us", tz="UTC")),
        ("received_at_basis", pa.string()),
        ("exchange_ts", pa.timestamp("us", tz="UTC")),
        ("underlying", pa.string()),
        ("expiry", pa.date32()),
        ("strike", pa.float64()),
        ("option_type", pa.string()),
        ("tradingsymbol", pa.string()),
        ("instrument_token", pa.int64()),
        ("lot_size", pa.int32()),
        ("spot", pa.float64()),
        ("ltp", pa.float64()),
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("volume", pa.int64()),
        ("oi", pa.int64()),
        ("provider_payload_json", pa.string()),
        ("provider_payload_hash", pa.string()),
        ("first_batch_key", pa.string()),
        ("first_job_id", pa.string()),
        ("recorded_at", pa.timestamp("us", tz="UTC")),
    ]
)

_AUDIT_SCHEMA = pa.schema(
    [
        ("source_row_key", pa.string()),
        ("source_payload_hash", pa.string()),
        ("source_capture_event_id", pa.string()),
        ("source_envelope_hash", pa.string()),
        ("source_run_id", pa.string()),
        ("source_snapshot_ts", pa.timestamp("us", tz="UTC")),
        ("source_underlying", pa.string()),
        ("source_instrument_token", pa.int64()),
        ("target_batch_key", pa.string()),
        ("target_batch_fingerprint", pa.string()),
        ("target_first_job_id", pa.string()),
        ("migration_job_id", pa.string()),
        ("status", pa.string()),
        ("migrated_at", pa.timestamp("us", tz="UTC")),
    ]
)


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, ensure_ascii=False)


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _aware(value: object, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"OPTION_STREAM_PROVIDER_{field.upper()}_INVALID") from exc
    else:
        raise ValueError(f"OPTION_STREAM_PROVIDER_{field.upper()}_MISSING")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"OPTION_STREAM_PROVIDER_{field.upper()}_MUST_BE_AWARE")
    return parsed.astimezone(UTC)


def _optional_aware(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def _ensure_schema(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bronze.option_stream_provider_observations (
            source_row_key VARCHAR PRIMARY KEY,
            capture_event_id VARCHAR NOT NULL,
            envelope_hash VARCHAR NOT NULL,
            source VARCHAR NOT NULL,
            payload_hash VARCHAR NOT NULL,
            payload_format VARCHAR NOT NULL,
            schema_version INTEGER NOT NULL,
            run_id VARCHAR NOT NULL,
            snapshot_ts TIMESTAMPTZ NOT NULL,
            received_at TIMESTAMPTZ NOT NULL,
            received_at_basis VARCHAR NOT NULL,
            exchange_ts TIMESTAMPTZ,
            underlying VARCHAR NOT NULL,
            expiry DATE NOT NULL,
            strike DOUBLE NOT NULL,
            option_type VARCHAR NOT NULL,
            tradingsymbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            lot_size INTEGER,
            spot DOUBLE,
            ltp DOUBLE,
            bid DOUBLE,
            ask DOUBLE,
            volume BIGINT,
            oi BIGINT,
            provider_payload_json VARCHAR NOT NULL,
            provider_payload_hash VARCHAR NOT NULL,
            first_batch_key VARCHAR NOT NULL,
            first_job_id VARCHAR NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL,
            UNIQUE (capture_event_id, envelope_hash)
        )
    """)
    AuditLedger(conn).register_contract(
        DatasetContract(
            name="bronze.option_stream_provider_observations",
            version="1",
            layer=Layer.BRONZE,
            write_policy=WritePolicy.APPEND_OBSERVATIONS,
            entity_keys=("source_row_key",),
            required_columns=(
                "source_row_key",
                "capture_event_id",
                "envelope_hash",
                "source",
                "payload_hash",
                "payload_format",
                "schema_version",
                "run_id",
                "snapshot_ts",
                "received_at",
                "received_at_basis",
                "exchange_ts",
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
                "provider_payload_json",
                "provider_payload_hash",
                "first_batch_key",
                "first_job_id",
                "recorded_at",
            ),
            owner="medallion_store_owner",
        )
    )
    conn.execute("""
        CREATE TABLE IF NOT EXISTS medallion_audit.nse_quant_option_stream_provider_migrations (
            source_row_key VARCHAR PRIMARY KEY,
            source_payload_hash VARCHAR NOT NULL,
            source_capture_event_id VARCHAR NOT NULL,
            source_envelope_hash VARCHAR NOT NULL,
            source_run_id VARCHAR NOT NULL,
            source_snapshot_ts TIMESTAMPTZ NOT NULL,
            source_underlying VARCHAR NOT NULL,
            source_instrument_token BIGINT NOT NULL,
            target_batch_key VARCHAR NOT NULL,
            target_batch_fingerprint VARCHAR NOT NULL,
            target_first_job_id VARCHAR NOT NULL,
            migration_job_id VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            migrated_at TIMESTAMPTZ NOT NULL
        )
    """)


def _source_columns(source: duckdb.DuckDBPyConnection) -> set[str]:
    rows = source.execute("PRAGMA table_info('main.option_stream')").fetchall()
    return {str(row[1]) for row in rows}


def _target_event_map(
    target: duckdb.DuckDBPyConnection,
    capture_event_ids: list[str],
) -> dict[tuple[str, str], tuple[Any, ...]]:
    if not capture_event_ids:
        return {}
    rows = target.execute(
        """
        SELECT e.capture_event_id, e.envelope_hash, e.payload, e.envelope_json,
               e.first_batch_key, e.first_job_id, b.batch_fingerprint,
               count(*) OVER (PARTITION BY e.capture_event_id) AS variant_count
        FROM bronze.event_variants e
        JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
        WHERE e.capture_event_id IN (SELECT unnest(?))
        """,
        [capture_event_ids],
    ).fetchall()
    return {(str(row[0]), str(row[1])): tuple(row[2:]) for row in rows}


def _row_to_event(row: tuple[Any, ...]) -> tuple[BronzeEvent, dict[str, Any], str]:
    (
        run_id,
        snapshot_ts,
        underlying,
        expiry,
        strike,
        option_type,
        tradingsymbol,
        instrument_token,
        lot_size,
        spot,
        ltp,
        bid,
        ask,
        volume,
        oi,
        payload_text,
    ) = row
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_RUN_ID_INVALID")
    if not isinstance(snapshot_ts, datetime) or snapshot_ts.tzinfo is None or snapshot_ts.utcoffset() is None:
        raise ValueError("OPTION_STREAM_PROVIDER_SNAPSHOT_TS_MUST_BE_AWARE")
    if not isinstance(underlying, str) or not underlying.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_UNDERLYING_INVALID")
    if not isinstance(expiry, date) or isinstance(expiry, datetime):
        raise ValueError("OPTION_STREAM_PROVIDER_EXPIRY_INVALID")
    if not isinstance(strike, (int, float)) or isinstance(strike, bool):
        raise ValueError("OPTION_STREAM_PROVIDER_STRIKE_INVALID")
    if option_type not in {"CE", "PE"}:
        raise ValueError("OPTION_STREAM_PROVIDER_OPTION_TYPE_INVALID")
    if not isinstance(tradingsymbol, str) or not tradingsymbol.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_TRADINGSYMBOL_INVALID")
    if not isinstance(instrument_token, int) or isinstance(instrument_token, bool):
        raise ValueError("OPTION_STREAM_PROVIDER_INSTRUMENT_TOKEN_INVALID")
    if not isinstance(payload_text, str) or not payload_text.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_PAYLOAD_MISSING")
    try:
        provider_payload = loads(payload_text)
    except JSONDecodeError as exc:
        raise ValueError("OPTION_STREAM_PROVIDER_PAYLOAD_JSON_INVALID") from exc
    if not isinstance(provider_payload, dict):
        raise ValueError("OPTION_STREAM_PROVIDER_PAYLOAD_NOT_OBJECT")

    def contains_derived(value: object) -> bool:
        if isinstance(value, dict):
            return bool(DERIVED_COLUMNS.intersection(value)) or any(contains_derived(item) for item in value.values())
        if isinstance(value, list):
            return any(contains_derived(item) for item in value)
        return False

    if contains_derived(provider_payload):
        raise ValueError("OPTION_STREAM_PROVIDER_PAYLOAD_CONTAINS_DERIVED_FIELDS")
    payload_instrument_token = provider_payload.get("instrument_token")
    if payload_instrument_token is not None and payload_instrument_token != instrument_token:
        raise ValueError("OPTION_STREAM_PROVIDER_INSTRUMENT_TOKEN_MISMATCH")
    if all(value is None for value in (spot, ltp, bid, ask, volume, oi)):
        raise ValueError("OPTION_STREAM_PROVIDER_OBSERVATION_EMPTY")
    received_at_value = provider_payload.get("received_at")
    if received_at_value is None:
        received_at = snapshot_ts.astimezone(UTC)
        received_at_basis = "legacy_snapshot_ts_fallback"
    else:
        received_at = _aware(received_at_value, "received_at")
        received_at_basis = "provider_payload_received_at"
    # Exchange timestamps without an explicit offset remain in the preserved payload;
    # they are not silently assigned a timezone in the Bronze envelope.
    exchange_ts = _optional_aware(provider_payload.get("exchange_ts"))
    snapshot_utc = snapshot_ts.astimezone(UTC)
    source_row_key = _sha(
        _canonical(
            [
                run_id,
                snapshot_utc.isoformat(),
                instrument_token,
            ]
        )
    )
    source_payload_hash = _sha(payload_text.encode("utf-8"))
    instrument_ref = f"{underlying}:{expiry.isoformat()}:{strike}:{option_type}:{instrument_token}"
    payload_document = {
        "artifact_format": PAYLOAD_FORMAT,
        "source_dataset": "nse_quant.main.option_stream",
        "source_row_key": source_row_key,
        "run_id": run_id,
        "snapshot_ts": snapshot_utc.isoformat(),
        "received_at": received_at.isoformat(),
        "received_at_basis": received_at_basis,
        "instrument": {
            "underlying": underlying,
            "expiry": expiry.isoformat(),
            "strike": float(strike),
            "option_type": option_type,
            "tradingsymbol": tradingsymbol,
            "instrument_token": instrument_token,
            "lot_size": lot_size,
        },
        "provider_observation": {
            "spot": spot,
            "ltp": ltp,
            "bid": bid,
            "ask": ask,
            "volume": volume,
            "oi": oi,
            # Preserve the exact decoded JSON text retained by the legacy table.
            "payload_json_text": payload_text,
        },
        "source_payload_sha256": source_payload_hash,
    }
    payload = _canonical(payload_document)
    provider_event_id_value = provider_payload.get("provider_event_id")
    if provider_event_id_value is not None and not isinstance(provider_event_id_value, (str, int)):
        raise ValueError("OPTION_STREAM_PROVIDER_EVENT_ID_INVALID")
    event = BronzeEvent(
        source=SOURCE_NAME,
        capture_session_id=run_id,
        source_record_id=source_row_key,
        received_at=received_at,
        payload=payload,
        payload_format=PAYLOAD_FORMAT,
        origin_kind="historical_import",
        exchange_ts=exchange_ts,
        provider_event_id=(str(provider_event_id_value) if provider_event_id_value is not None else None),
        instrument_ref=instrument_ref,
    )
    projection = {
        "source_row_key": source_row_key,
        "capture_event_id": event.capture_event_id,
        "envelope_hash": event.envelope_hash,
        "source": SOURCE_NAME,
        "payload_hash": event.payload_hash,
        "payload_format": PAYLOAD_FORMAT,
        "schema_version": 1,
        "run_id": run_id,
        "snapshot_ts": snapshot_utc,
        "received_at": received_at,
        "received_at_basis": received_at_basis,
        "exchange_ts": exchange_ts,
        "underlying": underlying,
        "expiry": expiry,
        "strike": float(strike),
        "option_type": option_type,
        "tradingsymbol": tradingsymbol,
        "instrument_token": instrument_token,
        "lot_size": lot_size,
        "spot": spot,
        "ltp": ltp,
        "bid": bid,
        "ask": ask,
        "volume": volume,
        "oi": oi,
        "provider_payload_json": payload_text,
        "provider_payload_hash": source_payload_hash,
    }
    return event, projection, source_payload_hash


def inspect_source(
    source_db: Path,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
    batch_size: int = 10000,
    source_memory_limit: str = "8GB",
) -> dict[str, int]:
    if start_date > end_date or not underlying or underlying != underlying.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_MIGRATION_SCOPE_INVALID")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError("OPTION_STREAM_PROVIDER_MIGRATION_BATCH_INVALID")
    path = source_db.expanduser()
    if path.is_symlink() or not path.is_file():
        raise ValueError("OPTION_STREAM_PROVIDER_SOURCE_PATH_INVALID")
    counts = {
        "source_rows": 0,
        "excluded_non_provider_rows": 0,
        "provider_candidate_rows": 0,
        "eligible_provider_rows": 0,
        "invalid_rows": 0,
    }
    ist = ZoneInfo("Asia/Kolkata")
    start_inclusive = datetime.combine(start_date, datetime.min.time(), tzinfo=ist)
    end_exclusive = datetime.combine(
        end_date.fromordinal(end_date.toordinal() + 1),
        datetime.min.time(),
        tzinfo=ist,
    )
    with duckdb.connect(str(path.resolve()), read_only=True, config={"memory_limit": source_memory_limit}) as source:
        missing = REQUIRED_SOURCE_COLUMNS - _source_columns(source)
        if missing:
            raise ValueError(f"OPTION_STREAM_PROVIDER_SOURCE_SCHEMA_MISMATCH:{','.join(sorted(missing))}")
        cursor = source.execute(
            f"""
            SELECT (
                       coalesce(quote_status, '') = 'legacy_import'
                       OR run_id LIKE 'legacy:%'
                   ) AS is_excluded,
                   {", ".join(SELECT_COLUMNS)}
            FROM {SOURCE_TABLE}
            WHERE underlying = ?
              AND ts >= ? AND ts < ?
            """,
            [underlying, start_inclusive, end_exclusive],
        )
        while rows := cursor.fetchmany(batch_size):
            for row in rows:
                counts["source_rows"] += 1
                if row[0]:
                    counts["excluded_non_provider_rows"] += 1
                    continue
                counts["provider_candidate_rows"] += 1
                try:
                    _row_to_event(row[1:])
                except (TypeError, ValueError):
                    counts["invalid_rows"] += 1
                else:
                    counts["eligible_provider_rows"] += 1
    return counts


def migrate_source(
    target: duckdb.DuckDBPyConnection,
    source_db: Path,
    *,
    underlying: str,
    start_date: date,
    end_date: date,
    actor_id: str,
    code_revision: str,
    batch_size: int = 10000,
    source_memory_limit: str = "8GB",
) -> dict[str, int]:
    if start_date > end_date or not underlying or underlying != underlying.strip():
        raise ValueError("OPTION_STREAM_PROVIDER_MIGRATION_SCOPE_INVALID")
    if not actor_id.strip() or len(code_revision) != 40 or any(c not in "0123456789abcdef" for c in code_revision):
        raise ValueError("OPTION_STREAM_PROVIDER_MIGRATION_AUDIT_IDENTITY_INVALID")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError("OPTION_STREAM_PROVIDER_MIGRATION_BATCH_INVALID")
    path = source_db.expanduser()
    if path.is_symlink() or not path.is_file():
        raise ValueError("OPTION_STREAM_PROVIDER_SOURCE_PATH_INVALID")
    target_db_rows = target.execute("PRAGMA database_list").fetchall()
    target_main = next((str(row[2]) for row in target_db_rows if str(row[1]) == "main"), "")
    if target_main and Path(target_main).resolve() == path.resolve():
        raise ValueError("OPTION_STREAM_PROVIDER_SOURCE_EQUALS_TARGET")
    BronzeEventStore(target).verify_target()
    _ensure_schema(target)
    store = BronzeEventStore(target)
    ledger = AuditLedger(target)
    result = {
        "source_rows": 0,
        "excluded_non_provider_rows": 0,
        "provider_candidate_rows": 0,
        "bronze_migrated": 0,
        "bronze_exact_retries": 0,
        "bronze_conflicted": 0,
        "already_receipted": 0,
    }
    ist = ZoneInfo("Asia/Kolkata")
    end_exclusive = datetime.combine(end_date.fromordinal(end_date.toordinal() + 1), datetime.min.time(), tzinfo=ist)
    start_inclusive = datetime.combine(start_date, datetime.min.time(), tzinfo=ist)
    with duckdb.connect(str(path.resolve()), read_only=True, config={"memory_limit": source_memory_limit}) as source:
        missing = REQUIRED_SOURCE_COLUMNS - _source_columns(source)
        if missing:
            raise ValueError(f"OPTION_STREAM_PROVIDER_SOURCE_SCHEMA_MISMATCH:{','.join(sorted(missing))}")
        cursor = source.execute(
            f"""
            SELECT (
                       coalesce(quote_status, '') = 'legacy_import'
                       OR run_id LIKE 'legacy:%'
                   ) AS is_excluded,
                   {", ".join(SELECT_COLUMNS)}
            FROM {SOURCE_TABLE}
            WHERE underlying = ? AND ts >= ? AND ts < ?
            """,
            [underlying, start_inclusive, end_exclusive],
        )
        candidate_buffer: list[tuple[BronzeEvent, dict[str, Any], str]] = []

        def _flush_candidates(candidates: list[tuple[BronzeEvent, dict[str, Any], str]]) -> None:
            if not candidates:
                return
            source_row_keys = [item[1]["source_row_key"] for item in candidates]
            existing_receipts = target.execute(
                """
                SELECT source_row_key, source_payload_hash, source_capture_event_id,
                       source_envelope_hash
                FROM medallion_audit.nse_quant_option_stream_provider_migrations
                WHERE source_row_key IN (SELECT unnest(?))
                """,
                [source_row_keys],
            ).fetchall()
            receipt_map = {str(row[0]): (str(row[1]), str(row[2]), str(row[3])) for row in existing_receipts}
            existing_capture_ids = sorted({value[1] for value in receipt_map.values()})
            existing_target_events = _target_event_map(target, existing_capture_ids)

            pending: list[tuple[BronzeEvent, dict[str, Any], str]] = []
            for event, projection, source_payload_hash in candidates:
                existing_receipt = receipt_map.get(projection["source_row_key"])
                if existing_receipt is None:
                    pending.append((event, projection, source_payload_hash))
                    continue
                if existing_receipt != (
                    source_payload_hash,
                    event.capture_event_id,
                    event.envelope_hash,
                ):
                    raise ValueError("OPTION_STREAM_PROVIDER_EXISTING_RECEIPT_MISMATCH")
                target_row = existing_target_events.get((event.capture_event_id, event.envelope_hash))
                if target_row is None or bytes(target_row[0]) != event.payload or target_row[1] != event.envelope_json:
                    raise ValueError("OPTION_STREAM_PROVIDER_TARGET_REPLAY_MISMATCH")
                result["already_receipted"] += 1

            if not pending:
                return

            events = tuple(item[0] for item in pending)
            artifact = _canonical(
                {
                    "source": "nse_quant.main.option_stream",
                    "underlying": underlying,
                    "start_date": start_date.isoformat(),
                    "end_date": end_date.isoformat(),
                    "source_row_keys": [item[1]["source_row_key"] for item in pending],
                    "source_payload_hashes": [item[2] for item in pending],
                }
            )
            batch_key = _sha(
                _canonical(
                    [
                        COMMAND,
                        underlying,
                        start_date.isoformat(),
                        end_date.isoformat(),
                        [item[1]["source_row_key"] for item in pending],
                    ]
                )
            )
            scope_hash = _sha(_canonical([batch_key, [event.capture_event_id for event in events]]))
            config_hash = _sha(
                _canonical(
                    [
                        PAYLOAD_FORMAT,
                        sorted(REQUIRED_SOURCE_COLUMNS),
                        underlying,
                        start_date.isoformat(),
                        end_date.isoformat(),
                        batch_size,
                    ]
                )
            )
            job_id = ledger.plan_job(
                command_name=COMMAND,
                actor_id=actor_id,
                code_revision=code_revision,
                scope_ref="sha256:" + scope_hash,
                config_hash=config_hash,
            )
            with ledger.execution(job_id):
                store.append_batch(
                    events,
                    batch_key=batch_key,
                    input_artifact=artifact,
                    job_id=job_id,
                    max_events=batch_size,
                )
                target_events = _target_event_map(
                    target,
                    [event.capture_event_id for event in events],
                )
                recorded_at = datetime.now(UTC)
                proj_cols: dict[str, list[Any]] = {field.name: [] for field in _PROJECTION_SCHEMA}
                audit_cols: dict[str, list[Any]] = {field.name: [] for field in _AUDIT_SCHEMA}

                for event, projection, source_payload_hash in pending:
                    target_row = target_events.get((event.capture_event_id, event.envelope_hash))
                    if (
                        target_row is None
                        or bytes(target_row[0]) != event.payload
                        or target_row[1] != event.envelope_json
                    ):
                        raise ValueError("OPTION_STREAM_PROVIDER_TARGET_EVENT_MISSING_OR_MISMATCHED")
                    first_batch_key, first_job_id, target_fingerprint, variant_count = target_row[2:]
                    if int(variant_count) > 1:
                        result["bronze_conflicted"] += 1
                        continue
                    status = "MIGRATED" if first_job_id == job_id else "EXACT_RETRY"
                    if status == "MIGRATED":
                        result["bronze_migrated"] += 1
                    else:
                        result["bronze_exact_retries"] += 1

                    proj_cols["source_row_key"].append(projection["source_row_key"])
                    proj_cols["capture_event_id"].append(projection["capture_event_id"])
                    proj_cols["envelope_hash"].append(projection["envelope_hash"])
                    proj_cols["source"].append(projection["source"])
                    proj_cols["payload_hash"].append(projection["payload_hash"])
                    proj_cols["payload_format"].append(projection["payload_format"])
                    proj_cols["schema_version"].append(projection["schema_version"])
                    proj_cols["run_id"].append(projection["run_id"])
                    proj_cols["snapshot_ts"].append(projection["snapshot_ts"])
                    proj_cols["received_at"].append(projection["received_at"])
                    proj_cols["received_at_basis"].append(projection["received_at_basis"])
                    proj_cols["exchange_ts"].append(projection["exchange_ts"])
                    proj_cols["underlying"].append(projection["underlying"])
                    proj_cols["expiry"].append(projection["expiry"])
                    proj_cols["strike"].append(projection["strike"])
                    proj_cols["option_type"].append(projection["option_type"])
                    proj_cols["tradingsymbol"].append(projection["tradingsymbol"])
                    proj_cols["instrument_token"].append(projection["instrument_token"])
                    proj_cols["lot_size"].append(projection["lot_size"])
                    proj_cols["spot"].append(projection["spot"])
                    proj_cols["ltp"].append(projection["ltp"])
                    proj_cols["bid"].append(projection["bid"])
                    proj_cols["ask"].append(projection["ask"])
                    proj_cols["volume"].append(projection["volume"])
                    proj_cols["oi"].append(projection["oi"])
                    proj_cols["provider_payload_json"].append(projection["provider_payload_json"])
                    proj_cols["provider_payload_hash"].append(projection["provider_payload_hash"])
                    proj_cols["first_batch_key"].append(first_batch_key)
                    proj_cols["first_job_id"].append(first_job_id)
                    proj_cols["recorded_at"].append(recorded_at)

                    audit_cols["source_row_key"].append(projection["source_row_key"])
                    audit_cols["source_payload_hash"].append(source_payload_hash)
                    audit_cols["source_capture_event_id"].append(event.capture_event_id)
                    audit_cols["source_envelope_hash"].append(event.envelope_hash)
                    audit_cols["source_run_id"].append(projection["run_id"])
                    audit_cols["source_snapshot_ts"].append(projection["snapshot_ts"])
                    audit_cols["source_underlying"].append(projection["underlying"])
                    audit_cols["source_instrument_token"].append(projection["instrument_token"])
                    audit_cols["target_batch_key"].append(first_batch_key)
                    audit_cols["target_batch_fingerprint"].append(target_fingerprint)
                    audit_cols["target_first_job_id"].append(first_job_id)
                    audit_cols["migration_job_id"].append(job_id)
                    audit_cols["status"].append(status)
                    audit_cols["migrated_at"].append(recorded_at)

                if proj_cols["source_row_key"]:
                    proj_table = pa.table(proj_cols, schema=_PROJECTION_SCHEMA)
                    audit_table = pa.table(audit_cols, schema=_AUDIT_SCHEMA)
                    target.execute("BEGIN TRANSACTION")
                    try:
                        target.register("_tmp_option_stream_proj", proj_table)
                        target.execute("""
                            INSERT INTO bronze.option_stream_provider_observations
                            SELECT * FROM _tmp_option_stream_proj
                            ON CONFLICT (source_row_key) DO NOTHING
                        """)
                        target.unregister("_tmp_option_stream_proj")

                        target.register("_tmp_option_stream_audit", audit_table)
                        target.execute("""
                            INSERT INTO medallion_audit.nse_quant_option_stream_provider_migrations
                            SELECT * FROM _tmp_option_stream_audit
                        """)
                        target.unregister("_tmp_option_stream_audit")
                        target.execute("COMMIT")
                    except BaseException:
                        with contextlib.suppress(Exception):
                            target.unregister("_tmp_option_stream_proj")
                        with contextlib.suppress(Exception):
                            target.unregister("_tmp_option_stream_audit")
                        target.execute("ROLLBACK")
                        raise

        while rows := cursor.fetchmany(batch_size):
            for row in rows:
                result["source_rows"] += 1
                if row[0]:
                    result["excluded_non_provider_rows"] += 1
                    continue
                result["provider_candidate_rows"] += 1
                candidate_buffer.append(_row_to_event(row[1:]))
                if len(candidate_buffer) >= batch_size:
                    _flush_candidates(candidate_buffer)
                    candidate_buffer.clear()

        if candidate_buffer:
            _flush_candidates(candidate_buffer)
            candidate_buffer.clear()

    return result

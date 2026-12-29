"""Audited Silver projection of exact native option-chain Bronze observations.

The projection preserves provider quote marks and contract identity. It does
not calculate Greeks/IV, publish Gold, or assert decision eligibility.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.json_codec import canonical_hash_bytes, loads
from nse_quant.data_platform.json_codec import sha256_hex as _sha
from nse_quant.data_platform.medallion_native_option_chain_bronze import (
    _EVENT_VARIANT_COLUMNS,
    PAYLOAD_FORMAT,
    SOURCE,
    read_recording_owner,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    derive_records,
    replay_snapshot,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    SOURCE as NATIVE_ARTIFACT_SOURCE,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    read_recording_bytes as read_native_artifact_recording_owner,
)

VERSION = "medallion-native-option-chain-silver@2"
PREVIOUS_VERSION = "medallion-native-option-chain-silver@1"
COMMAND = "medallion.normalize_native_option_chain@2"
MAX_SNAPSHOTS_PER_SESSION = 100_000
MAX_QUOTES_PER_SESSION = 2_000_000


def _canonical(value: object) -> bytes:
    return canonical_hash_bytes(value, sort_keys=True, ensure_ascii=True)


def _validate_revision_payload(payload: bytes) -> None:
    """Enforce the configured per-revision size limit before Silver preparation."""
    limit = get_settings().medallion.silver.max_revision_bytes
    if len(payload) > limit:
        raise ValueError(f"NATIVE_OPTION_SILVER_REVISION_SIZE_LIMIT:{len(payload)}>{limit}")


def _aware(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("NATIVE_OPTION_SILVER_AWARE_CLOCK_REQUIRED") from exc
    else:
        raise ValueError("NATIVE_OPTION_SILVER_AWARE_CLOCK_REQUIRED")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("NATIVE_OPTION_SILVER_AWARE_CLOCK_REQUIRED")
    return parsed.astimezone(UTC)


def _optional_clock(value: object) -> datetime | None:
    return None if value is None else _aware(value)


def initialize_native_option_chain_silver(conn: Any) -> None:
    """Initialize the versioned native quote projection in unified Medallion."""
    conn.execute('CREATE SCHEMA IF NOT EXISTS "silver"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."native_option_chain_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version, definition FROM "silver"."native_option_chain_schema_versions"').fetchall()
    if versions not in ([], [(1, PREVIOUS_VERSION)], [(2, VERSION)]):
        raise ValueError("NATIVE_OPTION_SILVER_SCHEMA_UNSUPPORTED")
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."native_option_chain_snapshots" ('
        "capture_event_id VARCHAR PRIMARY KEY, source_observation_id VARCHAR NOT NULL, "
        "revision_id VARCHAR NOT NULL, envelope_hash VARCHAR NOT NULL, "
        "payload_hash VARCHAR NOT NULL, recording_fingerprint VARCHAR NOT NULL, "
        "capture_session_id VARCHAR NOT NULL, source_record_id VARCHAR NOT NULL, "
        "snapshot_id VARCHAR NOT NULL, source_label VARCHAR NOT NULL, "
        "snapshot_ts TIMESTAMPTZ NOT NULL, underlying VARCHAR NOT NULL, "
        "expiry DATE NOT NULL, spot DOUBLE NOT NULL, is_market_open BOOLEAN NOT NULL, "
        "source_payload BLOB NOT NULL, normalized_at TIMESTAMPTZ NOT NULL, "
        "recorded_at TIMESTAMPTZ NOT NULL, job_id VARCHAR NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)"
    )
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."native_option_chain_session_receipts" ('
        "capture_session_id VARCHAR PRIMARY KEY, parent_job_id VARCHAR NOT NULL, "
        "job_id VARCHAR NOT NULL, lineage_sha256 VARCHAR NOT NULL, "
        "source_snapshots BIGINT NOT NULL, source_observations BIGINT NOT NULL, "
        "normalized_at TIMESTAMPTZ NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)"
    )
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "silver"."native_option_quotes" ('
        "source_observation_id VARCHAR PRIMARY KEY, revision_id VARCHAR NOT NULL, "
        "capture_event_id VARCHAR NOT NULL, envelope_hash VARCHAR NOT NULL, "
        "payload_hash VARCHAR NOT NULL, recording_fingerprint VARCHAR NOT NULL, "
        "capture_session_id VARCHAR NOT NULL, source_record_id VARCHAR NOT NULL, "
        "snapshot_id VARCHAR NOT NULL, source_label VARCHAR NOT NULL, "
        "source_ordinal INTEGER NOT NULL, underlying VARCHAR NOT NULL, "
        "expiry DATE NOT NULL, snapshot_ts TIMESTAMPTZ NOT NULL, spot DOUBLE NOT NULL, "
        "is_market_open BOOLEAN NOT NULL, tradingsymbol VARCHAR NOT NULL, "
        "instrument_token BIGINT NOT NULL, strike DOUBLE NOT NULL, option_type VARCHAR NOT NULL, "
        "lot_size BIGINT NOT NULL, ltp DOUBLE, bid DOUBLE, ask DOUBLE, "
        "volume BIGINT, oi BIGINT, exchange_ts TIMESTAMPTZ, trade_ts TIMESTAMPTZ, "
        "quote_received_at TIMESTAMPTZ NOT NULL, capture_received_at TIMESTAMPTZ NOT NULL, "
        "normalized_at TIMESTAMPTZ NOT NULL, "
        "recorded_at TIMESTAMPTZ NOT NULL, job_id VARCHAR NOT NULL, "
        "publication_asserted BOOLEAN NOT NULL DEFAULT FALSE, "
        "decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE)"
    )
    if versions == [(1, PREVIOUS_VERSION)]:
        # Migrate legacy snapshots using immutable Bronze identity/content pins.
        conn.execute(
            'ALTER TABLE "silver"."native_option_chain_snapshots" '
            "ADD COLUMN IF NOT EXISTS source_observation_id VARCHAR"
        )
        conn.execute(
            'ALTER TABLE "silver"."native_option_chain_snapshots" ADD COLUMN IF NOT EXISTS revision_id VARCHAR'
        )
        legacy_rows = conn.execute(
            "SELECT capture_event_id, envelope_hash, payload_hash "
            'FROM "silver"."native_option_chain_snapshots" '
            "WHERE source_observation_id IS NULL OR revision_id IS NULL"
        ).fetchall()
        for event_id, envelope_hash, payload_hash in legacy_rows:
            source_id = _sha(_canonical([PREVIOUS_VERSION, event_id]))
            revision_id = _sha(_canonical([PREVIOUS_VERSION, event_id, envelope_hash, payload_hash]))
            conn.execute(
                'UPDATE "silver"."native_option_chain_snapshots" '
                "SET source_observation_id=?, revision_id=? WHERE capture_event_id=?",
                [source_id, revision_id, event_id],
            )
        remaining = conn.execute(
            'SELECT count(*) FROM "silver"."native_option_chain_snapshots" '
            "WHERE source_observation_id IS NULL OR revision_id IS NULL"
        ).fetchone()
        if remaining is None or remaining[0] != 0:
            raise ValueError("NATIVE_OPTION_SILVER_SNAPSHOT_ID_MIGRATION_INCOMPLETE")
        conn.execute(
            'UPDATE "silver"."native_option_chain_schema_versions" SET version=2, definition=? WHERE version=1',
            [VERSION],
        )
    elif not versions:
        existing_rows = conn.execute(
            'SELECT (SELECT count(*) FROM "silver"."native_option_quotes") + '
            '(SELECT count(*) FROM "silver"."native_option_chain_snapshots")'
        ).fetchone()
        if existing_rows is None or existing_rows[0] != 0:
            raise ValueError("NATIVE_OPTION_SILVER_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "silver"."native_option_chain_schema_versions" VALUES (2, ?)',
            [VERSION],
        )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS native_option_chain_snapshot_observation_id "
        'ON "silver"."native_option_chain_snapshots"(source_observation_id)'
    )


def normalize_native_option_chain_session(
    conn: Any,
    *,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    origin_kind: str = "live_provider",
) -> dict[str, object]:
    """Normalize native snapshots from one live capture session or import scope.

    All Bronze snapshots are fully re-verified against their immutable recording,
    batch and audit lineage before any Silver write is attempted.
    """
    if not all(
        isinstance(value, str) and value.strip()
        for value in (capture_session_id, parent_job_id, actor_id, code_revision)
    ):
        raise ValueError("NATIVE_OPTION_SILVER_IDENTITY_REQUIRED")
    if origin_kind not in {"live_provider", "historical_import"}:
        raise ValueError("NATIVE_OPTION_SILVER_ORIGIN_KIND_INVALID")
    initialize_native_option_chain_silver(conn)
    receipt_rows = conn.execute(
        """
        SELECT ingestion_job_id
        FROM medallion_audit.capture_session_receipts
        WHERE capture_session_id=?
        """,
        [capture_session_id],
    ).fetchall()
    if origin_kind == "live_provider":
        if len(receipt_rows) != 1 or receipt_rows[0][0] != parent_job_id:
            raise ValueError("NATIVE_OPTION_SILVER_SESSION_RECEIPT_PARENT_MISMATCH")
    elif receipt_rows:
        raise ValueError("NATIVE_OPTION_SILVER_HISTORICAL_SCOPE_HAS_LIVE_RECEIPT")
    event_source = SOURCE if origin_kind == "live_provider" else NATIVE_ARTIFACT_SOURCE
    ledger = AuditLedger(conn)
    ledger.register_contract(
        DatasetContract(
            name="silver.native_option_chain_snapshots",
            version="2",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("source_observation_id",),
            required_columns=(
                "capture_event_id",
                "source_observation_id",
                "revision_id",
                "recorded_at",
                "envelope_hash",
                "payload_hash",
                "recording_fingerprint",
                "source_label",
                "snapshot_ts",
                "source_payload",
            ),
            owner="medallion_native_option_chain_silver",
        )
    )
    ledger.register_contract(
        DatasetContract(
            name="silver.native_option_quotes",
            version="2",
            layer=Layer.SILVER,
            write_policy=WritePolicy.APPEND_REVISIONS,
            entity_keys=("source_observation_id",),
            required_columns=(
                "source_observation_id",
                "revision_id",
                "capture_event_id",
                "envelope_hash",
                "payload_hash",
                "recording_fingerprint",
                "snapshot_id",
                "source_ordinal",
                "quote_received_at",
                "recorded_at",
            ),
            owner="medallion_native_option_chain_silver",
        )
    )
    events = conn.execute(
        f"""
        SELECT {_EVENT_VARIANT_COLUMNS}
        FROM bronze.event_variants
        WHERE capture_session_id=? AND source=? AND payload_format=?
          AND origin_kind=?
        ORDER BY ingest_sequence, capture_event_id
        """,
        [capture_session_id, event_source, PAYLOAD_FORMAT, origin_kind],
    ).fetchall()
    if not events:
        return {
            "status": "NO_NATIVE_OPTION_CHAIN_OBSERVATIONS",
            "capture_session_id": capture_session_id,
            "source_observations": 0,
            "decision_eligibility_asserted": False,
        }
    if len(events) > MAX_SNAPSHOTS_PER_SESSION:
        raise ValueError("NATIVE_OPTION_SILVER_SESSION_SNAPSHOT_BOUND")

    validation_cache: dict[str, Any] = {}
    if origin_kind == "live_provider":
        needed_batch_keys = list(dict.fromkeys(str(ev[14]) for ev in events if ev[14] is not None))
        if needed_batch_keys:
            import pyarrow as pa

            keys_tbl = pa.table({"first_batch_key": needed_batch_keys})
            conn.register("_needed_native_batch_keys", keys_tbl)
            try:
                batch_event_rows = conn.execute(
                    """
                    SELECT v.first_batch_key, v.capture_event_id, v.envelope_hash,
                           v.ingest_sequence, v.first_job_id
                    FROM bronze.event_variants AS v
                    JOIN _needed_native_batch_keys AS k
                      ON v.first_batch_key = k.first_batch_key
                    WHERE v.capture_session_id = ?
                    ORDER BY v.first_batch_key, v.ingest_sequence
                    """,
                    [capture_session_id],
                ).fetchall()
            finally:
                conn.unregister("_needed_native_batch_keys")
            prefetched: dict[str, list[tuple[Any, ...]]] = {}
            for bkey, cev_id, env_h, seq, fjob in batch_event_rows:
                prefetched.setdefault(str(bkey), []).append((cev_id, env_h, seq, fjob))
            validation_cache["prefetched_batch_events"] = prefetched

    seen_event_ids: set[str] = set()
    prepared_snapshots: list[tuple[object, ...]] = []
    prepared: list[tuple[object, ...]] = []
    lineage: list[tuple[str, str, str, int]] = []
    for event in events:
        event_id = event[0]
        envelope_hash = event[1]
        stored_session = event[4]
        source_record_id = event[5]
        capture_received = event[6]
        payload_value = event[9]
        payload_hash = event[10]
        if (
            str(event_id) in seen_event_ids
            or stored_session != capture_session_id
            or not isinstance(payload_value, (bytes, bytearray))
            or not isinstance(payload_hash, str)
            or _sha(bytes(payload_value)) != payload_hash
        ):
            raise ValueError("NATIVE_OPTION_SILVER_BRONZE_EVENT_INVALID")
        seen_event_ids.add(str(event_id))
        payload = bytes(payload_value)
        _validate_revision_payload(payload)
        try:
            decoded = replay_snapshot(payload, expected_snapshot_id=payload_hash)
        except (TypeError, ValueError) as exc:
            raise ValueError("NATIVE_OPTION_SILVER_NATIVE_CODEC_REJECTED") from exc
        source_label = decoded["source_label"]
        if origin_kind == "live_provider":
            recording_fingerprint, verified_payload = read_recording_owner(
                conn,
                source_label=source_label,
                snapshot_id=payload_hash,
                capture_event_id=str(event_id),
                envelope_hash=str(envelope_hash),
                validation_cache=validation_cache,
                event_row=event,
            )
        else:
            recording_fingerprint, verified_payload = read_native_artifact_recording_owner(
                conn,
                source_label=source_label,
                snapshot_id=payload_hash,
                capture_event_id=str(event_id),
                envelope_hash=str(envelope_hash),
            )
        if verified_payload != payload:
            raise ValueError("NATIVE_OPTION_SILVER_VERIFIED_PAYLOAD_CHANGED")
        snapshot = decoded["snapshot"]
        snapshot_clock = _aware(snapshot["ts"])
        capture_clock = _aware(capture_received)
        if snapshot_clock != capture_clock:
            raise ValueError("NATIVE_OPTION_SILVER_CAPTURE_CLOCK_MISMATCH")
        snapshot_source_observation_id = _sha(_canonical([PREVIOUS_VERSION, event_id]))
        snapshot_revision_id = _sha(_canonical([PREVIOUS_VERSION, event_id, envelope_hash, payload_hash]))
        prepared_snapshots.append(
            (
                event_id,
                snapshot_source_observation_id,
                snapshot_revision_id,
                envelope_hash,
                payload_hash,
                recording_fingerprint,
                capture_session_id,
                source_record_id,
                payload_hash,
                source_label,
                snapshot_clock,
                snapshot["underlying"],
                date.fromisoformat(snapshot["expiry"]),
                float(snapshot["spot"]),
                snapshot["is_market_open"],
                payload,
            )
        )
        records = derive_records(
            payload,
            snapshot_id=payload_hash,
            capture_event_id=str(event_id),
            envelope_hash=str(envelope_hash),
        )
        if len(prepared) + len(records) > MAX_QUOTES_PER_SESSION:
            raise ValueError("NATIVE_OPTION_SILVER_SESSION_QUOTE_BOUND")
        for raw_record in records:
            record = loads(raw_record)
            fields = record["stored_fields"]
            quote = fields["quote"]
            instrument = quote["instrument"]
            ordinal = record["source_ordinal"]
            source_observation_id = _sha(_canonical([PREVIOUS_VERSION, event_id, ordinal]))
            revision_id = _sha(_canonical([PREVIOUS_VERSION, event_id, envelope_hash, payload_hash, ordinal]))
            prepared.append(
                (
                    source_observation_id,
                    revision_id,
                    event_id,
                    envelope_hash,
                    payload_hash,
                    recording_fingerprint,
                    capture_session_id,
                    source_record_id,
                    payload_hash,
                    source_label,
                    ordinal,
                    fields["underlying"],
                    date.fromisoformat(fields["expiry"]),
                    snapshot_clock,
                    float(fields["spot"]),
                    bool(fields["is_market_open"]),
                    instrument["tradingsymbol"],
                    instrument["instrument_token"],
                    float(instrument["strike"]),
                    instrument["option_type"],
                    instrument["lot_size"],
                    quote["ltp"],
                    quote["bid"],
                    quote["ask"],
                    quote["volume"],
                    quote["oi"],
                    _optional_clock(quote["exchange_ts"]),
                    _optional_clock(quote["trade_ts"]),
                    _aware(quote["received_at"]),
                    capture_clock,
                )
            )
        lineage.append((str(event_id), recording_fingerprint, payload_hash, len(records)))

    lineage_hash = _sha(_canonical(lineage))
    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref="sha256:" + _sha(capture_session_id.encode()),
        code_revision=code_revision,
        parent_job_id=parent_job_id,
        config_hash=lineage_hash,
    )
    existing_receipt = conn.execute(
        """
        SELECT parent_job_id, lineage_sha256, source_snapshots, source_observations
        FROM silver.native_option_chain_session_receipts
        WHERE capture_session_id=?
        """,
        [capture_session_id],
    ).fetchone()
    expected_receipt = (parent_job_id, lineage_hash, len(events), len(prepared))
    if existing_receipt is not None and existing_receipt != expected_receipt:
        raise ValueError("NATIVE_OPTION_SILVER_SESSION_RECEIPT_CONFLICT")

    normalized_at = datetime.now(UTC)
    inserted = 0
    exact_retries = 0
    inserted_snapshots = 0
    exact_snapshot_retries = 0
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            existing_snapshots = {
                str(r[0]): (r[1], r[2], r[3], r[4], r[5], r[6], bytes(r[7]))
                for r in conn.execute(
                    """
                    SELECT capture_event_id, source_observation_id, revision_id, envelope_hash,
                           payload_hash, recording_fingerprint, source_label, source_payload
                    FROM silver.native_option_chain_snapshots
                    WHERE capture_session_id=?
                    """,
                    [capture_session_id],
                ).fetchall()
            }
            new_snapshot_rows: list[tuple[object, ...]] = []
            for snapshot_row in prepared_snapshots:
                existing_snapshot = existing_snapshots.get(str(snapshot_row[0]))
                expected_snapshot = (
                    snapshot_row[1],
                    snapshot_row[2],
                    snapshot_row[3],
                    snapshot_row[4],
                    snapshot_row[5],
                    snapshot_row[9],
                    snapshot_row[15],
                )
                if existing_snapshot is not None:
                    if existing_snapshot != expected_snapshot:
                        raise ValueError("NATIVE_OPTION_SILVER_SNAPSHOT_IMMUTABLE_CONFLICT")
                    exact_snapshot_retries += 1
                    continue
                new_snapshot_rows.append((*snapshot_row, normalized_at, normalized_at, job_id, False, False))
            if new_snapshot_rows:
                import pyarrow as pa

                snapshot_columns = [
                    "capture_event_id",
                    "source_observation_id",
                    "revision_id",
                    "envelope_hash",
                    "payload_hash",
                    "recording_fingerprint",
                    "capture_session_id",
                    "source_record_id",
                    "snapshot_id",
                    "source_label",
                    "snapshot_ts",
                    "underlying",
                    "expiry",
                    "spot",
                    "is_market_open",
                    "source_payload",
                    "normalized_at",
                    "recorded_at",
                    "job_id",
                    "publication_asserted",
                    "decision_eligibility_asserted",
                ]
                arrow_snapshots = pa.Table.from_pydict(
                    {col: [r[idx] for r in new_snapshot_rows] for idx, col in enumerate(snapshot_columns)}
                )
                conn.register("_staged_native_option_chain_snapshots", arrow_snapshots)
                try:
                    conn.execute(
                        """
                        INSERT INTO silver.native_option_chain_snapshots (
                            capture_event_id, source_observation_id, revision_id,
                            envelope_hash, payload_hash,
                            recording_fingerprint, capture_session_id, source_record_id,
                            snapshot_id, source_label, snapshot_ts, underlying, expiry,
                            spot, is_market_open, source_payload, normalized_at,
                            recorded_at, job_id, publication_asserted,
                            decision_eligibility_asserted
                        )
                        SELECT * FROM _staged_native_option_chain_snapshots
                        """
                    )
                finally:
                    conn.unregister("_staged_native_option_chain_snapshots")
                inserted_snapshots = len(new_snapshot_rows)
            existing_quotes = {
                str(r[0]): (r[1], r[2], r[3], r[4])
                for r in conn.execute(
                    """
                    SELECT source_observation_id, revision_id, envelope_hash,
                           payload_hash, recording_fingerprint
                    FROM silver.native_option_quotes
                    WHERE capture_session_id=?
                    """,
                    [capture_session_id],
                ).fetchall()
            }
            new_quote_rows: list[tuple[object, ...]] = []
            for row in prepared:
                obs_id = str(row[0])
                expected = (row[1], row[3], row[4], row[5])
                prior = existing_quotes.get(obs_id)
                if prior is not None:
                    if prior != expected:
                        raise ValueError("NATIVE_OPTION_SILVER_IMMUTABLE_CONFLICT")
                    exact_retries += 1
                    continue
                new_quote_rows.append((*row, normalized_at, normalized_at, job_id, False, False))
            if new_quote_rows:
                import pyarrow as pa

                quote_columns = [
                    "source_observation_id",
                    "revision_id",
                    "capture_event_id",
                    "envelope_hash",
                    "payload_hash",
                    "recording_fingerprint",
                    "capture_session_id",
                    "source_record_id",
                    "snapshot_id",
                    "source_label",
                    "source_ordinal",
                    "underlying",
                    "expiry",
                    "snapshot_ts",
                    "spot",
                    "is_market_open",
                    "tradingsymbol",
                    "instrument_token",
                    "strike",
                    "option_type",
                    "lot_size",
                    "ltp",
                    "bid",
                    "ask",
                    "volume",
                    "oi",
                    "exchange_ts",
                    "trade_ts",
                    "quote_received_at",
                    "capture_received_at",
                    "normalized_at",
                    "recorded_at",
                    "job_id",
                    "publication_asserted",
                    "decision_eligibility_asserted",
                ]
                arrow_quotes = pa.Table.from_pydict(
                    {col: [r[idx] for r in new_quote_rows] for idx, col in enumerate(quote_columns)}
                )
                conn.register("_staged_native_option_quotes", arrow_quotes)
                try:
                    conn.execute(
                        """
                        INSERT INTO silver.native_option_quotes (
                            source_observation_id, revision_id, capture_event_id,
                            envelope_hash, payload_hash, recording_fingerprint,
                            capture_session_id, source_record_id, snapshot_id,
                            source_label, source_ordinal, underlying, expiry, snapshot_ts,
                            spot, is_market_open,
                            tradingsymbol, instrument_token, strike, option_type,
                            lot_size, ltp, bid, ask, volume, oi, exchange_ts, trade_ts,
                            quote_received_at, capture_received_at,
                            normalized_at, recorded_at, job_id, publication_asserted,
                            decision_eligibility_asserted
                        )
                        SELECT * FROM _staged_native_option_quotes
                        """
                    )
                finally:
                    conn.unregister("_staged_native_option_quotes")
                inserted = len(new_quote_rows)
            conn.execute(
                """
                INSERT INTO silver.native_option_chain_session_receipts (
                    capture_session_id, parent_job_id, job_id, lineage_sha256,
                    source_snapshots, source_observations, normalized_at,
                    publication_asserted, decision_eligibility_asserted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, FALSE, FALSE)
                ON CONFLICT (capture_session_id) DO NOTHING
                """,
                [
                    capture_session_id,
                    parent_job_id,
                    job_id,
                    lineage_hash,
                    len(events),
                    len(prepared),
                    normalized_at,
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "NORMALIZED",
        "capture_session_id": capture_session_id,
        "source_snapshots": len(events),
        "source_observations": len(prepared),
        "inserted_observations": inserted,
        "exact_retries": exact_retries,
        "inserted_snapshots": inserted_snapshots,
        "exact_snapshot_retries": exact_snapshot_retries,
        "lineage_sha256": lineage_hash,
        "job_id": job_id,
        "origin_kind": origin_kind,
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
    }


def native_option_chain_session_normalized(conn: Any, *, capture_session_id: str, parent_job_id: str) -> bool:
    """Return whether this exact committed capture session has a durable Silver receipt."""
    row = conn.execute(
        """
        SELECT parent_job_id, publication_asserted, decision_eligibility_asserted
        FROM silver.native_option_chain_session_receipts
        WHERE capture_session_id=?
        """,
        [capture_session_id],
    ).fetchone()
    if row is None:
        return False
    if row != (parent_job_id, False, False):
        raise ValueError("NATIVE_OPTION_SILVER_SESSION_RECEIPT_CONFLICT")
    return True

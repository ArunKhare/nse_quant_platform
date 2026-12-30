"""Append-only payload storage using fully qualified catalog/schema/object names."""

from __future__ import annotations

import contextlib
import logging
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cached_property
from threading import Lock
from typing import Any

import duckdb
import orjson
import pyarrow as pa

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.json_codec import (
    canonical_hash_bytes,
    sha256_hex,
)

logger = logging.getLogger(__name__)

_EVENT_VARIANTS_SCHEMA = pa.schema(
    [
        ("capture_event_id", pa.string()),
        ("envelope_hash", pa.string()),
        ("source", pa.string()),
        ("capture_session_id", pa.string()),
        ("source_record_id", pa.string()),
        ("received_at", pa.timestamp("us", tz="UTC")),
        ("recorded_at", pa.timestamp("us", tz="UTC")),
        ("exchange_ts", pa.timestamp("us", tz="UTC")),
        ("payload", pa.binary()),
        ("payload_hash", pa.string()),
        ("payload_format", pa.string()),
        ("origin_kind", pa.string()),
        ("envelope_json", pa.string()),
        ("first_batch_key", pa.string()),
        ("first_job_id", pa.string()),
    ]
)

_BLOOM_BITS = 1 << 29  # 536,870,912 bits (64 MiB); ~5.6e-6 FPR at 10M events with 5 probes
_BLOOM_MASK = _BLOOM_BITS - 1
_BLOOM_BYTES = _BLOOM_BITS >> 3


def configured_bronze_max_payload_bytes() -> int:
    """Return the configured per-event Bronze payload limit."""
    return get_settings().medallion.bronze.max_payload_bytes


def configured_bronze_max_batch_payload_bytes() -> int:
    """Return the configured aggregate payload budget for one Bronze batch."""
    return get_settings().medallion.bronze.max_batch_payload_bytes


def sha256(payload: bytes) -> str:
    return sha256_hex(payload)


def _json_bytes(value: object) -> bytes:
    raw = orjson.dumps(value, option=orjson.OPT_SORT_KEYS)
    return raw if raw.isascii() else canonical_hash_bytes(value)


def _json(value: object) -> str:
    return _json_bytes(value).decode("ascii")


def _instant(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Use timezone-aware observation timestamps")
    return value.astimezone(UTC).isoformat()


def _quote_bronze_object(catalog: str, name: str) -> str:
    parts = (catalog, "bronze", name)
    return ".".join('"' + part.replace('"', '""') + '"' for part in parts)


def _current_catalog(conn: duckdb.DuckDBPyConnection) -> str:
    row = conn.execute("SELECT current_database()").fetchone()
    if row is None:
        raise RuntimeError("Current database is unavailable")
    return str(row[0])


def qualified_bronze_name(conn: duckdb.DuckDBPyConnection, name: str) -> str:
    """Quote a table/sequence name in the connection's current catalog and Bronze schema."""
    return _quote_bronze_object(_current_catalog(conn), name)


@dataclass(frozen=True)
class BronzeEvent:
    source: str
    capture_session_id: str
    source_record_id: str
    received_at: datetime
    payload: bytes
    payload_format: str
    origin_kind: str
    exchange_ts: datetime | None = None
    provider_event_id: str | None = None
    instrument_ref: str | None = None

    def __post_init__(self) -> None:
        if any(
            not value.strip()
            for value in (
                self.source,
                self.capture_session_id,
                self.source_record_id,
                self.payload_format,
            )
        ):
            raise ValueError("Source/session/record/format identities are required")
        if self.origin_kind not in {
            "live_provider",
            "historical_import",
            "reference_import",
            "legacy_snapshot",
        }:
            raise ValueError("Explicit origin kind is required")
        if not isinstance(self.payload, bytes):
            raise TypeError("Payload must be exact bytes, not a mutable decoded object")
        _instant(self.received_at)
        if self.exchange_ts is not None:
            _instant(self.exchange_ts)

    @cached_property
    def capture_event_id(self) -> str:
        return sha256(
            _json_bytes(
                [
                    self.source,
                    self.capture_session_id,
                    self.source_record_id,
                ]
            )
        )

    @cached_property
    def payload_hash(self) -> str:
        return sha256(self.payload)

    @cached_property
    def envelope_json(self) -> str:
        return _json(
            {
                "envelope_version": 1,
                "source": self.source,
                "capture_session_id": self.capture_session_id,
                "source_record_id": self.source_record_id,
                "received_at": _instant(self.received_at),
                "payload_hash": self.payload_hash,
                "payload_format": self.payload_format,
                "origin_kind": self.origin_kind,
                "exchange_ts": _instant(self.exchange_ts) if self.exchange_ts else None,
                "provider_event_id": self.provider_event_id,
                "instrument_ref": self.instrument_ref,
            }
        )

    @cached_property
    def envelope_hash(self) -> str:
        return sha256(self.envelope_json.encode())


@dataclass(frozen=True)
class BronzeReceipt:
    batch_key: str
    batch_fingerprint: str
    inserted_variants: int
    exact_retries: int
    conflict_variants: int
    last_sequence: int | None
    already_committed: bool = False


class _SessionEventFilter:
    """Exact set for small sessions; promotes to a 64 MiB 5-probe Bloom filter for large sessions."""

    __slots__ = ("_exact_limit", "_exact", "_bloom")

    def __init__(self, *, exact_limit: int) -> None:
        self._exact_limit = exact_limit
        self._exact: set[str] | None = set()
        self._bloom: bytearray | None = None

    @property
    def is_bloom(self) -> bool:
        return self._bloom is not None

    @staticmethod
    def _probes(event_id: str) -> tuple[int, int, int, int, int]:
        return (
            int(event_id[0:8], 16) & _BLOOM_MASK,
            int(event_id[8:16], 16) & _BLOOM_MASK,
            int(event_id[16:24], 16) & _BLOOM_MASK,
            int(event_id[24:32], 16) & _BLOOM_MASK,
            int(event_id[32:40], 16) & _BLOOM_MASK,
        )

    def _add_bloom(self, bloom: bytearray, event_id: str) -> None:
        for bit in self._probes(event_id):
            bloom[bit >> 3] |= 1 << (bit & 7)

    def _promote(self) -> bytearray:
        bloom = bytearray(_BLOOM_BYTES)
        assert self._exact is not None
        for eid in self._exact:
            self._add_bloom(bloom, eid)
        self._exact = None
        self._bloom = bloom
        return bloom

    def add(self, event_id: str) -> None:
        if self._bloom is not None:
            self._add_bloom(self._bloom, event_id)
            return
        assert self._exact is not None
        self._exact.add(event_id)
        if len(self._exact) > self._exact_limit:
            self._promote()

    def might_contain(self, event_id: str) -> bool:
        if self._exact is not None:
            return event_id in self._exact
        assert self._bloom is not None
        bloom = self._bloom
        return all(bloom[bit >> 3] & (1 << (bit & 7)) for bit in self._probes(event_id))


class BronzeEventStore:
    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self._lock = Lock()
        self._dedup_exact_set_limit = 50_000
        self._dedup_max_exact_sessions = 64
        self._dedup_max_bloom_sessions = 2
        self._dedup_catalog: str | None = None
        self._dedup_expected_row_count: int | None = None
        self._dedup_exact_cache: OrderedDict[str, _SessionEventFilter] = OrderedDict()
        self._dedup_bloom_cache: OrderedDict[str, _SessionEventFilter] = OrderedDict()

    def _sync_dedup_cache(self, catalog: str, variants_table: str) -> None:
        rows = self.conn.execute(f"SELECT count(*) FROM {variants_table}").fetchall()
        current_count = int(rows[0][0]) if rows else 0
        if (
            self._dedup_catalog != catalog
            or self._dedup_expected_row_count is None
            or current_count != self._dedup_expected_row_count
        ):
            self._dedup_exact_cache.clear()
            self._dedup_bloom_cache.clear()
            self._dedup_catalog = catalog
            self._dedup_expected_row_count = current_count

    def _store_session_filter(self, session_id: str, filt: _SessionEventFilter) -> None:
        if filt.is_bloom:
            self._dedup_exact_cache.pop(session_id, None)
            self._dedup_bloom_cache[session_id] = filt
            self._dedup_bloom_cache.move_to_end(session_id)
            while len(self._dedup_bloom_cache) > self._dedup_max_bloom_sessions:
                self._dedup_bloom_cache.popitem(last=False)
        else:
            self._dedup_exact_cache[session_id] = filt
            self._dedup_exact_cache.move_to_end(session_id)
            while len(self._dedup_exact_cache) > self._dedup_max_exact_sessions:
                self._dedup_exact_cache.popitem(last=False)

    def _get_or_load_session_filter(self, variants_table: str, session_id: str) -> _SessionEventFilter:
        if session_id in self._dedup_bloom_cache:
            self._dedup_bloom_cache.move_to_end(session_id)
            return self._dedup_bloom_cache[session_id]
        if session_id in self._dedup_exact_cache:
            self._dedup_exact_cache.move_to_end(session_id)
            return self._dedup_exact_cache[session_id]
        filt = _SessionEventFilter(exact_limit=self._dedup_exact_set_limit)
        cur = self.conn.execute(
            f"SELECT DISTINCT capture_event_id FROM {variants_table} WHERE capture_session_id = ?",
            [session_id],
        )
        while True:
            chunk = cur.fetchmany(50_000)
            if not chunk:
                break
            for (eid,) in chunk:
                if eid is not None:
                    filt.add(str(eid))
        self._store_session_filter(session_id, filt)
        return filt

    def object_name(self, name: str) -> str:
        return qualified_bronze_name(self.conn, name)

    def verify_target(self, *, require_initialized: bool = True) -> None:
        forbidden = self.conn.execute(
            """SELECT table_name FROM information_schema.tables
            WHERE table_catalog = current_database()
              AND table_schema NOT IN ('bronze', 'silver', 'gold', 'medallion_audit', 'analytics_warmup')
              AND NOT (
                  table_schema = 'main'
                  AND table_name = 'native_surface_iv30_slot'
              )"""
        ).fetchall()
        if forbidden:
            raise ValueError("Use the governed Medallion DB, not a legacy source database")
        if require_initialized:
            versions = self.conn.execute(f"SELECT version FROM {self.object_name('schema_versions')}").fetchall()
            if versions != [(1,)]:
                raise ValueError("Unsupported Bronze schema version")

    def initialize(self) -> None:
        """Explicit initialization; never rename a catalog/schema to resolve ambiguity."""
        with self._lock:
            self.verify_target(require_initialized=False)
            catalog = _current_catalog(self.conn)
            names = {
                name: _quote_bronze_object(catalog, name)
                for name in (
                    "schema_versions",
                    "ingest_sequence",
                    "event_variants",
                    "input_artifacts",
                    "ingest_batches",
                )
            }
            schema = _quote_bronze_object(catalog, "placeholder").rsplit(".", 1)[0]
            sequence_literal = names["ingest_sequence"].replace("'", "''")
            self.conn.execute("BEGIN TRANSACTION")
            try:
                self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
                self.conn.execute(
                    f"CREATE TABLE IF NOT EXISTS {names['schema_versions']} (version INTEGER PRIMARY KEY)"
                )
                versions = self.conn.execute(f"SELECT version FROM {names['schema_versions']}").fetchall()
                if versions and versions != [(1,)]:
                    raise ValueError("Unsupported Bronze schema version")
                self.conn.execute(f"CREATE SEQUENCE IF NOT EXISTS {names['ingest_sequence']} START 1")
                self.conn.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {names["event_variants"]} (
                        capture_event_id VARCHAR NOT NULL,
                        envelope_hash VARCHAR NOT NULL,
                        ingest_sequence BIGINT DEFAULT nextval('{sequence_literal}'),
                        source VARCHAR NOT NULL,
                        capture_session_id VARCHAR NOT NULL,
                        source_record_id VARCHAR NOT NULL,
                        received_at TIMESTAMPTZ NOT NULL,
                        recorded_at TIMESTAMPTZ NOT NULL,
                        exchange_ts TIMESTAMPTZ,
                        payload BLOB NOT NULL,
                        payload_hash VARCHAR NOT NULL,
                        payload_format VARCHAR NOT NULL,
                        origin_kind VARCHAR NOT NULL,
                        envelope_json VARCHAR NOT NULL,
                        first_batch_key VARCHAR NOT NULL,
                        first_job_id VARCHAR NOT NULL,
                        PRIMARY KEY (capture_event_id, envelope_hash)
                    )
                    """
                )
                self.conn.execute(
                    f"""CREATE TABLE IF NOT EXISTS {names["input_artifacts"]} (
                        artifact_hash VARCHAR PRIMARY KEY,
                        artifact_bytes BLOB NOT NULL,
                        recorded_at TIMESTAMPTZ NOT NULL,
                        first_job_id VARCHAR NOT NULL
                    )"""
                )
                self.conn.execute(
                    f"""CREATE TABLE IF NOT EXISTS {names["ingest_batches"]} (
                        batch_key VARCHAR PRIMARY KEY,
                        batch_fingerprint VARCHAR NOT NULL,
                        input_file_hash VARCHAR NOT NULL,
                        input_events BIGINT NOT NULL,
                        inserted_variants BIGINT NOT NULL,
                        exact_retries BIGINT NOT NULL,
                        conflict_variants BIGINT NOT NULL,
                        last_sequence BIGINT,
                        job_id VARCHAR NOT NULL,
                        committed_at TIMESTAMPTZ NOT NULL
                    )"""
                )
                if not versions:
                    self.conn.execute(f"INSERT INTO {names['schema_versions']} VALUES (1)")
                self.conn.execute("COMMIT")
                logger.debug("Initialized Bronze schema catalog=%s", catalog)
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise

    def append_batch(
        self,
        events: tuple[BronzeEvent, ...],
        *,
        batch_key: str,
        input_artifact: bytes,
        job_id: str,
        max_events: int = 10_000,
        max_payload_bytes: int | None = None,
        max_batch_payload_bytes: int | None = None,
        manage_transaction: bool = True,
    ) -> BronzeReceipt:
        started = time.perf_counter()
        if max_payload_bytes is None:
            max_payload_bytes = configured_bronze_max_payload_bytes()
        if max_batch_payload_bytes is None:
            max_batch_payload_bytes = configured_bronze_max_batch_payload_bytes()

        if not isinstance(events, tuple) or not events or len(events) > max_events:
            raise ValueError("Use a nonempty bounded immutable event batch")
        if not batch_key.strip() or not job_id.strip():
            raise ValueError("Batch and audit job identity are required")
        if not isinstance(input_artifact, bytes) or len(input_artifact) > 16_777_216:
            raise ValueError("Use an exact input artifact of at most 16 MiB")
        if type(max_payload_bytes) is not int or max_payload_bytes < 1:
            raise ValueError("Per-event Bronze payload limit must be a positive integer")
        if type(max_batch_payload_bytes) is not int or max_batch_payload_bytes < 1:
            raise ValueError("Aggregate Bronze batch payload limit must be a positive integer")
        input_file_hash = sha256(input_artifact)
        if any(len(event.payload) > max_payload_bytes for event in events):
            raise ValueError("Payload exceeds configured per-event capture limit")
        aggregate_payload_bytes = len(input_artifact) + sum(len(event.payload) for event in events)
        if aggregate_payload_bytes > max_batch_payload_bytes:
            raise ValueError(
                "Bronze batch payload exceeds configured aggregate limit "
                f"({aggregate_payload_bytes} > {max_batch_payload_bytes} bytes)"
            )
        fingerprint = sha256(
            _json_bytes(
                {
                    "input_file_hash": input_file_hash,
                    "events": [(event.capture_event_id, event.envelope_hash) for event in events],
                }
            )
        )
        with self._lock:
            catalog = _current_catalog(self.conn)
            variants_table = _quote_bronze_object(catalog, "event_variants")
            batches_table = _quote_bronze_object(catalog, "ingest_batches")
            artifacts_table = _quote_bronze_object(catalog, "input_artifacts")
            sequence_literal = _quote_bronze_object(catalog, "ingest_sequence").replace("'", "''")
            if manage_transaction:
                self.conn.execute("BEGIN TRANSACTION")
            try:
                previous = self.conn.execute(
                    f"SELECT batch_fingerprint, last_sequence FROM {batches_table} WHERE batch_key = ?",
                    [batch_key],
                ).fetchone()
                if previous is not None:
                    if previous[0] != fingerprint:
                        raise ValueError("Batch identity reused with different content")
                    if manage_transaction:
                        self.conn.execute("COMMIT")
                    logger.debug(
                        "Bronze batch exact retry batch_key=%s events=%d last_sequence=%s duration_ms=%.2f",
                        batch_key,
                        len(events),
                        previous[1],
                        (time.perf_counter() - started) * 1000,
                    )
                    return BronzeReceipt(
                        batch_key,
                        fingerprint,
                        0,
                        len(events),
                        0,
                        previous[1],
                        already_committed=True,
                    )
                t_art = time.perf_counter()
                artifact = self.conn.execute(
                    f"SELECT artifact_bytes FROM {artifacts_table} WHERE artifact_hash = ?",
                    [input_file_hash],
                ).fetchone()
                if artifact is None:
                    self.conn.execute(
                        f"INSERT INTO {artifacts_table} VALUES (?, ?, ?, ?)",
                        [input_file_hash, input_artifact, datetime.now(UTC), job_id],
                    )
                elif memoryview(artifact[0]) != input_artifact:
                    raise ValueError("Stored input artifact does not match its hash")
                artifact_ms = (time.perf_counter() - t_art) * 1000
                t_dedup = time.perf_counter()
                self._sync_dedup_cache(catalog, variants_table)
                session_ids = list(dict.fromkeys(event.capture_session_id for event in events))
                if len(session_ids) == 1:
                    session_id = session_ids[0]
                    event_ids = list(dict.fromkeys(event.capture_event_id for event in events))
                    session_filter = self._get_or_load_session_filter(variants_table, session_id)
                    candidate_ids = [eid for eid in event_ids if session_filter.might_contain(eid)]
                    if candidate_ids:
                        existing_rows = self.conn.execute(
                            f"""SELECT capture_event_id, envelope_hash
                            FROM {variants_table}
                            WHERE capture_session_id = ?
                            AND capture_event_id IN (SELECT unnest(?))""",
                            [session_id, candidate_ids],
                        ).fetchall()
                    else:
                        existing_rows = []
                else:
                    by_session: dict[str, list[str]] = {}
                    for event in events:
                        by_session.setdefault(event.capture_session_id, []).append(event.capture_event_id)
                    candidate_sessions: list[str] = []
                    candidate_ids = []
                    for sid, eids in by_session.items():
                        session_filter = self._get_or_load_session_filter(variants_table, sid)
                        hits = [eid for eid in dict.fromkeys(eids) if session_filter.might_contain(eid)]
                        if hits:
                            candidate_sessions.append(sid)
                            candidate_ids.extend(hits)
                    if candidate_ids:
                        existing_rows = self.conn.execute(
                            f"""SELECT capture_event_id, envelope_hash
                            FROM {variants_table}
                            WHERE capture_session_id IN (SELECT unnest(?))
                            AND capture_event_id IN (SELECT unnest(?))""",
                            [candidate_sessions, list(dict.fromkeys(candidate_ids))],
                        ).fetchall()
                    else:
                        existing_rows = []
                variants_by_event: dict[str, set[str]] = {}
                for capture_event_id, envelope_hash in existing_rows:
                    variants_by_event.setdefault(capture_event_id, set()).add(envelope_hash)
                dedup_ms = (time.perf_counter() - t_dedup) * 1000
                inserted = retries = conflicts = 0
                recorded_at = datetime.now(UTC)
                cols: dict[str, list[Any]] = {field.name: [] for field in _EVENT_VARIANTS_SCHEMA}
                for event in events:
                    variants = variants_by_event.setdefault(event.capture_event_id, set())
                    if event.envelope_hash in variants:
                        retries += 1
                        continue
                    conflicts += int(bool(variants))
                    cols["capture_event_id"].append(event.capture_event_id)
                    cols["envelope_hash"].append(event.envelope_hash)
                    cols["source"].append(event.source)
                    cols["capture_session_id"].append(event.capture_session_id)
                    cols["source_record_id"].append(event.source_record_id)
                    cols["received_at"].append(
                        event.received_at if event.received_at.tzinfo is UTC else event.received_at.astimezone(UTC)
                    )
                    cols["recorded_at"].append(recorded_at)
                    cols["exchange_ts"].append(
                        (event.exchange_ts if event.exchange_ts.tzinfo is UTC else event.exchange_ts.astimezone(UTC))
                        if event.exchange_ts is not None
                        else None
                    )
                    cols["payload"].append(event.payload)
                    cols["payload_hash"].append(event.payload_hash)
                    cols["payload_format"].append(event.payload_format)
                    cols["origin_kind"].append(event.origin_kind)
                    cols["envelope_json"].append(event.envelope_json)
                    cols["first_batch_key"].append(batch_key)
                    cols["first_job_id"].append(job_id)
                    inserted += 1
                    variants.add(event.envelope_hash)
                t_ins = time.perf_counter()
                if inserted:
                    variants_arrow = pa.table(cols, schema=_EVENT_VARIANTS_SCHEMA)
                    self.conn.register("_tmp_bronze_event_variants", variants_arrow)
                    try:
                        self.conn.execute(
                            f"""INSERT INTO {variants_table} (
                                capture_event_id, envelope_hash, source, capture_session_id,
                                source_record_id, received_at, recorded_at, exchange_ts,
                                payload, payload_hash, payload_format, origin_kind,
                                envelope_json, first_batch_key, first_job_id, ingest_sequence
                            )
                            SELECT
                                capture_event_id, envelope_hash, source, capture_session_id,
                                source_record_id, received_at, recorded_at, exchange_ts,
                                payload, payload_hash, payload_format, origin_kind,
                                envelope_json, first_batch_key, first_job_id,
                                nextval('{sequence_literal}')
                            FROM _tmp_bronze_event_variants"""
                        )
                    finally:
                        with contextlib.suppress(Exception):
                            self.conn.unregister("_tmp_bronze_event_variants")
                    sequence = self.conn.execute(f"SELECT currval('{sequence_literal}')").fetchone()
                else:
                    sequence = self.conn.execute(f"SELECT max(last_sequence) FROM {batches_table}").fetchone()
                insert_ms = (time.perf_counter() - t_ins) * 1000
                last = sequence[0] if sequence is not None else None
                t_commit = time.perf_counter()
                self.conn.execute(
                    f"INSERT INTO {batches_table} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        batch_key,
                        fingerprint,
                        input_file_hash,
                        len(events),
                        inserted,
                        retries,
                        conflicts,
                        last,
                        job_id,
                        datetime.now(UTC),
                    ],
                )
                if manage_transaction:
                    self.conn.execute("COMMIT")
                if inserted:
                    if self._dedup_expected_row_count is not None:
                        self._dedup_expected_row_count += inserted
                    inserted_by_session: dict[str, list[str]] = {}
                    for sid, eid in zip(cols["capture_session_id"], cols["capture_event_id"], strict=True):
                        inserted_by_session.setdefault(sid, []).append(eid)
                    for sid, eids in inserted_by_session.items():
                        filt = self._dedup_bloom_cache.get(sid) or self._dedup_exact_cache.get(sid)
                        if filt is not None:
                            was_bloom = filt.is_bloom
                            for eid in eids:
                                filt.add(eid)
                            if not was_bloom and filt.is_bloom:
                                self._store_session_filter(sid, filt)
                commit_ms = (time.perf_counter() - t_commit) * 1000
                duration_ms = (time.perf_counter() - started) * 1000
                if duration_ms >= 500.0:
                    logger.info(
                        "Bronze slow append batch_key=%s inserted=%d "
                        "artifact_ms=%.1f dedup_ms=%.1f insert_ms=%.1f commit_ms=%.1f total_ms=%.1f",
                        batch_key,
                        inserted,
                        artifact_ms,
                        dedup_ms,
                        insert_ms,
                        commit_ms,
                        duration_ms,
                    )
                if conflicts:
                    logger.warning(
                        "Bronze batch committed with conflicts batch_key=%s events=%d inserted=%d "
                        "retries=%d conflicts=%d last_sequence=%s duration_ms=%.2f",
                        batch_key,
                        len(events),
                        inserted,
                        retries,
                        conflicts,
                        last,
                        duration_ms,
                    )
                else:
                    logger.debug(
                        "Bronze batch committed batch_key=%s events=%d inserted=%d retries=%d "
                        "last_sequence=%s duration_ms=%.2f",
                        batch_key,
                        len(events),
                        inserted,
                        retries,
                        last,
                        duration_ms,
                    )
                return BronzeReceipt(batch_key, fingerprint, inserted, retries, conflicts, last)
            except BaseException:
                if manage_transaction:
                    self.conn.execute("ROLLBACK")
                raise

    def conflicting_event_ids(self, event_ids: list[str] | tuple[str, ...] | None = None) -> tuple[str, ...]:
        table = self.object_name("event_variants")
        if event_ids is not None:
            if not event_ids:
                return ()
            rows = self.conn.execute(
                f"SELECT capture_event_id FROM {table} "
                "WHERE capture_event_id IN (SELECT unnest(?)) "
                "GROUP BY capture_event_id HAVING count(*) > 1 ORDER BY capture_event_id",
                [list(event_ids)],
            ).fetchall()
        else:
            rows = self.conn.execute(
                f"SELECT capture_event_id FROM {table} "
                "GROUP BY capture_event_id HAVING count(*) > 1 ORDER BY capture_event_id"
            ).fetchall()
        return tuple(row[0] for row in rows)

    def invalidate_dedup_cache(self) -> None:
        with self._lock:
            self._dedup_exact_cache.clear()
            self._dedup_bloom_cache.clear()
            self._dedup_expected_row_count = None

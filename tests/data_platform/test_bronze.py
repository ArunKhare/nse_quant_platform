"""Real DuckDB tests for byte preservation, atomic batches and retry/conflict identity."""

from __future__ import annotations

import base64
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from typing import Any, cast

import duckdb
import pytest

from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.bronze_import import main, parse_events


class _SpyConnection:
    """Thin delegating wrapper around DuckDBPyConnection for query counting & fault injection."""

    def __init__(self, inner: duckdb.DuckDBPyConnection) -> None:
        self._inner = inner
        self.queries: list[str] = []
        self._fail_once_substring: str | None = None

    def fail_next_matching(self, substring: str) -> None:
        self._fail_once_substring = substring

    def execute(self, query: str, parameters: Any = None) -> Any:
        self.queries.append(query)
        if self._fail_once_substring and self._fail_once_substring in query:
            self._fail_once_substring = None
            raise RuntimeError(f"Injected failure on query matching {query[:60]!r}")
        if parameters is None:
            return self._inner.execute(query)
        return self._inner.execute(query, parameters)

    def dedup_query_count(self) -> int:
        return sum(1 for q in self.queries if "SELECT capture_event_id, envelope_hash" in q and "event_variants" in q)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _make_event(
    *,
    session_id: str = "session-1",
    record_id: str = "frame-000000000001",
    payload: bytes = b'{"ltp": 24500.0}',
    source: str = "kite_ws",
    received_at: datetime | None = None,
) -> BronzeEvent:
    return BronzeEvent(
        source=source,
        capture_session_id=session_id,
        source_record_id=record_id,
        received_at=received_at or datetime(2026, 12, 30, 4, 30, 0, tzinfo=UTC),
        payload=payload,
        payload_format="kite-frame@1",
        origin_kind="live_provider",
    )


def _open_spy_store() -> tuple[_SpyConnection, BronzeEventStore]:
    raw_conn = duckdb.connect(":memory:")
    spy = _SpyConnection(raw_conn)
    store = BronzeEventStore(spy)
    store.initialize()
    return spy, store


def _count_variants(conn: Any, session_id: str | None = None) -> int:
    if session_id is None:
        row = conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone()
    else:
        row = conn.execute(
            "SELECT count(*) FROM bronze.event_variants WHERE capture_session_id = ?",
            [session_id],
        ).fetchone()
    assert row is not None
    return int(row[0])


# ---------------------------------------------------------------------------
# 1. Exact retries (cross-batch and intra-batch)
# ---------------------------------------------------------------------------
def test_dedup_exact_retries_cross_and_intra_batch() -> None:
    conn, store = _open_spy_store()
    e1 = _make_event(record_id="frame-0001", payload=b"p1")
    e2 = _make_event(record_id="frame-0002", payload=b"p2")
    e3 = _make_event(record_id="frame-0003", payload=b"p3")

    r1 = store.append_batch((e1, e2), batch_key="b1", input_artifact=b"art-1", job_id="job-1")
    assert (r1.inserted_variants, r1.exact_retries, r1.conflict_variants) == (2, 0, 0)

    # e2 is a cross-batch exact retry; e3 appears twice inside the same batch
    r2 = store.append_batch((e2, e3, e3), batch_key="b2", input_artifact=b"art-2", job_id="job-2")
    assert (r2.inserted_variants, r2.exact_retries, r2.conflict_variants) == (1, 2, 0)
    assert _count_variants(conn, "session-1") == 3


# ---------------------------------------------------------------------------
# 2. Conflict variants (same capture_event_id, different envelope_hash)
# ---------------------------------------------------------------------------
def test_dedup_conflict_variants_detected_and_then_retried() -> None:
    conn, store = _open_spy_store()
    original = _make_event(record_id="frame-0001", payload=b'{"ltp": 24500.0}')
    conflicting = _make_event(record_id="frame-0001", payload=b'{"ltp": 24505.0}')
    assert original.capture_event_id == conflicting.capture_event_id
    assert original.envelope_hash != conflicting.envelope_hash

    r1 = store.append_batch((original,), batch_key="b1", input_artifact=b"art-1", job_id="job-1")
    assert (r1.inserted_variants, r1.exact_retries, r1.conflict_variants) == (1, 0, 0)

    # Same capture_event_id with modified payload must register as a conflict variant
    r2 = store.append_batch((conflicting,), batch_key="b2", input_artifact=b"art-2", job_id="job-2")
    assert (r2.inserted_variants, r2.exact_retries, r2.conflict_variants) == (1, 0, 1)
    assert _count_variants(conn, "session-1") == 2

    # Replaying the conflicting variant must now be classified as an exact retry, not a 2nd conflict
    r3 = store.append_batch((conflicting,), batch_key="b3", input_artifact=b"art-3", job_id="job-3")
    assert (r3.inserted_variants, r3.exact_retries, r3.conflict_variants) == (0, 1, 0)
    assert _count_variants(conn, "session-1") == 2


# ---------------------------------------------------------------------------
# 3. Rolled-back appends must not poison the in-memory session filter or count
# ---------------------------------------------------------------------------
def test_dedup_rolled_back_append_does_not_poison_cache() -> None:
    conn, store = _open_spy_store()
    e1 = _make_event(record_id="frame-0001", payload=b"p1")
    e2 = _make_event(record_id="frame-0002", payload=b"p2")
    e2_alt = _make_event(record_id="frame-0002", payload=b"p2-alt")
    e3 = _make_event(record_id="frame-0003", payload=b"p3")

    store.append_batch((e1,), batch_key="b1", input_artifact=b"art-1", job_id="job-1")

    # Fail after event_variants insert but before COMMIT (when recording ingest_batches)
    conn.fail_next_matching("ingest_batches")
    with pytest.raises(RuntimeError, match="Injected failure"):
        store.append_batch((e2, e3), batch_key="b2-fail", input_artifact=b"art-2", job_id="job-2")

    assert _count_variants(conn, "session-1") == 1

    # Submitting an alternate payload for rolled-back e2 must insert cleanly with 0 retries/0 conflicts,
    # and submitting rolled-back e3 must also insert cleanly with 0 retries.
    r_recover = store.append_batch(
        (e2_alt, e3),
        batch_key="b2-ok",
        input_artifact=b"art-2-ok",
        job_id="job-3",
    )
    assert (r_recover.inserted_variants, r_recover.exact_retries, r_recover.conflict_variants) == (
        2,
        0,
        0,
    )
    assert _count_variants(conn, "session-1") == 3

    # Original e1 from committed batch b1 must still be detected as an exact retry
    r_retry = store.append_batch((e1,), batch_key="b3", input_artifact=b"art-3", job_id="job-4")
    assert (r_retry.inserted_variants, r_retry.exact_retries, r_retry.conflict_variants) == (0, 1, 0)


# ---------------------------------------------------------------------------
# 4. Multi-session batches keep per-session filters accurate before & after
# ---------------------------------------------------------------------------
def test_dedup_multi_session_batch_syncs_all_sessions() -> None:
    conn, store = _open_spy_store()
    s1_e1 = _make_event(session_id="sess-A", record_id="r1", payload=b"a1")
    s2_e1 = _make_event(session_id="sess-B", record_id="r1", payload=b"b1")

    store.append_batch((s1_e1,), batch_key="seed-A", input_artifact=b"art-A", job_id="job-A")
    store.append_batch((s2_e1,), batch_key="seed-B", input_artifact=b"art-B", job_id="job-B")

    s2_e1_conflict = _make_event(session_id="sess-B", record_id="r1", payload=b"b1-conflict")
    s1_e2_new = _make_event(session_id="sess-A", record_id="r2", payload=b"a2")
    s3_e1_new = _make_event(session_id="sess-C", record_id="r1", payload=b"c1")

    r_multi = store.append_batch(
        (s1_e1, s2_e1_conflict, s1_e2_new, s3_e1_new),
        batch_key="multi-1",
        input_artifact=b"art-multi",
        job_id="job-multi",
    )
    assert (r_multi.inserted_variants, r_multi.exact_retries, r_multi.conflict_variants) == (3, 1, 1)

    # Subsequent single-session appends must see rows committed by the multi-session batch
    r_follow_c = store.append_batch(
        (s3_e1_new, _make_event(session_id="sess-C", record_id="r1", payload=b"c1-conflict")),
        batch_key="follow-C",
        input_artifact=b"art-follow-C",
        job_id="job-follow-C",
    )
    assert (
        r_follow_c.inserted_variants,
        r_follow_c.exact_retries,
        r_follow_c.conflict_variants,
    ) == (1, 1, 1)
    assert _count_variants(conn) == 6


# ---------------------------------------------------------------------------
# 5. Out-of-band external SQL inserts invalidate the cached session pre-filter
# ---------------------------------------------------------------------------
def test_dedup_external_sql_insert_invalidates_session_cache() -> None:
    conn, store = _open_spy_store()
    e1 = _make_event(record_id="frame-0001", payload=b"p1")
    store.append_batch((e1,), batch_key="b1", input_artifact=b"art-1", job_id="job-1")

    # Bypass BronzeEventStore and insert an event directly via SQL
    ext_event = _make_event(record_id="frame-external", payload=b"ext-v1")
    now = datetime(2026, 12, 30, 5, 0, 0, tzinfo=UTC)
    conn.execute(
        """
        INSERT INTO bronze.event_variants (
            capture_event_id, envelope_hash, source, capture_session_id,
            source_record_id, received_at, recorded_at, exchange_ts,
            payload, payload_hash, payload_format, origin_kind,
            envelope_json, first_batch_key, first_job_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ext_event.capture_event_id,
            ext_event.envelope_hash,
            ext_event.source,
            ext_event.capture_session_id,
            ext_event.source_record_id,
            ext_event.received_at,
            now,
            None,
            ext_event.payload,
            ext_event.payload_hash,
            ext_event.payload_format,
            ext_event.origin_kind,
            ext_event.envelope_json,
            "external-batch",
            "external-job",
        ],
    )

    ext_conflict = _make_event(record_id="frame-external", payload=b"ext-v2")
    fresh = _make_event(record_id="frame-fresh", payload=b"fresh")

    # Store must notice the row-count change, reload/bypass stale cache, and detect both
    # the exact retry and the conflict variant for ext_event.
    r2 = store.append_batch(
        (ext_event, ext_conflict, fresh),
        batch_key="b2",
        input_artifact=b"art-2",
        job_id="job-2",
    )
    assert (r2.inserted_variants, r2.exact_retries, r2.conflict_variants) == (2, 1, 1)
    assert _count_variants(conn, "session-1") == 4


# ---------------------------------------------------------------------------
# 6. Bloom promotion & fast-path SQL skip (enable once Bloom pre-filter lands)
# ---------------------------------------------------------------------------
def test_dedup_bloom_prefilter_skips_sql_on_definite_misses_and_catches_hits() -> None:
    conn, store = _open_spy_store()
    if not hasattr(store, "_dedup_exact_set_limit"):
        pytest.skip("Session Bloom pre-filter not yet added to BronzeEventStore")

    # Force promotion from small exact set -> Bloom filter after 8 events
    store._dedup_exact_set_limit = 8

    seed = tuple(_make_event(record_id=f"frame-{i:04d}", payload=f"p{i}".encode()) for i in range(12))
    r_seed = store.append_batch(seed, batch_key="seed", input_artifact=b"art-seed", job_id="job-seed")
    assert (r_seed.inserted_variants, r_seed.exact_retries, r_seed.conflict_variants) == (12, 0, 0)

    # Next disjoint batch should be answered in-memory by the Bloom filter (0 dedup SQL queries)
    dedup_before = conn.dedup_query_count()
    fresh = tuple(_make_event(record_id=f"frame-{i:04d}", payload=f"p{i}".encode()) for i in range(12, 24))
    r_fresh = store.append_batch(fresh, batch_key="fresh", input_artifact=b"art-fresh", job_id="job-fresh")
    assert (r_fresh.inserted_variants, r_fresh.exact_retries, r_fresh.conflict_variants) == (12, 0, 0)
    assert conn.dedup_query_count() == dedup_before

    # A batch containing one retry + one conflict must hit the Bloom filter, fall back to SQL, and classify accurately
    retry_ev = seed[3]
    conflict_ev = _make_event(record_id="frame-0015", payload=b"p15-conflict")
    r_hit = store.append_batch(
        (retry_ev, conflict_ev),
        batch_key="hit",
        input_artifact=b"art-hit",
        job_id="job-hit",
    )
    assert (r_hit.inserted_variants, r_hit.exact_retries, r_hit.conflict_variants) == (1, 1, 1)
    assert conn.dedup_query_count() == dedup_before + 1


def event():
    return BronzeEvent(
        source="fixture",
        capture_session_id="session-1",
        source_record_id="receipt-1",
        received_at=datetime(2026, 10, 30, 9, 15, tzinfo=UTC),
        payload=b"\x00original\xff",
        payload_format="binary",
        origin_kind="historical_import",
    )


@pytest.fixture
def store():
    conn = duckdb.connect(":memory:")
    result = BronzeEventStore(conn)
    result.initialize()
    try:
        yield result
    finally:
        conn.close()


def append(store, events=None, key="batch-1", artifact=b"fixture-artifact"):
    return store.append_batch(
        events if events is not None else (event(),),
        batch_key=key,
        input_artifact=artifact,
        job_id="job-1",
    )


def count(store, table="event_variants"):
    row = store.conn.execute("SELECT count(*) FROM bronze." + table).fetchone()
    assert row is not None
    return row[0]


def test_unified_medallion_schemas_are_allowed():
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE SCHEMA silver")
        conn.execute("CREATE TABLE silver.normalized AS SELECT 1 AS value")
        conn.execute("CREATE SCHEMA gold")
        conn.execute("CREATE TABLE gold.features AS SELECT 1 AS value")
        store = BronzeEventStore(conn)
        store.initialize()
        store.verify_target()
    finally:
        conn.close()


def test_native_surface_quack_transport_slot_is_allowed_in_main_schema():
    conn = duckdb.connect(":memory:")
    try:
        conn.execute(
            "CREATE TABLE main.native_surface_iv30_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )
        store = BronzeEventStore(conn)
        store.initialize()
        store.verify_target()
    finally:
        conn.close()


def test_unrecognized_main_schema_table_remains_rejected():
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE TABLE main.unexpected AS SELECT 1 AS value")
        with pytest.raises(ValueError, match="governed Medallion"):
            BronzeEventStore(conn).initialize()
        assert conn.execute("SELECT * FROM main.unexpected").fetchall() == [(1,)]
        assert (
            conn.execute("SELECT schema_name FROM information_schema.schemata WHERE schema_name='bronze'").fetchall()
            == []
        )
    finally:
        conn.close()


def test_constructor_has_no_writes():
    conn = duckdb.connect(":memory:")
    try:
        BronzeEventStore(conn)
        assert conn.execute("SHOW TABLES").fetchall() == []
    finally:
        conn.close()


def test_existing_unrelated_data_rejected_without_schema_mutation():
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE TABLE original_data AS SELECT 42 AS value")
        with pytest.raises(ValueError, match="governed Medallion"):
            BronzeEventStore(conn).initialize()
        assert conn.execute("SELECT * FROM original_data").fetchall() == [(42,)]
        assert (
            conn.execute("SELECT schema_name FROM information_schema.schemata WHERE schema_name='bronze'").fetchall()
            == []
        )
    finally:
        conn.close()


def test_exact_payload_and_input_artifact_preserved(store):
    receipt = append(store)
    row = store.conn.execute("SELECT payload, received_at, exchange_ts FROM bronze.event_variants").fetchone()
    assert row is not None
    assert bytes(row[0]) == event().payload
    assert row[1] == event().received_at and row[2] is None
    artifact = store.conn.execute("SELECT artifact_bytes FROM bronze.input_artifacts").fetchone()
    assert artifact is not None and bytes(artifact[0]) == b"fixture-artifact"
    assert receipt.inserted_variants == 1


def test_batch_exact_retry_returns_no_new_writes(store):
    first = append(store)
    retry = append(store)
    assert retry.already_committed and retry.inserted_variants == 0
    assert retry.exact_retries == 1 and retry.last_sequence == first.last_sequence
    assert count(store) == 1 and count(store, "ingest_batches") == 1


def test_retry_in_another_batch_and_duplicate_in_same_batch(store):
    receipt = append(store, (event(), event()))
    assert receipt.inserted_variants == 1 and receipt.exact_retries == 1
    later = append(store, key="batch-2")
    assert later.inserted_variants == 0 and later.exact_retries == 1
    assert count(store) == 1 and count(store, "ingest_batches") == 2


def test_conflict_preserves_original_and_alternative(store):
    append(store)
    changed = replace(event(), payload=b"corrected")
    receipt = append(store, (changed,), key="batch-2", artifact=b"correction-artifact")
    assert receipt.conflict_variants == 1 and count(store) == 2
    payloads = store.conn.execute("SELECT payload FROM bronze.event_variants ORDER BY ingest_sequence").fetchall()
    assert [bytes(row[0]) for row in payloads] == [event().payload, b"corrected"]
    assert store.conflicting_event_ids() == (event().capture_event_id,)


def test_metadata_change_is_also_a_conflict(store):
    append(store)
    changed = replace(event(), received_at=event().received_at + timedelta(seconds=1))
    assert append(store, (changed,), key="batch-2").conflict_variants == 1
    assert count(store) == 2


def test_new_receipt_identity_does_not_collapse_identical_ticks(store):
    receipt = append(store, (event(), replace(event(), source_record_id="receipt-2")))
    assert receipt.inserted_variants == 2 and receipt.conflict_variants == 0


def test_changed_batch_content_fails_without_overwriting(store):
    append(store)
    with pytest.raises(ValueError, match="Batch identity"):
        append(store, (replace(event(), payload=b"changed"),))
    assert count(store) == 1 and count(store, "ingest_batches") == 1


def test_equivalent_timezones_have_identical_envelopes():
    ist = timezone(timedelta(hours=5, minutes=30))
    assert (
        event().envelope_hash
        == replace(
            event(),
            received_at=event().received_at.astimezone(ist),
        ).envelope_hash
    )


def test_naive_time_and_nonbyte_payload_rejected():
    with pytest.raises(ValueError):
        replace(event(), received_at=datetime(2026, 10, 30))
    with pytest.raises(TypeError):
        replace(event(), payload="not-bytes")


def test_aggregate_batch_payload_limit_rejects_before_writes(store):
    with pytest.raises(ValueError, match="aggregate limit"):
        store.append_batch(
            (replace(event(), payload=b"12345"),),
            batch_key="oversized-batch",
            input_artifact=b"artifact",
            job_id="job",
            max_payload_bytes=10,
            max_batch_payload_bytes=10,
        )
    assert count(store) == 0
    assert count(store, "input_artifacts") == 0
    assert count(store, "ingest_batches") == 0


def test_limits_reject_before_writes(store):
    with pytest.raises(ValueError):
        store.append_batch((event(),), batch_key="batch", input_artifact=b"a", job_id="job", max_payload_bytes=1)
    assert count(store) == 0
    with pytest.raises(ValueError):
        append(store, events=())


def test_transaction_rolls_back_all_events_artifact_and_batch(store):
    class FailingConnection:
        def __init__(self, real):
            self.real = real
            self.inserts = 0

        def execute(self, sql, parameters=None):
            if "INSERT INTO" in sql and "event_variants" in sql:
                self.inserts += 1
                if self.inserts == 1:
                    raise RuntimeError("injected write failure")

            if parameters is not None:
                return self.real.execute(sql, parameters)

            return self.real.execute(sql)

        def register(self, *args, **kwargs):
            return self.real.register(*args, **kwargs)

        def unregister(self, *args, **kwargs):
            return self.real.unregister(*args, **kwargs)

    connection = FailingConnection(store.conn)
    faulty = BronzeEventStore(cast(duckdb.DuckDBPyConnection, connection))

    with pytest.raises(RuntimeError, match="injected"):
        append(
            faulty,
            (
                event(),
                replace(event(), source_record_id="receipt-2"),
            ),
        )

    assert connection.inserts == 1
    assert count(store) == 0
    assert count(store, "input_artifacts") == 0
    assert count(store, "ingest_batches") == 0

    # The connection remains usable after rollback.
    assert append(store).inserted_variants == 1


def test_initialize_retry_and_unknown_schema(store):
    store.initialize()
    store.conn.execute("UPDATE bronze.schema_versions SET version=99")
    with pytest.raises(ValueError, match="Unsupported"):
        store.initialize()


def encoded_event():
    return {
        "envelope_version": 1,
        "source": "fixture",
        "capture_session_id": "session-1",
        "source_record_id": "record-1",
        "received_at": "2026-10-30T09:15:00+00:00",
        "payload_base64": base64.b64encode(b'{"price":100}').decode(),
        "payload_format": "decoded_provider_json",
        "origin_kind": "historical_import",
    }


def test_parse_preserves_exact_payload_and_missing_exchange_time():
    raw = json.dumps(encoded_event()).encode() + b"\n"
    events = parse_events(raw)
    assert events[0].payload == b'{"price":100}' and events[0].exchange_ts is None


def test_parse_rejects_mismatched_capture_payload_hash():
    value = encoded_event()
    value["payload_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="payload checksum"):
        parse_events(json.dumps(value).encode())


@pytest.mark.parametrize(
    "change",
    [
        {"envelope_version": 2},
        {"payload_base64": "%%%"},
        {"received_at": "2026-10-30T09:15:00"},
        {"unknown_field": "value"},
        {"origin_kind": "pretend"},
    ],
)
def test_invalid_import_envelopes(change):
    value = encoded_event()
    value.update(change)
    with pytest.raises(ValueError):
        parse_events(json.dumps(value).encode())


def test_import_plan_does_not_create_db_or_manifests(tmp_path, capsys):
    source = tmp_path / "events.jsonl"
    source.write_bytes(json.dumps(encoded_event()).encode())
    database = tmp_path / "bronze.duckdb"
    manifests = tmp_path / "manifests"
    assert (
        main(
            [
                "--input",
                str(source),
                "--bronze-db",
                str(database),
                "--manifest-root",
                str(manifests),
                "--batch-key",
                "batch-1",
            ]
        )
        == 0
    )
    assert '"PLANNED"' in capsys.readouterr().out
    assert not database.exists() and not manifests.exists()


def test_immutable_event_hashes_and_envelope_are_computed_once(monkeypatch):
    import nse_quant.data_platform.bronze as bronze_module

    original_sha256 = bronze_module.sha256
    calls = 0

    def counted_sha256(payload: bytes) -> str:
        nonlocal calls
        calls += 1
        return original_sha256(payload)

    monkeypatch.setattr(bronze_module, "sha256", counted_sha256)
    value = event()

    event_id = value.capture_event_id
    payload_hash = value.payload_hash
    envelope_json = value.envelope_json
    envelope_hash = value.envelope_hash

    assert value.capture_event_id == event_id
    assert value.payload_hash == payload_hash
    assert value.envelope_json == envelope_json
    assert value.envelope_hash == envelope_hash
    assert calls == 3

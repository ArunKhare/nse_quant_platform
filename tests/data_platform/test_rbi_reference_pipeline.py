from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone

import duckdb
import pytest

from nse_quant.data_platform import rbi_reference_pipeline as pipeline
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore

REVISION = "a" * 40
ACTOR = "medallion_store_owner"


def _bronze(tmp_path):
    conn = duckdb.connect(str(tmp_path / "bronze.duckdb"))
    BronzeEventStore(conn).initialize()
    AuditLedger(conn).initialize()
    return conn


def _silver(tmp_path):
    conn = duckdb.connect(str(tmp_path / "reference_data.duckdb"))
    pipeline.initialize_rbi_reference_silver(conn)
    return conn


def _normalization_result():
    return {
        "revision_id": "b" * 64,
        "input_revision_id": "c" * 64,
        "context_sha256": "d" * 64,
        "recording_fingerprint": "e" * 64,
        "job_id": "silver-job",
        "record_count": 1,
        "inserted": True,
        "decision_eligibility_asserted": False,
    }


def test_request_window_and_batch_identity_are_deterministic():
    start, end = pipeline.rbi_reference_request_window(date(2026, 11, 30))

    assert start == datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    assert end == datetime(2026, 11, 30, 23, 59, 59, 999999, tzinfo=UTC)
    key = pipeline.rbi_reference_batch_key(from_dt=start, to_dt=end)
    assert key == pipeline.rbi_reference_batch_key(
        from_dt=start.astimezone(timezone(timedelta(hours=5, minutes=30))),
        to_dt=end.astimezone(timezone(timedelta(hours=5, minutes=30))),
    )
    next_start, next_end = pipeline.rbi_reference_request_window(date(2026, 12, 1))
    assert key != pipeline.rbi_reference_batch_key(from_dt=next_start, to_dt=next_end)


def test_existing_bronze_batch_is_verified_and_normalized_without_refetch(
    tmp_path, monkeypatch
):
    bronze = _bronze(tmp_path)
    silver = _silver(tmp_path)
    try:
        day = date(2026, 11, 30)
        start, end = pipeline.rbi_reference_request_window(day)
        batch_key = pipeline.rbi_reference_batch_key(from_dt=start, to_dt=end)
        manifest_sha = "f" * 64
        batch_table = BronzeEventStore(bronze).object_name("ingest_batches")
        bronze.execute(
            f"INSERT INTO {batch_table} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [batch_key, "1" * 64, manifest_sha, 1, 1, 0, 0, 1, "bronze-job", datetime.now(UTC)],
        )
        replayed = {
            "provider_id": pipeline.PROVIDER_ID,
            "dataset": pipeline.DATASET,
            "subject": pipeline.SUBJECT,
            "records": ({"source_record_id": "rbi-release-1"},),
        }
        read_calls = []
        normalize_calls = []

        def read_exact(conn, *, batch_key, expected_manifest_sha256):
            read_calls.append((batch_key, expected_manifest_sha256))
            return replayed

        def forbidden_fetch(*args, **kwargs):
            raise AssertionError("A committed Bronze batch must never be fetched again")

        def normalize(*args, **kwargs):
            normalize_calls.append(kwargs)
            return _normalization_result()

        monkeypatch.setattr(pipeline, "read_reference_data_batch", read_exact)
        monkeypatch.setattr(pipeline, "ingest_reference_data", forbidden_fetch)
        monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)

        result = pipeline.acquire_and_normalize_rbi_reference(
            bronze,
            silver,
            session_day=day,
            actor_id=ACTOR,
            code_revision=REVISION,
        )

        assert read_calls == [(batch_key, manifest_sha)]
        assert len(normalize_calls) == 1
        assert normalize_calls[0]["batch_key"] == batch_key
        assert normalize_calls[0]["manifest_sha256"] == manifest_sha
        assert result["acquisition"]["recovered_existing_bronze_batch"] is True
        assert result["silver"]["revision_id"] == "b" * 64
        assert result["decision_eligibility_asserted"] is False
    finally:
        silver.close()
        bronze.close()


def test_new_scope_ingests_once_then_normalizes_exact_batch(tmp_path, monkeypatch):
    bronze = _bronze(tmp_path)
    silver = _silver(tmp_path)
    try:
        day = date(2026, 11, 30)
        start, end = pipeline.rbi_reference_request_window(day)
        expected_key = pipeline.rbi_reference_batch_key(from_dt=start, to_dt=end)
        ingest_calls = []
        normalize_calls = []

        def ingest(registry, conn, **kwargs):
            ingest_calls.append((registry, kwargs))
            return {
                "batch_key": expected_key,
                "manifest_sha256": "9" * 64,
                "record_count": 1,
            }

        def normalize(*args, **kwargs):
            normalize_calls.append(kwargs)
            return _normalization_result()

        monkeypatch.setattr(pipeline, "ingest_reference_data", ingest)
        monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)

        result = pipeline.acquire_and_normalize_rbi_reference(
            bronze,
            silver,
            session_day=day,
            actor_id=ACTOR,
            code_revision=REVISION,
        )

        assert len(ingest_calls) == 1
        registry, request = ingest_calls[0]
        assert registry.get(pipeline.PROVIDER_ID).provider_id == pipeline.PROVIDER_ID
        assert request["provider_id"] == pipeline.PROVIDER_ID
        assert request["dataset"] == pipeline.DATASET
        assert request["subject"] == pipeline.SUBJECT
        assert request["from_dt"] == start
        assert request["to_dt"] == end
        assert len(normalize_calls) == 1
        assert result["acquisition"]["recovered_existing_bronze_batch"] is False
        assert result["decision_eligibility_asserted"] is False
    finally:
        silver.close()
        bronze.close()


def test_existing_batch_scope_mismatch_fails_before_normalization(tmp_path, monkeypatch):
    bronze = _bronze(tmp_path)
    silver = _silver(tmp_path)
    try:
        day = date(2026, 11, 30)
        start, end = pipeline.rbi_reference_request_window(day)
        batch_key = pipeline.rbi_reference_batch_key(from_dt=start, to_dt=end)
        batch_table = BronzeEventStore(bronze).object_name("ingest_batches")
        bronze.execute(
            f"INSERT INTO {batch_table} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [batch_key, "1" * 64, "f" * 64, 1, 1, 0, 0, 1, "bronze-job", datetime.now(UTC)],
        )
        monkeypatch.setattr(
            pipeline,
            "read_reference_data_batch",
            lambda *args, **kwargs: {
                "provider_id": "unexpected_provider",
                "dataset": pipeline.DATASET,
                "subject": pipeline.SUBJECT,
                "records": (),
            },
        )
        monkeypatch.setattr(
            pipeline,
            "normalize_reference_data_batch",
            lambda *args, **kwargs: pytest.fail("Normalization must not run for a mismatched batch"),
        )

        with pytest.raises(ValueError, match="RBI_REFERENCE_BRONZE_BATCH_SCOPE_MISMATCH"):
            pipeline.acquire_and_normalize_rbi_reference(
                bronze,
                silver,
                session_day=day,
                actor_id=ACTOR,
                code_revision=REVISION,
            )
    finally:
        silver.close()
        bronze.close()



def test_rbi_reference_pipeline_propagates_unified_owner_mode(tmp_path, monkeypatch):
    conn = _bronze(tmp_path)
    pipeline.initialize_rbi_reference_silver(conn, owner_managed=True)
    try:
        day = date(2026, 11, 30)
        start, end = pipeline.rbi_reference_request_window(day)
        expected_key = pipeline.rbi_reference_batch_key(from_dt=start, to_dt=end)
        monkeypatch.setattr(
            pipeline,
            "ingest_reference_data",
            lambda _registry, _conn, **_kwargs: {
                "batch_key": expected_key,
                "manifest_sha256": "9" * 64,
                "record_count": 1,
            },
        )
        normalize_calls = []

        def normalize(*_args, **kwargs):
            normalize_calls.append(kwargs)
            return _normalization_result()

        monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)
        result = pipeline.acquire_and_normalize_rbi_reference(
            conn,
            conn,
            session_day=day,
            actor_id=ACTOR,
            code_revision=REVISION,
            owner_managed=True,
        )
        assert result["status"] == "NORMALIZED"
        assert len(normalize_calls) == 1
        assert normalize_calls[0]["owner_managed"] is True
    finally:
        conn.close()


def test_prior_committed_bronze_batch_is_recovered_before_new_daily_scope(
    tmp_path, monkeypatch
):
    bronze = _bronze(tmp_path)
    silver = _silver(tmp_path)
    try:
        old_day = date(2026, 11, 29)
        old_start, old_end = pipeline.rbi_reference_request_window(old_day)
        old_key = pipeline.rbi_reference_batch_key(from_dt=old_start, to_dt=old_end)
        batches = BronzeEventStore(bronze).object_name("ingest_batches")
        variants = BronzeEventStore(bronze).object_name("event_variants")
        manifest_sha = "8" * 64
        bronze.execute(
            f"INSERT INTO {batches} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [old_key, "1" * 64, manifest_sha, 1, 1, 0, 0, 1, "bronze-job", datetime.now(UTC)],
        )
        bronze.execute(
            f"INSERT INTO {variants} "
            "(capture_event_id,envelope_hash,source,capture_session_id,source_record_id,"
            "received_at,recorded_at,exchange_ts,payload,payload_hash,payload_format,"
            "origin_kind,envelope_json,first_batch_key,first_job_id) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "event-id",
                "2" * 64,
                f"reference_data:{pipeline.PROVIDER_ID}",
                old_key,
                "rbi-release-prior",
                datetime.now(UTC),
                datetime.now(UTC),
                datetime.now(UTC),
                b"{}",
                "3" * 64,
                "provider-reference-payload@1",
                "reference_import",
                "{}",
                old_key,
                "bronze-job",
            ],
        )
        monkeypatch.setattr(
            pipeline,
            "read_reference_data_batch",
            lambda *args, **kwargs: {
                "provider_id": pipeline.PROVIDER_ID,
                "dataset": pipeline.DATASET,
                "subject": pipeline.SUBJECT,
                "records": ({"source_record_id": "rbi-release-prior"},),
            },
        )
        normalized = []

        def normalize(*args, **kwargs):
            normalized.append(kwargs["batch_key"])
            return _normalization_result()

        monkeypatch.setattr(pipeline, "normalize_reference_data_batch", normalize)

        recovered = pipeline._recover_unassessed_rbi_batches(
            bronze,
            silver,
            actor_id=ACTOR,
            code_revision=REVISION,
            exclude_batch_key="0" * 64,
        )

        assert normalized == [old_key]
        assert recovered == [
            {
                "batch_key": old_key,
                "manifest_sha256": manifest_sha,
                "silver_revision_id": "b" * 64,
                "record_count": 1,
                "decision_eligibility_asserted": False,
            }
        ]
    finally:
        silver.close()
        bronze.close()

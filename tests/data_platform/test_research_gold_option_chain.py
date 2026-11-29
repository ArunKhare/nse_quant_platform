"""Tests for immutable Research Gold historical option-chain artifacts."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import duckdb
import pytest

from nse_quant.data_platform.research_gold_iv_surface import build_research_gold_iv_surface_frame
from nse_quant.data_platform.research_gold_option_chain import (
    ResearchGoldRejected,
    initialize_research_gold,
    replay_research_gold_option_chain,
    retrieve_research_gold_option_chain,
)
from nse_quant.data_platform.research_gold_option_chain import (
    build_research_gold_option_chain as _build_research_gold_option_chain,
)


def _stores(tmp_path):
    silver_path = tmp_path / "silver.duckdb"
    gold_path = tmp_path / "gold.duckdb"
    silver = duckdb.connect(str(silver_path))
    gold = duckdb.connect(str(gold_path))
    silver.execute("CREATE SCHEMA silver")
    silver.execute(
        """
        CREATE TABLE silver.silver.option_stream_revisions (
            revision_id VARCHAR PRIMARY KEY,
            bronze_snapshot_id VARCHAR NOT NULL,
            bronze_capture_event_id VARCHAR NOT NULL,
            bronze_envelope_hash VARCHAR NOT NULL,
            bronze_recording_fingerprint VARCHAR NOT NULL,
            bronze_source_label VARCHAR NOT NULL,
            context_sha256 VARCHAR NOT NULL,
            observation_count BIGINT NOT NULL,
            quarantined_count BIGINT NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    silver.execute(
        """
        CREATE TABLE silver.silver.option_stream_observations (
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
            recorded_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    initialize_research_gold(gold)
    return silver, gold


def _readonly_silver(silver, tmp_path):
    silver.close()
    return duckdb.connect(str(tmp_path / "silver.duckdb"), read_only=True)


def _readonly_gold(gold, tmp_path):
    gold.close()
    return duckdb.connect(str(tmp_path / "gold.duckdb"), read_only=True)


def build_research_gold_option_chain(silver, gold, **kwargs):
    return _build_research_gold_option_chain(
        silver,
        gold,
        actor_id="research-gold-tests",
        code_revision="a" * 40,
        **kwargs,
    )


def _insert_revision(silver, revision="a" * 64, *, recorded_at=None, ltp=120.5):
    recorded_at = recorded_at or datetime(2026, 1, 2, 10, tzinfo=UTC)
    pins = ("b" * 64, "c" * 64, "d" * 64, "e" * 64, "historical_import")
    silver.execute(
        "INSERT INTO silver.silver.option_stream_revisions VALUES (?,?,?,?,?,?,?,?,?,?)",
        [revision, *pins, "f" * 64, 2, 1, recorded_at],
    )
    common = [
        revision,
        "b" * 64,
        "c" * 64,
        "d" * 64,
        "e" * 64,
        "historical_import",
        datetime(2026, 1, 2, 9, 30, tzinfo=UTC),
        "NIFTY",
        date(2026, 1, 8),
        22000.0,
        "CE",
        "NIFTY26JAN22000CE",
        12345,
        25,
        22010.0,
        ltp,
        120.0,
        121.0,
        1000,
        2500,
        0.18,
        0.52,
        0.01,
        0.12,
        -0.03,
        "VALID",
        None,
        recorded_at,
    ]
    valid = [revision, 0, *common[1:27], "VALID", None, recorded_at]
    quarantined = [revision, 1, *common[1:27], "QUARANTINED", "INVALID_OPTION_TYPE", recorded_at]
    silver.executemany(
        """
        INSERT INTO silver.silver.option_stream_observations (
            revision_id, source_ordinal, bronze_snapshot_id,
            bronze_capture_event_id, bronze_envelope_hash,
            bronze_recording_fingerprint, bronze_source_label, ts,
            underlying, expiry, strike, option_type, tradingsymbol,
            instrument_token, lot_size, spot, ltp, bid, ask, volume, oi,
            iv, delta, gamma, vega, theta, quote_status, payload_json,
            quality_status, quality_reason, recorded_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        [valid, quarantined],
    )


def test_build_retrieve_and_exact_replay(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    assert receipt["status"] == "PUBLISHED"
    assert receipt["decision_eligibility_asserted"] is False
    gold = _readonly_gold(gold, tmp_path)

    available_at = datetime.fromisoformat(receipt["available_at"])
    retrieved = retrieve_research_gold_option_chain(
        gold,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=available_at + timedelta(seconds=1),
    )
    artifact = retrieved["artifact"]
    assert artifact["version"] == "research_option_chain_observations@1"
    assert artifact["decision_eligibility_asserted"] is False
    assert len(artifact["observations"]) == 1
    assert artifact["observations"][0]["ltp"] == 120.5
    assert artifact["observations"][0]["iv"] == 0.18
    assert artifact["observations"][0]["delta"] == 0.52
    assert artifact["observations"][0]["expiry"] == "2026-01-08"
    assert artifact["observations"][0]["strike"] == 22000.0
    assert artifact["observations"][0]["option_type"] == "CE"
    assert artifact["observations"][0]["spot"] == 22010.0
    assert artifact["quality"] == {
        "valid_observation_count": 1,
        "quarantined_observation_count": 1,
        "quarantined_rows_included": False,
        "imputation_performed": False,
    }
    replayed = replay_research_gold_option_chain(
        silver,
        artifact=artifact,
        expected_sha256=receipt["artifact_sha256"],
    )
    assert replayed["status"] == "REPLAYED"
    assert replayed["artifact_sha256"] == receipt["artifact_sha256"]
    silver.close()
    gold.close()


def test_build_is_an_exact_idempotent_retry(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    args = {
        "underlying": "NIFTY",
        "start_date": date(2026, 1, 2),
        "end_date": date(2026, 1, 2),
    }
    first = build_research_gold_option_chain(silver, gold, **args)
    second = build_research_gold_option_chain(silver, gold, **args)
    assert first["status"] == "PUBLISHED"
    assert second["status"] == "EXACT_RETRY"
    assert first["artifact_sha256"] == second["artifact_sha256"]
    silver.close()
    gold.close()


def test_retrieval_fails_before_point_in_time_availability(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    gold = _readonly_gold(gold, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="NOT_AVAILABLE_AS_OF"):
        retrieve_research_gold_option_chain(
            gold,
            artifact_id=receipt["artifact_id"],
            expected_sha256=receipt["artifact_sha256"],
            as_of=datetime(2026, 1, 2, 9, tzinfo=UTC),
        )
    silver.close()
    gold.close()


def test_replay_uses_original_revision_pins_after_new_revision_arrives(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver, revision="a" * 64)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    gold = _readonly_gold(gold, tmp_path)
    artifact = retrieve_research_gold_option_chain(
        gold,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=datetime(2026, 1, 3, tzinfo=UTC),
    )["artifact"]
    silver.close()
    silver = duckdb.connect(str(tmp_path / "silver.duckdb"))
    _insert_revision(
        silver,
        revision="9" * 64,
        recorded_at=datetime(2026, 1, 3, 10, tzinfo=UTC),
        ltp=125.0,
    )
    silver = _readonly_silver(silver, tmp_path)
    replayed = replay_research_gold_option_chain(
        silver,
        artifact=artifact,
        expected_sha256=receipt["artifact_sha256"],
    )
    assert replayed["status"] == "REPLAYED"
    assert len(artifact["silver_revision_ids"]) == 1
    silver.close()
    gold.close()


def test_changed_source_revision_cannot_overwrite_immutable_artifact(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    args = {
        "underlying": "NIFTY",
        "start_date": date(2026, 1, 2),
        "end_date": date(2026, 1, 2),
    }
    silver = _readonly_silver(silver, tmp_path)
    build_research_gold_option_chain(silver, gold, **args)
    silver.close()
    silver = duckdb.connect(str(tmp_path / "silver.duckdb"))
    silver.execute(
        "UPDATE silver.silver.option_stream_observations SET ltp=999.0 WHERE revision_id=? AND quality_status='VALID'",
        ["a" * 64],
    )
    silver = _readonly_silver(silver, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="IMMUTABLE_CONFLICT"):
        build_research_gold_option_chain(silver, gold, **args)
    silver.close()
    gold.close()


def test_artifact_hash_tampering_is_rejected(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    gold.execute(
        "UPDATE gold.gold.research_option_chain_artifacts SET payload=? WHERE artifact_id=?",
        [json.dumps({"tampered": True}).encode(), receipt["artifact_id"]],
    )
    gold = _readonly_gold(gold, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="HASH_MISMATCH"):
        retrieve_research_gold_option_chain(
            gold,
            artifact_id=receipt["artifact_id"],
            expected_sha256=receipt["artifact_sha256"],
            as_of=datetime(2026, 1, 3, tzinfo=UTC),
        )
    silver.close()
    gold.close()


def test_research_gold_requires_distinct_file_backed_stores(tmp_path):
    shared = duckdb.connect(str(tmp_path / "shared.duckdb"))
    initialize_research_gold(shared)
    with pytest.raises(ResearchGoldRejected, match="STORE_SEPARATION_REQUIRED"):
        build_research_gold_option_chain(
            shared,
            shared,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 2),
        )
    shared.close()


def test_builder_rejects_writable_silver_connection(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    with pytest.raises(ResearchGoldRejected, match="SILVER_READ_ONLY_CONNECTION_REQUIRED"):
        build_research_gold_option_chain(
            silver,
            gold,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 2),
        )
    silver.close()
    gold.close()


def test_builder_rejects_observation_lineage_mismatch(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver.execute(
        "UPDATE silver.silver.option_stream_observations SET bronze_capture_event_id=? "
        "WHERE revision_id=? AND quality_status='VALID'",
        ["9" * 64, "a" * 64],
    )
    silver = _readonly_silver(silver, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="OBSERVATION_LINEAGE_MANIFEST_MISMATCH"):
        build_research_gold_option_chain(
            silver,
            gold,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 2),
        )
    silver.close()
    gold.close()


def test_builder_rejects_observation_recorded_after_silver_revision(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver.execute(
        "UPDATE silver.silver.option_stream_observations SET recorded_at=? "
        "WHERE revision_id=? AND quality_status='VALID'",
        [datetime(2026, 1, 2, 11, tzinfo=UTC), "a" * 64],
    )
    silver = _readonly_silver(silver, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="SILVER_REVISION_TIME_PRECEDES_OBSERVATIONS"):
        build_research_gold_option_chain(
            silver,
            gold,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 2),
        )
    silver.close()
    gold.close()


def test_retrieval_rejects_writable_gold_connection(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    with pytest.raises(ResearchGoldRejected, match="GOLD_READ_ONLY_CONNECTION_REQUIRED"):
        retrieve_research_gold_option_chain(
            gold,
            artifact_id=receipt["artifact_id"],
            expected_sha256=receipt["artifact_sha256"],
            as_of=datetime(2026, 1, 3, tzinfo=UTC),
        )
    silver.close()
    gold.close()


def test_retrieval_requires_successful_publication_audit(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    job_id = gold.execute(
        "SELECT job_id FROM gold.gold.research_option_chain_artifacts WHERE artifact_id=?",
        [receipt["artifact_id"]],
    ).fetchone()[0]
    gold.close()
    gold = duckdb.connect(str(tmp_path / "gold.duckdb"))
    gold.execute(
        "DELETE FROM medallion_audit.job_events WHERE job_id=?",
        [job_id],
    )
    gold = _readonly_gold(gold, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="RESEARCH_GOLD_PUBLICATION_AUDIT_INVALID"):
        retrieve_research_gold_option_chain(
            gold,
            artifact_id=receipt["artifact_id"],
            expected_sha256=receipt["artifact_sha256"],
            as_of=datetime(2026, 1, 3, tzinfo=UTC),
        )
    silver.close()
    gold.close()


def test_builder_reconciles_silver_revision_quality_counts(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver.execute(
        "UPDATE silver.silver.option_stream_revisions SET observation_count=3 WHERE revision_id=?",
        ["a" * 64],
    )
    silver = _readonly_silver(silver, tmp_path)
    with pytest.raises(ResearchGoldRejected, match="SILVER_REVISION_QUALITY_COUNTS_MISMATCH"):
        build_research_gold_option_chain(
            silver,
            gold,
            underlying="NIFTY",
            start_date=date(2026, 1, 2),
            end_date=date(2026, 1, 2),
        )
    silver.close()
    gold.close()


def test_exact_gold_retrieval_projects_into_iv_surface_frame(tmp_path):
    silver, gold = _stores(tmp_path)
    _insert_revision(silver)
    silver = _readonly_silver(silver, tmp_path)
    receipt = build_research_gold_option_chain(
        silver,
        gold,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )
    gold = _readonly_gold(gold, tmp_path)
    retrieved = retrieve_research_gold_option_chain(
        gold,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=datetime(2026, 1, 3, tzinfo=UTC),
    )

    frame = build_research_gold_iv_surface_frame(
        retrieved,
        underlying="NIFTY",
        start_date=date(2026, 1, 2),
        end_date=date(2026, 1, 2),
    )

    assert len(frame) == 1
    assert frame.iloc[0]["iv"] == 0.18
    assert frame.iloc[0]["delta"] == 0.52
    assert frame.iloc[0]["source_artifact_id"] == receipt["artifact_id"]
    assert frame.iloc[0]["source_artifact_sha256"] == receipt["artifact_sha256"]
    assert frame.iloc[0]["silver_revision_id"] == "a" * 64
    silver.close()
    gold.close()

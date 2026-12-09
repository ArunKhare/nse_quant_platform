from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.live_option_stream_bronze import (
    preserve_live_option_stream_snapshots,
)
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.option_stream_gold import (
    build_option_chain_features,
    initialize_option_chain_gold,
    register_option_chain_gold_contract,
)
from nse_quant.data_platform.option_stream_history_migration import (
    OptionStreamSnapshot,
    migrate_option_stream_snapshot,
)
from scripts.migration.build_option_stream_silver import (
    build_silver_snapshot,
    ensure_silver,
    live_bronze_snapshot_ids,
    read_bronze_payload,
)
from scripts.migration.migrate_option_stream_to_medallion import ensure_ledger, record_result

AT = datetime(2026, 1, 5, 10, 0, tzinfo=UTC)
REVISION = "b" * 40
EXPIRIES = (date(2026, 12, 3), date(2026, 12, 10))


def _settings(root: Path):
    return SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(
                enabled=True,
                root_path=root / "bronze",
                max_payload_bytes=262_144,
            ),
        )
    )


def _rows(expiry: date, token_offset: int = 0):
    tradingsymbol = f"NIFTY{expiry:%y%b}{expiry.day:02d}25000"
    base = {
        "ts": AT,
        "underlying": "NIFTY",
        "expiry": expiry,
        "strike": 25_000.0,
        "tradingsymbol": tradingsymbol,
        "lot_size": 75,
        "spot": 25_000.0,
        "bid": 99.0,
        "ask": 101.0,
        "volume": 100,
        "quote_status": "ready",
        "payload_json": "{}",
    }
    return [
        {
            **base,
            "option_type": "CE",
            "instrument_token": 101 + token_offset,
            "tradingsymbol": tradingsymbol + "CE",
            "ltp": 100.0,
            "oi": 1_000,
            "iv": 0.20,
            "delta": 0.50,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
        },
        {
            **base,
            "option_type": "PE",
            "instrument_token": 102 + token_offset,
            "tradingsymbol": tradingsymbol + "PE",
            "ltp": 110.0,
            "oi": 2_000,
            "iv": 0.22,
            "delta": -0.50,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
        },
    ]


def test_live_option_stream_flows_bronze_to_expiry_scoped_silver_and_gold(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    groups = [
        (EXPIRIES[0], _rows(EXPIRIES[0])),
        (EXPIRIES[1], _rows(EXPIRIES[1], token_offset=100)),
    ]
    receipts = preserve_live_option_stream_snapshots(
        settings,
        underlying="NIFTY",
        snapshot_ts=AT,
        run_id="capture-live-001",
        snapshots=groups,
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    assert len(receipts) == 2
    assert {receipt["expiry"] for receipt in receipts} == {expiry.isoformat() for expiry in EXPIRIES}

    bronze_path = tmp_path / "bronze" / "option_stream" / "option_stream_bronze.duckdb"
    silver_path = tmp_path / "silver" / "option_stream_silver.duckdb"
    gold_path = tmp_path / "gold" / "option_stream_gold.duckdb"
    silver_path.parent.mkdir(parents=True)
    gold_path.parent.mkdir(parents=True)

    with duckdb.connect(str(bronze_path), read_only=True) as bronze:
        candidates = live_bronze_snapshot_ids(bronze)
        assert len(candidates) == 2
        payloads = [
            read_bronze_payload(
                bronze,
                source_label=receipt["source_label"],
                snapshot_id=receipt["snapshot_id"],
                capture_event_id=receipt["capture_event_id"],
                envelope_hash=receipt["envelope_hash"],
                expected_recording_fingerprint=receipt["recording_fingerprint"],
            )
            for receipt in receipts
        ]

    with duckdb.connect(str(silver_path)) as silver:
        ensure_silver(silver)
        silver_receipts = []
        for receipt, payload in zip(receipts, payloads, strict=True):
            silver_receipts.append(
                build_silver_snapshot(
                    None,
                    silver,
                    source_label=receipt["source_label"],
                    snapshot_id=receipt["snapshot_id"],
                    capture_event_id=receipt["capture_event_id"],
                    envelope_hash=receipt["envelope_hash"],
                    recording_fingerprint=receipt["recording_fingerprint"],
                    actor_id="option_stream_medallion",
                    code_revision=REVISION,
                    payload=payload,
                )
            )
        assert all(receipt["status"] == "BUILT" for receipt in silver_receipts)
        assert all(receipt["observation_count"] == 2 for receipt in silver_receipts)
        for receipt, expiry in zip(silver_receipts, EXPIRIES, strict=True):
            assert silver.execute(
                "SELECT DISTINCT expiry FROM silver.option_stream_observations WHERE revision_id=?",
                [receipt["revision_id"]],
            ).fetchall() == [(expiry,)]

        with duckdb.connect(str(gold_path)) as gold:
            initialize_option_chain_gold(gold)
            gold_receipt = build_option_chain_features(
                silver,
                gold,
                actor_id="option_stream_medallion",
                code_revision=REVISION,
                revision_ids=[receipt["revision_id"] for receipt in silver_receipts],
            )
            assert gold_receipt["built"] == 2
            features = gold.execute(
                "SELECT feature_context FROM gold.option_chain_feature_sets ORDER BY silver_revision_id"
            ).fetchall()
            assert len(features) == 2
            for (feature_context,) in features:
                assert b'"pcr":2.0' in feature_context
                assert b'"silver_audit_verified":true' in feature_context
                assert b'"decision_eligibility_asserted":false' in feature_context


def test_option_stream_silver_and_gold_run_inside_existing_medallion_owner(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    preserve_live_option_stream_snapshots(
        settings,
        underlying="NIFTY",
        snapshot_ts=AT,
        run_id="capture-owner-001",
        snapshots=[(EXPIRIES[0], _rows(EXPIRIES[0]))],
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    bronze_path = tmp_path / "bronze" / "option_stream" / "option_stream_bronze.duckdb"
    medallion_root = tmp_path / "medallion"
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
        option_stream_bronze_db=bronze_path,
    )

    # Build the legacy sidecar Silver/Gold result independently from the
    # exact same immutable Bronze observation before the unified owner runs.
    sidecar_silver_path = tmp_path / "legacy_option_stream_silver.duckdb"
    sidecar_gold_path = tmp_path / "legacy_option_stream_gold.duckdb"
    with duckdb.connect(str(bronze_path), read_only=True) as source_bronze:
        source_event = source_bronze.execute(
            """
            SELECT capture_event_id, envelope_hash, payload, first_batch_key
            FROM bronze.event_variants
            """
        ).fetchone()
        assert source_event is not None
        source_batch = source_bronze.execute(
            "SELECT batch_fingerprint FROM bronze.ingest_batches WHERE batch_key=?",
            [source_event[3]],
        ).fetchone()
        assert source_batch is not None
        source_document = json.loads(bytes(source_event[2]))
        source_label = source_document["source_label"]
        with duckdb.connect(str(sidecar_silver_path)) as sidecar_silver:
            ensure_silver(sidecar_silver)
            legacy_silver = build_silver_snapshot(
                source_bronze,
                sidecar_silver,
                source_label=source_label,
                snapshot_id=hashlib.sha256(bytes(source_event[2])).hexdigest(),
                capture_event_id=source_event[0],
                envelope_hash=source_event[1],
                recording_fingerprint=source_batch[0],
                actor_id="legacy-option-stream",
                code_revision=REVISION,
                payload=bytes(source_event[2]),
            )
    with (
        duckdb.connect(str(sidecar_silver_path), read_only=True) as sidecar_silver,
        duckdb.connect(str(sidecar_gold_path)) as sidecar_gold,
    ):
        initialize_option_chain_gold(sidecar_gold)
        register_option_chain_gold_contract(sidecar_gold)
        legacy_gold = build_option_chain_features(
            sidecar_silver,
            sidecar_gold,
            actor_id="legacy-option-stream",
            code_revision=REVISION,
            revision_ids=[legacy_silver["revision_id"]],
        )
        assert legacy_gold["built"] == 1

    outcomes = consumer.run_once()
    option_outcome = next(item for item in outcomes if item["status"] == "OPTION_STREAM_PROCESSED")
    assert option_outcome["bronze_migrated"] == 1
    assert option_outcome["silver_built"] == 1
    assert option_outcome["gold_built"] == 1

    with duckdb.connect(str(bronze_path), read_only=True) as source:
        source_event = source.execute(
            """
            SELECT capture_event_id, envelope_hash, payload, envelope_json,
                   first_job_id, recorded_at, first_batch_key
            FROM bronze.event_variants
            """
        ).fetchone()
        assert source_event is not None
        source_fingerprint_row = source.execute(
            "SELECT batch_fingerprint FROM bronze.ingest_batches WHERE batch_key=?",
            [source_event[6]],
        ).fetchone()
        assert source_fingerprint_row is not None
        source_fingerprint = source_fingerprint_row[0]

    with duckdb.connect(str(medallion_root / "medallion.duckdb"), read_only=True) as medallion_reader:
        unified_event = medallion_reader.execute(
            """
            SELECT capture_event_id, envelope_hash, payload, envelope_json, first_job_id, first_batch_key
            FROM bronze.event_variants
            """
        ).fetchone()
        assert unified_event is not None
        assert unified_event[:4] == source_event[:4]
        migration = medallion_reader.execute(
            """
            SELECT source_capture_event_id, source_envelope_hash,
                   source_batch_fingerprint, source_first_job_id,
                   source_recorded_at, source_ingest_sequence,
                   source_batch_committed_at, target_batch_fingerprint,
                   target_first_job_id, migration_job_id, status
            FROM medallion_audit.option_stream_bronze_migrations
            """
        ).fetchone()
        assert migration is not None
        assert migration[:2] == source_event[:2]
        assert migration[2] == source_fingerprint
        assert migration[3] == source_event[4]
        assert migration[4] == source_event[5]
        assert migration[5] is not None
        assert migration[6] is not None
        assert migration[7] == source_fingerprint
        assert migration[8] == unified_event[4]
        assert migration[9] is not None
        assert migration[10] == "MIGRATED"
        assert unified_event[5] != source_event[6]
        assert medallion_reader.execute(
            "SELECT count(*) FROM bronze.event_variants WHERE origin_kind='live_provider'"
        ).fetchone() == (1,)
        assert medallion_reader.execute("SELECT count(*) FROM silver.option_stream_revisions").fetchone() == (1,)
        assert medallion_reader.execute("SELECT count(*) FROM silver.option_stream_observations").fetchone() == (2,)
        unified_revision = medallion_reader.execute(
            """
            SELECT revision_id, bronze_snapshot_id, bronze_capture_event_id,
                   bronze_envelope_hash, bronze_recording_fingerprint,
                   bronze_source_label, context_sha256, observation_count,
                   quarantined_count
            FROM silver.option_stream_revisions
            """
        ).fetchone()
        with duckdb.connect(str(sidecar_silver_path), read_only=True) as legacy_silver_reader:
            legacy_revision = legacy_silver_reader.execute(
                """
                SELECT revision_id, bronze_snapshot_id, bronze_capture_event_id,
                       bronze_envelope_hash, bronze_recording_fingerprint,
                       bronze_source_label, context_sha256, observation_count,
                       quarantined_count
                FROM silver.option_stream_revisions
                """
            ).fetchone()
            unified_observations = medallion_reader.execute(
                """
                SELECT source_ordinal, bronze_snapshot_id, bronze_capture_event_id,
                       bronze_envelope_hash, bronze_recording_fingerprint,
                       bronze_source_label, ts, underlying, expiry, strike,
                       option_type, tradingsymbol, instrument_token, lot_size,
                       spot, ltp, bid, ask, volume, oi, iv, delta, gamma, vega,
                       theta, quote_status, payload_json, quality_status, quality_reason
                FROM silver.option_stream_observations ORDER BY source_ordinal
                """
            ).fetchall()
            legacy_observations = legacy_silver_reader.execute(
                """
                SELECT source_ordinal, bronze_snapshot_id, bronze_capture_event_id,
                       bronze_envelope_hash, bronze_recording_fingerprint,
                       bronze_source_label, ts, underlying, expiry, strike,
                       option_type, tradingsymbol, instrument_token, lot_size,
                       spot, ltp, bid, ask, volume, oi, iv, delta, gamma, vega,
                       theta, quote_status, payload_json, quality_status, quality_reason
                FROM silver.option_stream_observations ORDER BY source_ordinal
                """
            ).fetchall()
        assert unified_revision == legacy_revision
        assert unified_observations == legacy_observations
        unified_gold = medallion_reader.execute(
            """
            SELECT feature_revision_id, silver_revision_id,
                   feature_context, feature_context_sha256
            FROM gold.option_chain_feature_sets
            """
        ).fetchall()
        with duckdb.connect(str(sidecar_gold_path), read_only=True) as legacy_gold_reader:
            legacy_gold_rows = legacy_gold_reader.execute(
                """
                SELECT feature_revision_id, silver_revision_id,
                       feature_context, feature_context_sha256
                FROM gold.option_chain_feature_sets
                """
            ).fetchall()
            unified_features = medallion_reader.execute(
                """
                SELECT feature_revision_id, feature_ordinal, feature_record
                FROM gold.option_chain_feature_observations
                ORDER BY feature_revision_id, feature_ordinal
                """
            ).fetchall()
            legacy_features = legacy_gold_reader.execute(
                """
                SELECT feature_revision_id, feature_ordinal, feature_record
                FROM gold.option_chain_feature_observations
                ORDER BY feature_revision_id, feature_ordinal
                """
            ).fetchall()
        assert len(unified_gold) == len(legacy_gold_rows) == 1
        assert unified_gold[0][:2] == legacy_gold_rows[0][:2]

        def without_audit_job(raw):
            document = json.loads(bytes(raw))
            document.pop("silver_audit_job_id", None)
            return document

        assert without_audit_job(unified_gold[0][2]) == without_audit_job(legacy_gold_rows[0][2])
        assert len(unified_features) == len(legacy_features)
        assert [
            (row[0], row[1], without_audit_job(row[2])) for row in unified_features
        ] == [
            (row[0], row[1], without_audit_job(row[2])) for row in legacy_features
        ]
        feature = medallion_reader.execute("SELECT feature_context FROM gold.option_chain_feature_sets").fetchone()
        assert feature is not None
        assert b'"silver_audit_verified":true' in feature[0]
        assert b'"decision_eligibility_asserted":false' in feature[0]
        assert medallion_reader.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'normalize.option_stream_silver@2'"
        ).fetchone() == (1,)
        assert medallion_reader.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'build.option_chain_features@2'"
        ).fetchone() == (1,)

    # A restarted owner sees the durable Silver/Gold identities and performs no
    # duplicate feature build for the already completed Bronze revision.
    restarted = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
        option_stream_bronze_db=bronze_path,
    )
    assert not any(item["status"] == "OPTION_STREAM_PROCESSED" for item in restarted.run_once())

    from scripts.migration.reconcile_option_stream_analytics import (
        reconcile_option_stream_analytics,
    )

    parity = reconcile_option_stream_analytics(
        bronze_path,
        sidecar_silver_path,
        sidecar_gold_path,
        medallion_root / "medallion.duckdb",
    )
    assert parity["status"] == "PASS", parity
    assert parity["source_silver_revision_count"] == 1
    assert not parity["silver_replay_mismatches"]
    assert not parity["gold_replay_mismatches"]
    assert parity["decision_eligibility_asserted"] is False


def test_option_stream_bronze_migration_respects_owner_batch_bound_and_resumes(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    preserve_live_option_stream_snapshots(
        settings,
        underlying="NIFTY",
        snapshot_ts=AT,
        run_id="capture-owner-bounded-001",
        snapshots=[
            (EXPIRIES[0], _rows(EXPIRIES[0])),
            (EXPIRIES[1], _rows(EXPIRIES[1], token_offset=100)),
        ],
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    bronze_path = tmp_path / "bronze" / "option_stream" / "option_stream_bronze.duckdb"
    medallion_root = tmp_path / "medallion"
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
        option_stream_bronze_db=bronze_path,
    )

    first = consumer.process_live_option_stream_bronze(
        bronze_path=bronze_path,
        max_silver_batch=1,
    )
    assert first["bronze_migrated"] == 1
    assert first["silver_built"] == 1
    assert first["gold_built"] == 1
    assert first["silver_batch"] == 1

    second = consumer.process_live_option_stream_bronze(
        bronze_path=bronze_path,
        max_silver_batch=1,
    )
    assert second["bronze_migrated"] == 1
    assert second["silver_built"] == 1
    assert second["gold_built"] == 1
    assert second["silver_batch"] == 1

    with duckdb.connect(str(medallion_root / "medallion.duckdb"), read_only=True) as owner:
        assert owner.execute(
            "SELECT count(*) FROM bronze.event_variants WHERE source='kite_live_option_stream'"
        ).fetchone() == (2,)
        assert owner.execute("SELECT count(*) FROM medallion_audit.option_stream_bronze_migrations").fetchone() == (2,)
        assert owner.execute("SELECT count(*) FROM silver.option_stream_revisions").fetchone() == (2,)
        assert owner.execute("SELECT count(*) FROM gold.option_chain_feature_sets").fetchone() == (2,)


def test_historical_option_stream_bronze_migrates_under_owner_and_replays(tmp_path: Path) -> None:
    historical_path = tmp_path / "historical_option_stream_bronze.duckdb"
    snapshot = OptionStreamSnapshot(
        underlying="NIFTY",
        trading_date=AT.date(),
        snapshot_ts=AT,
        rows=tuple(_rows(EXPIRIES[0])),
    )
    with duckdb.connect(str(historical_path)) as historical:
        BronzeEventStore(historical).initialize()
        AuditLedger(historical).initialize()
        ensure_ledger(historical)
        source_receipt = migrate_option_stream_snapshot(
            historical,
            snapshot,
            actor_id="historical_migration",
            code_revision=REVISION,
        )
        record_result(historical, snapshot, status="SUCCEEDED", result=source_receipt)
        source_clock = historical.execute(
            """
            SELECT e.recorded_at, e.ingest_sequence, b.committed_at
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            WHERE e.capture_event_id=? AND e.envelope_hash=?
            """,
            [source_receipt["capture_event_id"], source_receipt["envelope_hash"]],
        ).fetchone()
        assert source_clock is not None

    medallion_root = tmp_path / "medallion-historical"
    journal_root = tmp_path / "journals-historical"
    journal_root.mkdir()
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=medallion_root / "medallion.duckdb",
        manifest_root=medallion_root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
    )

    first = consumer.process_historical_option_stream_bronze(
        bronze_path=historical_path,
        underlying="NIFTY",
        start_date=AT.date(),
        end_date=AT.date(),
        max_silver_batch=1,
    )
    assert first["bronze_candidates"] == 1
    assert first["bronze_migrated"] == 1
    assert first["silver_built"] == 1
    assert first["gold_built"] == 1

    with duckdb.connect(str(medallion_root / "medallion.duckdb"), read_only=True) as owner:
        migrated = owner.execute(
            """
            SELECT e.capture_event_id, e.envelope_hash, e.payload, e.origin_kind,
                   b.batch_fingerprint
            FROM bronze.event_variants e
            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
            """
        ).fetchone()
        assert migrated is not None
        assert migrated[:3] == (
            source_receipt["capture_event_id"],
            source_receipt["envelope_hash"],
            snapshot.canonical_document(),
        )
        assert migrated[3] == "historical_import"
        assert migrated[4] == source_receipt["recording_fingerprint"]
        migration = owner.execute(
            """
            SELECT source_capture_event_id, source_envelope_hash,
                   source_batch_fingerprint, source_recorded_at,
                   source_ingest_sequence, source_batch_committed_at,
                   target_batch_fingerprint, status
            FROM medallion_audit.option_stream_historical_bronze_migrations
            """
        ).fetchone()
        assert migration == (
            source_receipt["capture_event_id"],
            source_receipt["envelope_hash"],
            source_receipt["recording_fingerprint"],
            source_clock[0],
            source_clock[1],
            source_clock[2],
            source_receipt["recording_fingerprint"],
            "MIGRATED",
        )
        assert owner.execute("SELECT count(*) FROM silver.option_stream_revisions").fetchone() == (1,)
        assert owner.execute("SELECT count(*) FROM gold.option_chain_feature_sets").fetchone() == (1,)
        feature = owner.execute("SELECT feature_context FROM gold.option_chain_feature_sets").fetchone()
        assert feature is not None
        assert b'"decision_eligibility_asserted":false' in feature[0]

    replay = consumer.process_historical_option_stream_bronze(
        bronze_path=historical_path,
        underlying="NIFTY",
        start_date=AT.date(),
        end_date=AT.date(),
        max_silver_batch=1,
    )
    assert replay["bronze_candidates"] == 1
    assert replay["bronze_migrated"] == 0
    assert replay["bronze_skipped"] == 1
    assert replay["silver_built"] == 0
    assert replay["gold_built"] == 0

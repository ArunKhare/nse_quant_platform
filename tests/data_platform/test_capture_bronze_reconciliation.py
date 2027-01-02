"""Read-only journal-to-Bronze reconciliation integration tests."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.bronze_import import parse_events
from nse_quant.data_platform.capture_bronze_reconciliation import reconcile_capture_session
from nse_quant.data_platform.medallion_market_silver import normalize_kite_session
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, verify_sealed_session


def _capture_session(
    root: Path,
    *,
    capture_source: str = "kite_websocket",
    origin_kind: str = "live_provider",
    with_instrument_manifest: bool = False,
    with_derivative_instruments: bool = False,
    capture_audit_state: JobState = JobState.SUCCEEDED,
) -> tuple[Path, str, Path]:
    session_id = f"session-reconcile-{capture_source}"
    source = root / "journals" / session_id
    journal = RawFrameJournal(
        source, session_id, source=capture_source, origin_kind=origin_kind
    )
    if with_derivative_instruments:
        instrument_manifest = {
            256265: "NSE:NIFTY:SPOT:256265",
            888001: "NFO:NIFTY:FUT:2026-12-31:888001",
            888002: "NFO:NIFTY:OPT:2026-12-31:25000:CE:888002",
        }
        journal.set_instrument_manifest(instrument_manifest)
    elif with_instrument_manifest:
        journal.set_instrument_manifest(
            {
                256265: "NSE:NIFTY:SPOT:256265",
                999999: "NSE:RELIANCE:SPOT:999999",
            }
        )
    audit_conn = duckdb.connect(str(source / "audit.duckdb"))
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        capture_job = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref="capture-session:" + session_id,
            code_revision="test-revision",
            config_hash="a" * 64,
        )
        ledger.transition(capture_job, JobState.RUNNING)
        received_at = datetime(2026, 12, 14, 3, 45, tzinfo=UTC)
        if capture_source == "kite_rest_historical":
            candle = {
                "symbol": "NIFTY",
                "instrument_token": 256265,
                "interval": "1m",
                "date": received_at.isoformat(),
                "open": 25000.0,
                "high": 25010.0,
                "low": 24990.0,
                "close": 25005.0,
                "volume": 1000,
            }
            journal.append(
                json.dumps(candle, sort_keys=True, separators=(",", ":")).encode(),
                received_at=received_at,
                payload_format="kite_historical_candle_json@1",
                exchange_ts=received_at,
                instrument_ref="NSE:NIFTY:256265:1m",
            )
        elif with_derivative_instruments:
            for token, instrument_ref, price in (
                (256265, "NSE:NIFTY:SPOT:256265", 25000.0),
                (888001, "NFO:NIFTY:FUT:2026-12-31:888001", 25010.0),
                (888002, "NFO:NIFTY:OPT:2026-12-31:25000:CE:888002", 125.0),
            ):
                journal.append(
                    json.dumps(
                        {"instrument_token": token, "last_price": price},
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode(),
                    received_at=received_at,
                    payload_format="kite_decoded_tick_json@1",
                    instrument_ref=instrument_ref,
                )
        else:
            journal.append(
                json.dumps({"instrument_token": 256265, "last_price": 25000.0}).encode(),
                received_at=received_at,
                payload_format="kite_decoded_tick_json@1",
                instrument_ref=(
                    "NSE:NIFTY:SPOT:256265" if with_instrument_manifest else "256265"
                ),
            )
        journal.close(clean=True, audit_job_id=capture_job)
        if capture_audit_state == JobState.SUCCEEDED:
            ledger.transition(capture_job, JobState.SUCCEEDED)
        else:
            ledger.transition(capture_job, capture_audit_state, reason_code="TEST_FAILURE")
    finally:
        audit_conn.close()
    return source, session_id, root / "manifests" / "capture_ingestion"


def _bronze_db(
    root: Path,
    *,
    source: Path,
    session_id: str,
    manifest_root: Path,
) -> Path:
    db_path = root / "medallion.duckdb"
    conn = duckdb.connect(str(db_path))
    try:
        store = BronzeEventStore(conn)
        store.initialize()
        ledger = AuditLedger(conn)
        ledger.initialize()
        segments = verify_sealed_session(source)
        segment = segments[0]
        raw = segment.path.read_bytes()
        events = parse_events(raw)
        segment_plan = {
            "session_id": session_id,
            "segment": segment.path.name,
            "sha256": segment.sha256,
        }
        scope_bytes = json.dumps(segment_plan, sort_keys=True, separators=(",", ":")).encode()
        segment_job = ledger.plan_job(
            command_name="medallion.ingest_kite_segment@1",
            actor_id="medallion_store_owner",
            scope_ref="sha256:" + hashlib.sha256(scope_bytes).hexdigest(),
            code_revision="test-revision",
            config_hash="b" * 64,
        )
        with ledger.execution(segment_job):
            store.append_batch(
                events,
                batch_key=f"kite:{session_id}:{segment.path.name}:{segment.sha256}",
                input_artifact=raw,
                job_id=segment_job,
            )

        session_job = ledger.plan_job(
            command_name="medallion.ingest_kite_session@1",
            actor_id="medallion_store_owner",
            scope_ref="sha256:" + ("c" * 64),
            code_revision="test-revision",
            config_hash="d" * 64,
        )
        with ledger.execution(session_job):
            pass
        if (source / "instrument_manifest.json").is_file():
            normalize_kite_session(
                conn,
                capture_session_id=session_id,
                parent_job_id=session_job,
                actor_id="medallion_store_owner",
                code_revision="test-revision",
            )
        conn.execute(
            """
            CREATE TABLE medallion_audit.capture_session_receipts (
                capture_session_id VARCHAR PRIMARY KEY,
                ingestion_job_id VARCHAR NOT NULL,
                manifest_sha256 VARCHAR NOT NULL,
                segment_count BIGINT NOT NULL,
                record_count BIGINT NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL
            )
            """
        )
        manifest_bytes = json.dumps(
            {
                "command": "medallion.ingest_kite_session@1",
                "session_id": session_id,
                "segments": [
                    {"file": segment.path.name, "sha256": segment.sha256, "records": segment.records}
                ],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
        conn.execute(
            "INSERT INTO medallion_audit.capture_session_receipts VALUES (?, ?, ?, ?, ?, ?)",
            [session_id, session_job, manifest_sha256, 1, segment.records, datetime.now(UTC)],
        )
    finally:
        conn.close()
    manifest_root.mkdir(parents=True, exist_ok=True)
    (manifest_root / f"{manifest_sha256}.json").write_bytes(manifest_bytes)
    for ack in sorted(source.glob("ack-*.json")):
        raw = ack.read_bytes()
        (manifest_root / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    return db_path


def test_reconciles_clean_journal_to_exact_bronze_segment_receipt(tmp_path):
    source, session_id, manifest_root = _capture_session(tmp_path)
    db_path = _bronze_db(
        tmp_path,
        source=source,
        session_id=session_id,
        manifest_root=manifest_root,
    )
    before_source = {
        item.name: hashlib.sha256(item.read_bytes()).hexdigest()
        for item in source.iterdir()
        if item.is_file()
    }
    before_db = db_path.stat().st_size

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    after_source = {
        item.name: hashlib.sha256(item.read_bytes()).hexdigest()
        for item in source.iterdir()
        if item.is_file()
    }
    assert result["status"] == "PASS"
    assert result["sealed_record_count"] == 1
    assert result["bronze_row_count"] == 1
    assert result["segments"][0]["exact_retries"] == 0
    assert after_source == before_source
    assert db_path.stat().st_size == before_db


def test_reconciliation_reports_missing_session_receipt(tmp_path):
    source, session_id, manifest_root = _capture_session(tmp_path)
    db_path = tmp_path / "empty-medallion.duckdb"
    conn = duckdb.connect(str(db_path))
    try:
        BronzeEventStore(conn).initialize()
        ledger = AuditLedger(conn)
        ledger.initialize()
        conn.execute(
            """
            CREATE TABLE medallion_audit.capture_session_receipts (
                capture_session_id VARCHAR PRIMARY KEY,
                ingestion_job_id VARCHAR NOT NULL,
                manifest_sha256 VARCHAR NOT NULL,
                segment_count BIGINT NOT NULL,
                record_count BIGINT NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL
            )
            """
        )
    finally:
        conn.close()

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    assert result["status"] == "SESSION_RECEIPT_MISSING_OR_DUPLICATE"


def test_reconciles_historical_candle_journal_to_exact_bronze_receipt(tmp_path):
    source, session_id, manifest_root = _capture_session(
        tmp_path,
        capture_source="kite_rest_historical",
        origin_kind="historical_import",
    )
    db_path = _bronze_db(
        tmp_path,
        source=source,
        session_id=session_id,
        manifest_root=manifest_root,
    )

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    assert result["status"] == "PASS"
    assert result["sealed_record_count"] == 1
    assert result["bronze_row_count"] == 1
    assert result["decision_eligibility_asserted"] is False
    assert result["trading_authority"] is False



def test_reconciles_manifest_inventory_through_silver_and_reports_quiet_instruments(tmp_path):
    source, session_id, manifest_root = _capture_session(
        tmp_path,
        with_instrument_manifest=True,
    )
    db_path = _bronze_db(
        tmp_path,
        source=source,
        session_id=session_id,
        manifest_root=manifest_root,
    )

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    assert result["status"] == "PASS"
    coverage = result["instrument_coverage"]
    assert coverage["status"] == "PASS"
    assert coverage["subscribed_instrument_count"] == 2
    assert coverage["journal_tick_count"] == 1
    assert coverage["bronze_tick_count"] == 1
    assert coverage["silver_tick_count"] == 1
    assert coverage["zero_observation_count"] == 1
    assert coverage["instruments"]["256265"]["observation_status"] == "OBSERVED"
    quiet = coverage["instruments"]["999999"]
    assert quiet["observation_status"] == "ZERO_OBSERVATIONS"
    assert quiet["journal_observations"] == 0
    assert quiet["bronze_observations"] == 0
    assert quiet["silver_observations"] == 0
    assert quiet["interpretation"] == (
        "NO_OBSERVATION_IN_SESSION_INACTIVITY_OR_DELIVERY_GAP_UNRESOLVED"
    )
    assert coverage["delivery_completeness_asserted"] is False


def test_reconciles_spot_future_and_option_identity_through_bronze_and_silver(tmp_path):
    source, session_id, manifest_root = _capture_session(
        tmp_path,
        with_derivative_instruments=True,
    )
    db_path = _bronze_db(
        tmp_path,
        source=source,
        session_id=session_id,
        manifest_root=manifest_root,
    )

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    assert result["status"] == "PASS"
    coverage = result["instrument_coverage"]
    assert coverage["status"] == "PASS"
    assert coverage["subscribed_instrument_count"] == 3
    assert coverage["journal_tick_count"] == 3
    assert coverage["bronze_tick_count"] == 3
    assert coverage["silver_tick_count"] == 3
    assert coverage["zero_observation_count"] == 0
    expected_refs = {
        "256265": "NSE:NIFTY:SPOT:256265",
        "888001": "NFO:NIFTY:FUT:2026-12-31:888001",
        "888002": "NFO:NIFTY:OPT:2026-12-31:25000:CE:888002",
    }
    for token, instrument_ref in expected_refs.items():
        observed = coverage["instruments"][token]
        assert observed["instrument_ref"] == instrument_ref
        assert observed["observation_status"] == "OBSERVED"
        assert observed["journal_observations"] == 1
        assert observed["bronze_observations"] == 1
        assert observed["silver_observations"] == 1
    assert coverage["delivery_completeness_asserted"] is False


def test_manifest_reconciliation_fails_closed_when_silver_projection_is_missing(tmp_path):
    source, session_id, manifest_root = _capture_session(
        tmp_path,
        with_instrument_manifest=True,
    )
    db_path = _bronze_db(
        tmp_path,
        source=source,
        session_id=session_id,
        manifest_root=manifest_root,
    )
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute('DROP TABLE "silver"."market_observations"')
    finally:
        conn.close()

    result = reconcile_capture_session(
        session_dir=source,
        medallion_db=db_path,
        acknowledgement_manifest_root=manifest_root,
    )

    assert result["status"] == "INSTRUMENT_COVERAGE_RECONCILIATION_MISMATCH"
    assert result["instrument_coverage"]["status"] == "SILVER_MARKET_OBSERVATIONS_MISSING"



def test_interrupted_session_reconciliation_allows_terminal_capture_audit_states(tmp_path):
    for index, capture_state in enumerate((JobState.SUCCEEDED, JobState.FAILED)):
        case_root = tmp_path / str(index)
        case_root.mkdir()
        source, session_id, manifest_root = _capture_session(
            case_root,
            with_instrument_manifest=True,
            capture_audit_state=capture_state,
        )
        db_path = _bronze_db(
            case_root,
            source=source,
            session_id=session_id,
            manifest_root=manifest_root,
        )
        final_path = source / "session_final.json"
        final = json.loads(final_path.read_text(encoding="utf-8"))
        final["status"] = "INTERRUPTED"
        final_path.write_text(
            json.dumps(final, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )

        denied = reconcile_capture_session(
            session_dir=source,
            medallion_db=db_path,
            acknowledgement_manifest_root=manifest_root,
        )
        assert denied["status"] == "CAPTURE_NOT_CLEAN"

        accepted = reconcile_capture_session(
            session_dir=source,
            medallion_db=db_path,
            acknowledgement_manifest_root=manifest_root,
            allow_interrupted_recovery=True,
        )
        assert accepted["status"] == "PASS"
        assert accepted["capture_audit_state"] == capture_state.value

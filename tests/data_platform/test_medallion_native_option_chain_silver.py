from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.core.settings import Settings
from nse_quant.data_platform import medallion_native_option_chain_silver
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.data_platform.native_option_chain_snapshot import VERSION, make_snapshot
from nse_quant.research.medallion_research_readiness import _option_chain_coverage

AT = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
REVISION = "d" * 40


def _native_session(journal_root: Path, session_id: str) -> None:
    session_dir = journal_root / session_id
    journal = RawFrameJournal(session_dir, session_id)
    audit_conn = duckdb.connect(str(session_dir / "audit.duckdb"))
    try:
        ledger = AuditLedger(audit_conn)
        ledger.initialize()
        capture_job = ledger.plan_job(
            command_name="capture.kite_decoded_ticks@1",
            actor_id="kite_stream",
            scope_ref=session_id,
            code_revision=REVISION,
            config_hash="a" * 64,
        )
        ledger.transition(capture_job, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=capture_job)
        expiry = "2026-12-03"
        source_label = f"kite_live_option_chain:{session_id}:{AT.isoformat()}:{expiry}"
        payload = make_snapshot(
            source_label,
            {
                "ts": AT.isoformat(),
                "underlying": "NIFTY",
                "spot": 25_000.0,
                "expiry": expiry,
                "is_market_open": True,
                "quotes": [
                    {
                        "instrument": {
                            "tradingsymbol": "NIFTY26DEC25000CE",
                            "instrument_token": 101,
                            "underlying": "NIFTY",
                            "expiry": expiry,
                            "strike": 25_000.0,
                            "option_type": "CE",
                            "lot_size": 75,
                        },
                        "ltp": 100.0,
                        "bid": 99.0,
                        "ask": 101.0,
                        "volume": 1_200,
                        "oi": 4_000,
                        "exchange_ts": AT.isoformat(),
                        "trade_ts": None,
                        "received_at": AT.isoformat(),
                    },
                    {
                        "instrument": {
                            "tradingsymbol": "NIFTY26DEC25000PE",
                            "instrument_token": 102,
                            "underlying": "NIFTY",
                            "expiry": expiry,
                            "strike": 25_000.0,
                            "option_type": "PE",
                            "lot_size": 75,
                        },
                        "ltp": 110.0,
                        "bid": 109.0,
                        "ask": 111.0,
                        "volume": 1_400,
                        "oi": 5_000,
                        "exchange_ts": AT.isoformat(),
                        "trade_ts": None,
                        "received_at": AT.isoformat(),
                    }
                ],
            },
        )
        assert worker.submit_observation(
            payload,
            payload_format=VERSION,
            received_at=AT,
            exchange_ts=AT,
            instrument_ref=f"NIFTY:{expiry}",
        )
        assert worker.close(clean=True)
        ledger.transition(capture_job, JobState.SUCCEEDED)
    finally:
        audit_conn.close()


def _consumer(tmp_path: Path, journal_root: Path) -> MedallionCaptureConsumer:
    root = tmp_path / "medallion"
    return MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=root / "medallion.duckdb",
        manifest_root=root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
    )


def test_native_option_chain_silver_enforces_configured_revision_limit(monkeypatch) -> None:
    settings = Settings.model_validate(
        {"medallion": {"silver": {"max_revision_bytes": 8}}}
    )
    monkeypatch.setattr(
        medallion_native_option_chain_silver,
        "get_settings",
        lambda: settings,
    )
    with pytest.raises(ValueError, match="NATIVE_OPTION_SILVER_REVISION_SIZE_LIMIT"):
        medallion_native_option_chain_silver._validate_revision_payload(b"123456789")
    medallion_native_option_chain_silver._validate_revision_payload(b"12345678")


def test_native_option_chain_is_normalized_from_exact_unified_bronze(tmp_path: Path) -> None:
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    _native_session(journal_root, "native-session")

    outcomes = _consumer(tmp_path, journal_root).run_once()
    ingested = next(item for item in outcomes if item["status"] == "INGESTED")
    silver = ingested["native_option_chain_silver"]
    assert silver["status"] == "NORMALIZED"
    assert silver["source_snapshots"] == 1
    assert silver["source_observations"] == 2
    assert silver["inserted_observations"] == 2
    assert silver["inserted_snapshots"] == 1
    assert silver["publication_asserted"] is False
    assert silver["decision_eligibility_asserted"] is False

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        row = conn.execute(
            """
            SELECT underlying, expiry, snapshot_ts, source_label, spot,
                   is_market_open, tradingsymbol, instrument_token, strike,
                   option_type, lot_size, ltp,
                   bid, ask, volume, oi, capture_event_id, envelope_hash,
                   payload_hash, recording_fingerprint, publication_asserted,
                   decision_eligibility_asserted
            FROM silver.native_option_quotes
            WHERE option_type='CE'
            """
        ).fetchone()
        assert row is not None
        assert row[:16] == (
            "NIFTY",
            datetime(2026, 12, 3).date(),
            AT,
            f"kite_live_option_chain:native-session:{AT.isoformat()}:2026-12-03",
            25_000.0,
            True,
            "NIFTY26DEC25000CE",
            101,
            25_000.0,
            "CE",
            75,
            100.0,
            99.0,
            101.0,
            1_200,
            4_000,
        )
        assert all(isinstance(value, str) and len(value) == 64 for value in row[16:20])
        assert row[20:] == (False, False)
        snapshot_row = conn.execute(
            """
            SELECT source_payload, snapshot_ts, source_label,
                   publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_chain_snapshots
            WHERE capture_event_id=?
            """,
            [row[16]],
        ).fetchone()
        assert snapshot_row is not None
        assert hashlib.sha256(bytes(snapshot_row[0])).hexdigest() == row[18]
        assert snapshot_row[1:3] == (
            AT,
            f"kite_live_option_chain:native-session:{AT.isoformat()}:2026-12-03",
        )
        assert snapshot_row[3:] == (False, False)
        snapshot_identity = conn.execute(
            """
            SELECT source_observation_id, revision_id, recorded_at
            FROM silver.native_option_chain_snapshots
            WHERE capture_event_id=?
            """,
            [row[16]],
        ).fetchone()
        assert snapshot_identity is not None
        assert all(isinstance(value, str) and len(value) == 64 for value in snapshot_identity[:2])
        assert snapshot_identity[2] is not None
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.dataset_contracts "
            "WHERE dataset_name IN ('silver.native_option_chain_snapshots', "
            "'silver.native_option_quotes') AND contract_version='2'"
        ).fetchone() == (2,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.jobs "
            "WHERE command_name='medallion.normalize_native_option_chain@2'"
        ).fetchone() == (1,)

    # A fresh owner process recognizes the durable Silver session receipt and
    # skips the already-normalized session without emitting a new ingest outcome.
    replay = _consumer(tmp_path, journal_root).run_once()
    # The independent instrument-registry cycle can report a governed-calendar
    # block; this replay assertion is specifically about duplicate ingestion.
    assert not any(item.get("status") == "INGESTED" for item in replay)
    assert not any(item.get("family") == "native_option_chain_silver" for item in replay)
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT count(*) FROM silver.native_option_quotes").fetchone() == (2,)
        assert conn.execute("SELECT count(*) FROM silver.native_option_chain_snapshots").fetchone() == (1,)
        coverage = _option_chain_coverage(
            conn,
            underlying="NIFTY",
            sessions=NSETradingCalendar().sessions_between(
                datetime(2026, 11, 30).date(), datetime(2026, 11, 30).date()
            ),
            as_of=datetime.now(UTC),
        )
        assert coverage["snapshot_count"] == 1
        assert coverage["quote_count"] == 2
        assert coverage["verified_snapshot_count"] == 1
        assert coverage["verified_quote_count"] == 2
        assert coverage["all_observed_snapshots_replay_verified"] is True
        assert coverage["capture_completeness_asserted"] is False

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer

REVISION = "c" * 40
UNDERLYING = "NIFTY"
SESSION_ID = "NSE:2026-11-30"
FROZEN_AT = "2026-11-30T03:45:00+00:00"


def _consumer(root: Path) -> MedallionCaptureConsumer:
    journals = root / "bronze" / "journals"
    journals.mkdir(parents=True, exist_ok=True)
    medallion = root / "medallion"
    return MedallionCaptureConsumer(
        journal_root=journals,
        medallion_db=medallion / "medallion.duckdb",
        manifest_root=medallion / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
    )


def _freeze():
    derived_rate = math.log1p((5.8846 / 100.0) * (91 / 365)) / (91 / 365)
    rate = {
        "kind": "rate",
        "data": {
            "2026-12-31T04:30:00+00:00": {
                "annual_rate": derived_rate,
                "convention": "annual_continuously_compounded",
                "source": "RBI_91D_TBILL_PRIMARY_AUCTION:2026-2027/1561",
                "available_at": "2026-11-25T10:00:00+00:00",
            }
        },
    }
    rate_bytes = json.dumps(rate, sort_keys=True, separators=(",", ":")).encode()
    rate_sha = hashlib.sha256(rate_bytes).hexdigest()
    freeze_id = hashlib.sha256(
        f"rbi-91d-tbill-flat-proxy@1|{UNDERLYING}|{SESSION_ID}".encode()
    ).hexdigest()
    metadata = {
        "quality_status": "PROVISIONAL_RBI_91D_FLAT_PROXY",
        "rate_methodology_id": "rbi-91d-tbill-flat-proxy@1",
        "decision_eligibility_asserted": False,
        "session_id": SESSION_ID,
        "underlying": UNDERLYING,
        "session_frozen_at": FROZEN_AT,
        "session_freeze_id": freeze_id,
        "auction_date": "2026-11-25",
        "published_date": "2026-11-25",
        "first_seen_at": "2026-11-25T10:00:00+00:00",
        "received_at": "2026-11-25T10:00:03+00:00",
        "source_release_id": "2026-2027/1561",
        "source_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64039",
        "auction_notice_url": "https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64014",
        "auction_notice_release_id": "2026-2027/1536",
        "auction_notice_response_sha256": "a" * 64,
        "source_response_sha256": "b" * 64,
        "source_record_id": "rbi-91d-2026-2027-1561",
        "silver_revision_id": "d" * 64,
        "silver_context_sha256": "e" * 64,
        "source_ytm_percent": 5.8846,
        "source_tenor_days": 91,
        "day_count": "ACT/365",
        "tenor_years": 91 / 365,
        "conversion": "ln(1 + y * (91/365)) / (91/365)",
        "derived_continuous_rate": derived_rate,
        "max_age_calendar_days": 10,
        "rate_artifact_sha256": rate_sha,
    }
    return metadata, (rate_bytes, rate_sha)


def test_owner_uses_unified_reference_silver_database_path(tmp_path: Path):
    owner = _consumer(tmp_path)

    assert owner.reference_silver_db == (
        tmp_path / "medallion" / "medallion.duckdb"
    )
    assert owner.reference_silver_db == owner.medallion_db

    with pytest.raises(ValueError, match="REFERENCE_SILVER_MUST_SHARE_MEDALLION_OWNER_DATABASE"):
        MedallionCaptureConsumer(
            journal_root=owner.journal_root,
            medallion_db=owner.medallion_db,
            manifest_root=owner.manifest_root,
            reference_silver_db=tmp_path / "medallion" / "silver" / "reference_data.duckdb",
            actor="medallion_store_owner",
            code_revision=REVISION,
            poll_seconds=0.01,
        )


def test_owner_persists_freeze_once_and_recovers_it_after_restart(tmp_path: Path):
    metadata, rate = _freeze()
    first_owner = _consumer(tmp_path)
    first = first_owner.persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)

    assert first["exact_retry"] is False
    assert first["session_freeze_id"] == metadata["session_freeze_id"]

    restarted_owner = _consumer(tmp_path)
    replayed = restarted_owner.replay_rbi_session_rate_freeze(
        underlying=UNDERLYING,
        session_id=SESSION_ID,
    )
    second = restarted_owner.persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)

    assert second["exact_retry"] is True
    assert replayed["metadata"] == metadata
    assert replayed["rate"] == rate
    assert replayed["decision_eligibility_asserted"] is False

    with duckdb.connect(str(tmp_path / "medallion" / "medallion.duckdb"), read_only=True) as reader:
        assert reader.execute(
            "SELECT count(*) FROM silver.rbi_session_rate_freezes"
        ).fetchone() == (1,)
        assert reader.execute(
            "SELECT count(*) FROM medallion_audit.jobs WHERE command_name = 'persist.rbi_session_rate_freeze@1'"
        ).fetchone() == (1,)


def test_owner_rejects_different_source_for_already_frozen_session(tmp_path: Path):
    metadata, rate = _freeze()
    owner = _consumer(tmp_path)
    owner.persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)

    conflicting_metadata = dict(metadata, source_record_id="different-rbi-observation")
    with pytest.raises(ValueError, match="RBI_SESSION_FREEZE_SESSION_CONFLICT"):
        owner.persist_rbi_session_rate_freeze(metadata=conflicting_metadata, rate=rate)


def test_owner_replay_rejects_tampered_freeze_bytes(tmp_path: Path):
    metadata, rate = _freeze()
    owner = _consumer(tmp_path)
    owner.persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path)) as writer:
        writer.execute(
            "UPDATE silver.rbi_session_rate_freezes SET record_bytes = ? WHERE session_freeze_id = ?",
            [b"tampered", metadata["session_freeze_id"]],
        )

    with pytest.raises(ValueError, match="RBI_SESSION_FREEZE_RECORD_INTEGRITY_MISMATCH"):
        _consumer(tmp_path).replay_rbi_session_rate_freeze(
            underlying=UNDERLYING,
            session_id=SESSION_ID,
        )


def test_owner_replay_fails_closed_when_session_has_no_freeze(tmp_path: Path):
    with pytest.raises(ValueError, match="RBI_SESSION_FREEZE_MISSING_OR_CONFLICTED"):
        _consumer(tmp_path).replay_rbi_session_rate_freeze(
            underlying=UNDERLYING,
            session_id=SESSION_ID,
        )


def test_owner_freeze_rejects_decision_eligibility_assertion(tmp_path: Path):
    metadata, rate = _freeze()
    metadata["decision_eligibility_asserted"] = True
    with pytest.raises(ValueError, match="RBI_SESSION_FREEZE_ELIGIBILITY_MUST_REMAIN_FALSE"):
        _consumer(tmp_path).persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)


def test_owner_freeze_rejects_rate_not_reproducible_from_pinned_ytm(tmp_path: Path):
    metadata, rate = _freeze()
    metadata["derived_continuous_rate"] = 0.07
    with pytest.raises(ValueError, match="RBI_SESSION_FREEZE_METHODOLOGY_RESULT_MISMATCH"):
        _consumer(tmp_path).persist_rbi_session_rate_freeze(metadata=metadata, rate=rate)



def test_owner_initializes_reference_silver_in_unified_owner_database(tmp_path: Path):
    owner = _consumer(tmp_path)
    owner_connection, _store, _ledger = owner._open_store()
    try:
        silver = owner._open_reference_silver(owner_connection)
        assert silver is owner_connection
        tables = silver.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema='silver' ORDER BY table_name"
        ).fetchall()
    finally:
        owner_connection.close()

    assert ("reference_data_assessments",) in tables
    assert ("reference_data_records",) in tables
    assert owner.reference_silver_db.is_file()
    assert owner.reference_silver_db == owner.medallion_db

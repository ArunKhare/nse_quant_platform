from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.medallion_native_option_chain_bronze import latest_snapshot_cohort_pins_owner
from nse_quant.data_platform.native_option_chain_snapshot import make_snapshot

AT = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
REVISION = "e" * 40


def _consumer(tmp_path: Path) -> MedallionCaptureConsumer:
    root = tmp_path / "medallion"
    return MedallionCaptureConsumer(
        journal_root=tmp_path / "journals",
        medallion_db=root / "medallion.duckdb",
        manifest_root=root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision=REVISION,
        poll_seconds=0.01,
    )


def _handoff(tmp_path: Path) -> Path:
    root = tmp_path / "handoff"
    root.mkdir()
    source_label = f"kite_historical_option_chain:{AT.isoformat()}:NIFTY:2026-12-03"
    raw = make_snapshot(
        source_label,
        {
            "ts": AT.isoformat(),
            "underlying": "NIFTY",
            "spot": 25_000.0,
            "expiry": "2026-12-03",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25_000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 100.0,
                    "bid": 99.0,
                    "ask": 101.0,
                    "volume": 1200,
                    "oi": 4000,
                    "exchange_ts": AT.isoformat(),
                    "trade_ts": None,
                    "received_at": AT.isoformat(),
                },
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000PE",
                        "instrument_token": 102,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25_000.0,
                        "option_type": "PE",
                        "lot_size": 75,
                    },
                    "ltp": 110.0,
                    "bid": 109.0,
                    "ask": 111.0,
                    "volume": 1400,
                    "oi": 5000,
                    "exchange_ts": AT.isoformat(),
                    "trade_ts": None,
                    "received_at": AT.isoformat(),
                },
            ],
        },
    )
    digest = hashlib.sha256(raw).hexdigest()
    (root / f"{digest}.json").write_bytes(raw)
    manifest = {
        "format": "kite_native_iv30_option_chain_raw_artifact_handoff",
        "mode": "immutable_raw_payload_export",
        "source_database": "source.duckdb",
        "output_directory": str(root),
        "artifact_count": 1,
        "total_bytes": len(raw),
        "hash_algorithm": "SHA-256",
        "payload_handling": "exact original artifact_bytes; no parsing or reserialization",
        "source_database_modified": False,
        "destination_database_modified": False,
        "artifacts": [
            {
                "artifact_hash": digest,
                "relative_path": f"{digest}.json",
                "bytes": len(raw),
                "sha256": digest,
                "recorded_at": AT.isoformat(),
                "first_job_id": "source-first-job",
                "source_batch_key": "a" * 64,
                "source_input_file_hash": digest,
                "source_input_events": 1,
                "source_inserted_variants": 1,
                "source_exact_retries": 0,
                "source_conflict_variants": 0,
                "source_last_sequence": 728,
                "source_job_id": "source-batch-job",
                "source_batch_committed_at": AT.isoformat(),
            }
        ],
    }
    path = root / "handoff_manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return path


def test_historical_native_option_chain_handoff_is_owner_ingested_and_restartable(tmp_path: Path) -> None:
    manifest = _handoff(tmp_path)
    consumer = _consumer(tmp_path)

    first = consumer.import_native_option_chain_handoff(manifest)
    assert first["status"] == "PASS"
    assert first["manifest_artifact_count"] == 1
    assert first["bronze_inserted"] == 1
    assert first["silver_snapshots_inserted"] == 1
    assert first["silver_quotes_inserted"] == 2
    assert first["publication_asserted"] is False
    assert first["decision_eligibility_asserted"] is False

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute(
            "SELECT count(*) FROM bronze.event_variants WHERE origin_kind='historical_import'"
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM silver.native_option_chain_snapshots "
            "WHERE publication_asserted=FALSE AND decision_eligibility_asserted=FALSE"
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM silver.native_option_quotes "
            "WHERE publication_asserted=FALSE AND decision_eligibility_asserted=FALSE"
        ).fetchone() == (2,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.native_option_chain_handoff_provenance"
        ).fetchone() == (1,)
        assert latest_snapshot_cohort_pins_owner(
            conn, underlying="NIFTY", session_day=date(2026, 11, 30)
        ) is None

    second = consumer.import_native_option_chain_handoff(manifest)
    assert second["status"] == "PASS"
    assert second["bronze_inserted"] == 0
    assert second["bronze_exact_retries"] == 1
    assert second["silver_exact_retries"] == 1
    assert second["silver_snapshots_inserted"] == 0
    assert second["silver_quotes_inserted"] == 0

    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute(
            "SELECT count(*) FROM bronze.event_variants WHERE origin_kind='historical_import'"
        ).fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM silver.native_option_quotes").fetchone() == (2,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.native_option_chain_handoff_provenance"
        ).fetchone() == (1,)



def test_handoff_preflight_rejects_tampered_payload_before_bronze_write(tmp_path: Path) -> None:
    manifest = _handoff(tmp_path)
    document = json.loads(manifest.read_text(encoding="utf-8"))
    artifact_path = manifest.parent / document["artifacts"][0]["relative_path"]
    artifact_path.write_bytes(artifact_path.read_bytes() + b" ")

    consumer = _consumer(tmp_path)
    with pytest.raises(ValueError, match="NATIVE_HANDOFF_ARTIFACT_INTEGRITY_FAILED"):
        consumer.import_native_option_chain_handoff(manifest)

    db_path = tmp_path / "medallion" / "medallion.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (0,)

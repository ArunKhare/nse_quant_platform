from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform import bronze as bronze_module
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from scripts.migration.migrate_captured_rv_market_state_to_bronze import (
    prepare_import,
)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _snapshot(
    root: Path,
    snapshot_id: str,
    *,
    rv: float | None,
) -> bytes:
    snapshot_dir = root / "snapshots"
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    artifact_dir = root / "history"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    parquet = artifact_dir / "candles.parquet"
    parquet.write_bytes(b"immutable-parquet-placeholder")
    parquet_hash = _sha(parquet.read_bytes())
    manifest = {
        "datasets": {
            "spot_candles_1m": {
                "files": [
                    {
                        "path": "history/candles.parquet",
                        "sha256": parquet_hash,
                    }
                ]
            }
        }
    }
    manifest_raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    manifest_path = artifact_dir / f"{snapshot_id}.manifest.json"
    manifest_path.write_bytes(manifest_raw)
    document = {
        "snapshot_id": snapshot_id,
        "run_id": f"run-{snapshot_id}",
        "source_ts": "2026-12-09T10:00:00+05:30",
        "published_at": "2026-12-09T10:00:01+05:30",
        "decision_eligibility_asserted": False,
        "spot": {
            "latest_feature": {
                "symbol": "NIFTY",
                "rv_1m_30": rv,
                "ts": "2026-12-09T10:00:00+05:30",
                "refreshed_at": "2026-12-09T10:00:01+05:30",
            }
        },
        "option_features": {"feature_id": "NIFTY:ATM"},
        "history_manifest": {
            "manifest_path": "history/" + manifest_path.name,
            "sha256": _sha(manifest_raw),
        },
    }
    raw = json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
    (snapshot_dir / f"{snapshot_id}.json").write_bytes(raw)
    return raw


def test_prepare_import_requires_full_replay_coverage_and_preserves_absences(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    first_raw = _snapshot(root, "snapshot-1", rv=0.12)
    _snapshot(root, "snapshot-2", rv=None)
    replay = tmp_path / "replay.csv"
    recovery = tmp_path / "recovery.csv"
    _write_csv(
        replay,
        ["snapshot_id", "status", "captured_rv_1m_30"],
        [
            {
                "snapshot_id": "snapshot-1",
                "status": "MATCH",
                "captured_rv_1m_30": "0.12",
            },
            {
                "snapshot_id": "snapshot-2",
                "status": "NO_CAPTURED_RV",
                "captured_rv_1m_30": "",
            },
        ],
    )
    _write_csv(recovery, ["snapshot_id", "status"], [])

    events, artifact, summary = prepare_import(
        root=root,
        replay_audit=replay,
        recovery_audit=recovery,
    )

    assert len(events) == 2
    assert events[0].payload == first_raw
    assert events[0].origin_kind == "legacy_snapshot"
    assert events[0].source == "market_state_snapshot"
    assert summary["measurement_count"] == 1
    assert summary["absent_measurement_count"] == 1
    manifest = json.loads(artifact)
    assert manifest["source_files"][0]["measurement_status"] == "REPLAY_VERIFIED"
    assert manifest["source_files"][1]["measurement_status"] == "MISSING_CAPTURED_VALUE"
    assert manifest["decision_eligibility_asserted"] is False


def test_prepare_import_rejects_missing_recovery_parity(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    _snapshot(root, "snapshot-1", rv=0.12)
    replay = tmp_path / "replay.csv"
    recovery = tmp_path / "recovery.csv"
    _write_csv(
        replay,
        ["snapshot_id", "status", "captured_rv_1m_30"],
        [{"snapshot_id": "snapshot-1", "status": "INSUFFICIENT", "captured_rv_1m_30": "0.12"}],
    )
    _write_csv(recovery, ["snapshot_id", "status"], [])

    with pytest.raises(ValueError, match="RECOVERY_AUDIT_COVERAGE"):
        prepare_import(root=root, replay_audit=replay, recovery_audit=recovery)


def test_prepare_import_rejects_source_hash_drift(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    _snapshot(root, "snapshot-1", rv=0.12)
    (root / "history" / "candles.parquet").write_bytes(b"changed")
    replay = tmp_path / "replay.csv"
    recovery = tmp_path / "recovery.csv"
    _write_csv(
        replay,
        ["snapshot_id", "status", "captured_rv_1m_30"],
        [{"snapshot_id": "snapshot-1", "status": "MATCH", "captured_rv_1m_30": "0.12"}],
    )
    _write_csv(recovery, ["snapshot_id", "status"], [])

    with pytest.raises(ValueError, match="PARQUET_HASH_MISMATCH"):
        prepare_import(root=root, replay_audit=replay, recovery_audit=recovery)



def test_owner_import_populates_typed_bronze_receipts_and_is_idempotent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "market_state"
    _snapshot(root, "snapshot-1", rv=0.12)
    _snapshot(root, "snapshot-2", rv=None)
    replay = tmp_path / "replay.csv"
    recovery = tmp_path / "recovery.csv"
    _write_csv(
        replay,
        ["snapshot_id", "status", "captured_rv_1m_30"],
        [
            {"snapshot_id": "snapshot-1", "status": "MATCH", "captured_rv_1m_30": "0.12"},
            {"snapshot_id": "snapshot-2", "status": "NO_CAPTURED_RV", "captured_rv_1m_30": ""},
        ],
    )
    _write_csv(recovery, ["snapshot_id", "status"], [])
    events, artifact, summary = prepare_import(
        root=root,
        replay_audit=replay,
        recovery_audit=recovery,
    )

    owner_db = tmp_path / "medallion.duckdb"
    @contextmanager
    def no_owner_lock() -> Iterator[None]:
        yield

    def open_test_store() -> tuple[
        duckdb.DuckDBPyConnection, BronzeEventStore, AuditLedger
    ]:
        connection = duckdb.connect(str(owner_db))
        store = BronzeEventStore(connection)
        store.initialize()
        ledger = AuditLedger(connection)
        ledger.initialize()
        return connection, store, ledger

    monkeypatch.setattr(
        MedallionCaptureConsumer,
        "_owner_lock",
        lambda _self: no_owner_lock(),
    )
    monkeypatch.setattr(
        MedallionCaptureConsumer,
        "_open_store",
        lambda _self: open_test_store(),
    )
    consumer = object.__new__(MedallionCaptureConsumer)
    consumer.medallion_db = owner_db
    consumer.manifest_root = tmp_path / "manifests"
    consumer.actor = "captured-rv-test"
    consumer.code_revision = "0123456789abcdef0123456789abcdef01234567"

    # Historical snapshot import has its own 16 MiB per-event bound. Prove it
    # does not silently inherit the much smaller live-capture default.
    monkeypatch.setattr(bronze_module, "configured_bronze_max_payload_bytes", lambda: 1)
    assert max(len(event.payload) for event in events) > 1

    first = consumer.import_captured_rv_market_state_batch(
        events=events,
        input_artifact=artifact,
        batch_key=str(summary["batch_key"]),
        source_snapshot_count=2,
        captured_measurement_count=1,
        absent_measurement_count=1,
    )
    assert first["status"] == "PASS"
    assert first["decision_eligibility_asserted"] is False
    with duckdb.connect(str(owner_db), read_only=True) as verify:
        def scalar_count(query: str) -> int:
            row = verify.execute(query).fetchone()
            assert row is not None
            return int(row[0])

        assert scalar_count(
            "SELECT count(*) FROM bronze.event_variants "
            "WHERE source='market_state_snapshot'"
        ) == 2
        assert scalar_count(
            "SELECT count(*) FROM bronze.captured_rv_source_files"
        ) == 2
        assert scalar_count(
            "SELECT count(*) FROM bronze.captured_rv_measurements"
        ) == 2
        assert scalar_count(
            "SELECT count(*) FROM bronze.captured_rv_measurements "
            "WHERE measurement_status='REPLAY_VERIFIED' "
            "AND measurement_value=0.12"
        ) == 1
        assert scalar_count(
            "SELECT count(*) FROM bronze.captured_rv_measurements "
            "WHERE measurement_status='MISSING_CAPTURED_VALUE' "
            "AND measurement_value IS NULL "
            "AND decision_eligibility_asserted=FALSE"
        ) == 1

    second = consumer.import_captured_rv_market_state_batch(
        events=events,
        input_artifact=artifact,
        batch_key=str(summary["batch_key"]),
        source_snapshot_count=2,
        captured_measurement_count=1,
        absent_measurement_count=1,
    )
    assert second["status"] == "PASS"
    second_receipt = second["receipt"]
    assert isinstance(second_receipt, dict)
    assert second_receipt["already_committed"] is True
    with duckdb.connect(str(owner_db), read_only=True) as verify:
        source_count = verify.execute(
            "SELECT count(*) FROM bronze.captured_rv_source_files"
        ).fetchone()
        measurement_count = verify.execute(
            "SELECT count(*) FROM bronze.captured_rv_measurements"
        ).fetchone()
        assert source_count is not None and source_count[0] == 2
        assert measurement_count is not None and measurement_count[0] == 2


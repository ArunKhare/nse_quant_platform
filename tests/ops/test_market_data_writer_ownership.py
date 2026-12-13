"""Read-only OS lock and sidecar inventory tests."""

from __future__ import annotations

from pathlib import Path

from nse_quant.ops.market_data_writer_ownership import (
    inspect_market_data_writer_ownership,
    probe_process_lock,
)


def test_missing_lock_is_not_mistaken_for_an_active_owner(tmp_path):
    result = probe_process_lock(tmp_path / "missing.lock")

    assert result["status"] == "MISSING"


def test_unheld_persistent_lock_file_is_not_mistaken_for_an_active_owner(tmp_path):
    path = tmp_path / "owner.lock"
    path.write_bytes(b"0")

    result = probe_process_lock(path)

    assert result["status"] == "NOT_HELD"
    assert path.read_bytes() == b"0"


def test_ownership_report_finds_sidecar_database_without_calling_it_an_active_writer(tmp_path):
    data_root = tmp_path / "data"
    medallion_root = data_root / "medallion"
    medallion_root.mkdir(parents=True)
    (medallion_root / "medallion.duckdb").write_bytes(b"db")
    (medallion_root / "bronze").mkdir()
    sidecar = medallion_root / "bronze" / "legacy_capture.duckdb"
    sidecar.write_bytes(b"sidecar")
    journal = medallion_root / "bronze" / "journals" / "session-1"
    journal.mkdir(parents=True)
    (journal / "audit.duckdb").write_bytes(b"audit")

    report = inspect_market_data_writer_ownership(
        data_root=data_root,
        medallion_root=medallion_root,
    )

    assert report["status"] == "REVIEW_REQUIRED"
    assert report["unified_medallion_db_present"] is True
    assert report["unexpected_sidecar_databases"] == [str(sidecar)]
    assert "audit.duckdb" not in str(report["unexpected_sidecar_databases"])


def test_symlinked_lock_is_rejected(tmp_path):
    target = tmp_path / "target.lock"
    target.write_bytes(b"0")
    link = tmp_path / "linked.lock"
    link.symlink_to(target)

    assert probe_process_lock(link)["status"] == "UNSAFE_SYMLINK"

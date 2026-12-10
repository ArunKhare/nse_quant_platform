from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.migration.inventory_medallion_sources import DEFAULT_REQUIRED
from scripts.migration.migrate_native_iv30_sidecars_to_medallion import _load_and_validate_inventory


def _fixture(tmp_path: Path):
    stores = {
        "native_iv30_bronze": tmp_path / "bronze.duckdb",
        "native_iv30_silver": tmp_path / "owner.duckdb",
        "native_iv30_silver_sidecar": tmp_path / "silver-sidecar.duckdb",
        "black76_gold": tmp_path / "owner.duckdb",
    }
    for family, store_path in stores.items():
        store_path.write_bytes(family.encode())
    entries = []
    for family in DEFAULT_REQUIRED:
        candidate_path = stores.get(family)
        if candidate_path is None:
            entries.append({"family": family, "path": str(tmp_path / family),
                            "status": "NO_SOURCE_ROWS_CONFIRMED", "writer_lock_status": "NOT_APPLICABLE"})
        else:
            entries.append({"family": family, "path": str(candidate_path.resolve()), "status": "INSPECTED",
                            "file_sha256": hashlib.sha256(candidate_path.read_bytes()).hexdigest(),
                            "writer_lock_status": "NOT_HELD"})
    report = {
        "schema_version": "medallion-source-inventory@1",
        "required_families": list(DEFAULT_REQUIRED),
        "source_scope_complete": True,
        "missing_required_families": [],
        "unresolved_families": [],
        "missing_ownership_metadata_families": [],
        "databases_and_roots": entries,
        "migration_authorization": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    report_path = tmp_path / "inventory.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    return report_path, stores, report


def _validate(report_path, stores):
    return _load_and_validate_inventory(
        report_path,
        source_bronze=stores["native_iv30_bronze"],
        source_silver=stores["native_iv30_silver_sidecar"],
        owner_db=stores["black76_gold"],
    )


def _resign(report):
    report["report_sha256"] = hashlib.sha256(
        json.dumps({k: v for k, v in report.items() if k != "report_sha256"},
                   sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def test_preflight_accepts_complete_quiescent_inventory(tmp_path):
    report_path, stores, _ = _fixture(tmp_path)
    report = _validate(report_path, stores)
    assert report["source_scope_complete"] is True
    assert report["migration_authorization"] is False


@pytest.mark.parametrize("field", [
    "missing_required_families",
    "unresolved_families",
    "missing_ownership_metadata_families",
])
def test_preflight_rejects_open_inventory_items(tmp_path, field):
    report_path, stores, report = _fixture(tmp_path)
    report[field] = ["captured_rv"]
    _resign(report)
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(ValueError, match="NATIVE_IV30_SOURCE_INVENTORY_OPEN_ITEMS"):
        _validate(report_path, stores)


def test_preflight_rejects_incomplete_scope(tmp_path):
    report_path, stores, report = _fixture(tmp_path)
    report["source_scope_complete"] = False
    _resign(report)
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(ValueError, match="NATIVE_IV30_SOURCE_INVENTORY_INCOMPLETE"):
        _validate(report_path, stores)


def test_preflight_rejects_non_quiescent_writer(tmp_path):
    report_path, stores, report = _fixture(tmp_path)
    next(x for x in report["databases_and_roots"] if x["family"] == "native_iv30_silver")["writer_lock_status"] = "HELD"
    _resign(report)
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(ValueError, match="NATIVE_IV30_SOURCE_WRITER_NOT_QUIESCENT"):
        _validate(report_path, stores)


def test_preflight_rejects_stale_source_hash(tmp_path):
    report_path, stores, _ = _fixture(tmp_path)
    stores["native_iv30_bronze"].write_bytes(b"changed")
    with pytest.raises(ValueError, match="NATIVE_IV30_INVENTORY_FILE_HASH_MISMATCH"):
        _validate(report_path, stores)


def test_preflight_rejects_invalid_inventory_digest(tmp_path):
    report_path, stores, _ = _fixture(tmp_path)
    report_path.write_text('{"schema_version":"medallion-source-inventory@1"}', encoding="utf-8")
    with pytest.raises(ValueError, match="NATIVE_IV30_INVENTORY_HASH_MISMATCH"):
        _validate(report_path, stores)

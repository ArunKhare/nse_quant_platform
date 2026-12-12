from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.migration import reconcile_medallion_source_families as combined


def _paths(tmp_path: Path) -> tuple[Path, Path, Path]:
    paths = (
        tmp_path / "native-bronze.duckdb",
        tmp_path / "native-silver.duckdb",
        tmp_path / "medallion.duckdb",
    )
    for path in paths:
        path.write_bytes(b"isolated reconciliation fixture")
    return paths


def _args(paths: tuple[Path, Path, Path], output: Path) -> list[str]:
    return [
        "--native-iv30-source-bronze-db", str(paths[0]),
        "--native-iv30-source-silver-db", str(paths[1]),
        "--owner-db", str(paths[2]),
        "--output", str(output),
    ]


def test_native_iv30_reconciliation_writes_hashed_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    output = tmp_path / "reports" / "native-iv30-reconciliation.json"
    calls: list[tuple[Path, Path, Path]] = []

    def native(source_bronze: Path, source_silver: Path, owner: Path) -> dict[str, object]:
        calls.append((source_bronze, source_silver, owner))
        return {"status": "PASS", "source_surface_record_count": 2}

    monkeypatch.setattr(combined, "reconcile_native_iv30_sidecars", native)

    assert combined.main(_args(paths, output)) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    digest = report.pop("report_sha256")
    assert digest == hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert report["schema_version"] == "medallion-native-iv30-reconciliation@1"
    assert report["native_iv30"]["source_surface_record_count"] == 2
    assert report["owner_database_path"] == str(paths[2].resolve())
    assert report["owner_database_sha256"] == hashlib.sha256(paths[2].read_bytes()).hexdigest()
    assert report["owner_stable_during_reconciliation"] is True
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False
    assert calls == [(paths[0].resolve(), paths[1].resolve(), paths[2].resolve())]


def test_native_iv30_reconciliation_fails_on_native_failure_or_owner_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)

    def fail_native(*_args: Path) -> dict[str, str]:
        return {"status": "FAIL"}

    monkeypatch.setattr(combined, "reconcile_native_iv30_sidecars", fail_native)
    assert combined.main(_args(paths, tmp_path / "native-fail.json")) == 2

    def mutate_owner(*_args: Path) -> dict[str, str]:
        paths[2].write_bytes(b"owner changed during reconciliation")
        return {"status": "PASS"}

    monkeypatch.setattr(combined, "reconcile_native_iv30_sidecars", mutate_owner)
    assert combined.main(_args(paths, tmp_path / "owner-drift.json")) == 2
    report = json.loads((tmp_path / "owner-drift.json").read_text(encoding="utf-8"))
    assert report["owner_stable_during_reconciliation"] is False
    assert report["status"] == "FAIL"


def test_native_iv30_reconciliation_rejects_duplicate_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    duplicate_paths = (paths[0], paths[1], paths[0])
    called = False

    def should_not_run(*_args: Path) -> dict[str, str]:
        nonlocal called
        called = True
        return {"status": "PASS"}

    monkeypatch.setattr(combined, "reconcile_native_iv30_sidecars", should_not_run)
    with pytest.raises(SystemExit):
        combined.main(_args(duplicate_paths, tmp_path / "duplicate.json"))
    assert called is False

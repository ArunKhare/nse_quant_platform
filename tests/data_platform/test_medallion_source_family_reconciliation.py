from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.migration import reconcile_medallion_source_families as combined


def _paths(tmp_path: Path) -> list[Path]:
    paths = [
        tmp_path / "option-live-bronze.duckdb",
        tmp_path / "option-history-bronze.duckdb",
        tmp_path / "option-silver.duckdb",
        tmp_path / "option-gold.duckdb",
        tmp_path / "native-bronze.duckdb",
        tmp_path / "native-silver.duckdb",
        tmp_path / "medallion.duckdb",
    ]
    for path in paths:
        path.write_bytes(b"isolated reconciliation fixture")
    return paths


def _args(paths: list[Path], output: Path) -> list[str]:
    return [
        "--option-stream-source-bronze-db", str(paths[0]),
        "--option-stream-source-bronze-db", str(paths[1]),
        "--option-stream-source-silver-db", str(paths[2]),
        "--option-stream-source-gold-db", str(paths[3]),
        "--native-iv30-source-bronze-db", str(paths[4]),
        "--native-iv30-source-silver-db", str(paths[5]),
        "--owner-db", str(paths[6]),
        "--output", str(output),
    ]


def test_combined_reconciliation_requires_all_family_checks_and_hashes_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    output = tmp_path / "reports" / "source-family-reconciliation.json"
    calls: list[tuple[str, tuple[object, ...]]] = []

    def option_bronze(source_paths, owner_path):
        calls.append(("option_bronze", (source_paths, owner_path)))
        return {"status": "PASS", "matched_event_count": 10}

    def option_analytics(source_bronze, source_silver, source_gold, owner):
        calls.append(("option_analytics", (source_bronze, source_silver, source_gold, owner)))
        return {"status": "PASS", "matched_revision_count": 4}

    def native(source_bronze, source_silver, owner):
        calls.append(("native", (source_bronze, source_silver, owner)))
        return {"status": "PASS", "source_surface_record_count": 2}

    monkeypatch.setattr(combined.reconcile_option_stream_medallion, "reconcile", option_bronze)
    monkeypatch.setattr(combined, "reconcile_option_stream_analytics", option_analytics)
    monkeypatch.setattr(combined, "reconcile_native_iv30_sidecars", native)

    assert combined.main(_args(paths, output)) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    digest = report.pop("report_sha256")
    assert digest == hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert report["status"] == "PASS"
    assert report["option_stream_bronze"]["matched_event_count"] == 10
    assert report["option_stream_silver_gold"]["matched_revision_count"] == 4
    assert report["native_iv30"]["source_surface_record_count"] == 2
    assert report["owner_database_path"] == str(paths[6].resolve())
    assert report["owner_database_sha256"] == hashlib.sha256(paths[6].read_bytes()).hexdigest()
    assert report["owner_stable_during_reconciliation"] is True
    assert report["sidecar_retirement_authorized"] is False
    assert report["writer_cutover_authorized"] is False
    assert report["decision_eligibility_asserted"] is False
    assert len(calls) == 3
    assert calls[0][1][0] == [paths[0].resolve(), paths[1].resolve()]


def test_combined_reconciliation_fails_when_any_family_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    output = tmp_path / "reconciliation.json"
    monkeypatch.setattr(
        combined.reconcile_option_stream_medallion,
        "reconcile",
        lambda *_args: {"status": "PASS"},
    )
    monkeypatch.setattr(
        combined,
        "reconcile_option_stream_analytics",
        lambda *_args: {"status": "FAIL", "gold_mismatches": ["revision-1"]},
    )
    monkeypatch.setattr(
        combined,
        "reconcile_native_iv30_sidecars",
        lambda *_args: {"status": "PASS"},
    )

    assert combined.main(_args(paths, output)) == 2
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["status"] == "FAIL"
    assert report["option_stream_silver_gold"]["gold_mismatches"] == ["revision-1"]


def test_combined_reconciliation_fails_if_owner_changes_during_reconciliation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)

    def mutate_owner(*_args):
        paths[6].write_bytes(b"owner changed during reconciliation")
        return {"status": "PASS"}

    monkeypatch.setattr(
        combined.reconcile_option_stream_medallion,
        "reconcile",
        mutate_owner,
    )
    monkeypatch.setattr(
        combined,
        "reconcile_option_stream_analytics",
        lambda *_args: {"status": "PASS"},
    )
    monkeypatch.setattr(
        combined,
        "reconcile_native_iv30_sidecars",
        lambda *_args: {"status": "PASS"},
    )

    output = tmp_path / "owner-drift-report.json"
    assert combined.main(_args(paths, output)) == 2
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["owner_stable_during_reconciliation"] is False
    assert report["status"] == "FAIL"


def test_combined_reconciliation_rejects_duplicate_source_and_owner_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    paths[6] = paths[0]
    called = False

    def should_not_run(*_args):
        nonlocal called
        called = True
        return {"status": "PASS"}

    monkeypatch.setattr(combined.reconcile_option_stream_medallion, "reconcile", should_not_run)
    with pytest.raises(SystemExit):
        combined.main(_args(paths, tmp_path / "report.json"))
    assert called is False


def test_combined_reconciliation_allows_shared_option_stream_bronze_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    paths[1] = paths[0]
    output = tmp_path / "shared-source-report.json"
    captured: list[list[Path]] = []

    def capture_option_bronze(source_paths: list[Path], _owner: Path) -> dict[str, str]:
        captured.append(source_paths)
        return {"status": "PASS"}

    monkeypatch.setattr(
        combined.reconcile_option_stream_medallion,
        "reconcile",
        capture_option_bronze,
    )
    monkeypatch.setattr(
        combined,
        "reconcile_option_stream_analytics",
        lambda *_args: {"status": "PASS"},
    )
    monkeypatch.setattr(
        combined,
        "reconcile_native_iv30_sidecars",
        lambda *_args: {"status": "PASS"},
    )
    assert combined.main(_args(paths, output)) == 0
    assert captured == [[paths[0].resolve()]]

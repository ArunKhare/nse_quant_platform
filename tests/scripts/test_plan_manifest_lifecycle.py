from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

from scripts.offloads.plan_manifest_lifecycle import archive_eligible_manifests, build_plan


def _evidence(manifest_id: str, **overrides: object) -> dict[str, dict[str, object]]:
    item: dict[str, object] = {
        "manifest_id": manifest_id,
        "silver_receipt_id": f"silver-{manifest_id}",
        "receipt_status": "DURABLE",
        "session_status": "CLOSED",
        "parity": {
            "status": "PASS",
            "payload_family": "example-candle-family@1",
            "source_identity_preserved": True,
            "duplicate_free": True,
            "missing_events": 0,
            "extra_events": 0,
        },
    }
    item.update(overrides)
    return {manifest_id: item}


def _write_manifest(root: Path, name: str, payload: object) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    path = root / name
    if isinstance(payload, str):
        path.write_text(payload, encoding="utf-8")
    else:
        path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _row(rows: list[dict[str, object]], manifest_id: str) -> dict[str, object]:
    return next(row for row in rows if row["manifest_id"] == manifest_id)


def test_disposable_terminal_manifest_requires_receipt_and_scoped_parity(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    original = _write_manifest(root, "temporary-build.json", {
        "manifest_id": "build-1",
        "manifest_type": "temporary_build",
        "status": "SUCCEEDED",
        "temporary": True,
    })

    rows = build_plan(root, _evidence("build-1"))
    result = _row(rows, "build-1")

    assert result["action"] == "READY_TO_ARCHIVE"
    assert result["payload_family"] == "example-candle-family@1"
    assert original.is_file(), "The planner must not mutate source manifests"


def test_checkpoint_and_acknowledgement_manifests_are_never_archive_candidates(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "ack_checkpoint_manifest.json", {
        "manifest_id": "checkpoint-1",
        "manifest_type": "acknowledgement_checkpoint",
        "status": "SUCCEEDED",
        "temporary": True,
    })

    result = _row(build_plan(root, _evidence("checkpoint-1")), "checkpoint-1")
    assert result["action"] == "KEEP_CANONICAL"
    assert result["reason"] == "CANONICAL_LINEAGE_OR_RECOVERY_RECORD"


def test_non_terminal_manifest_is_kept_active_even_when_marked_temporary(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "staging.json", {
        "manifest_id": "build-active",
        "manifest_type": "temporary_build",
        "status": "RUNNING",
        "temporary": True,
    })

    result = _row(build_plan(root, _evidence("build-active")), "build-active")
    assert result["action"] == "KEEP_ACTIVE"


def test_disposable_candidate_is_blocked_without_silver_receipt(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "attempt.json", {
        "manifest_id": "attempt-1",
        "manifest_type": "temporary_attempt",
        "status": "SUCCEEDED",
        "temporary": True,
    })

    result = _row(build_plan(root, {}), "attempt-1")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "MISSING_SILVER_RECEIPT"


def test_inbound_manifest_reference_prevents_archival(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "child.json", {
        "manifest_id": "child-1",
        "manifest_type": "temporary_build",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    _write_manifest(root, "published-parent.json", {
        "manifest_id": "parent-1",
        "manifest_type": "gold_publication",
        "status": "PUBLISHED",
        "input_manifest_ids": ["child-1"],
    })

    result = _row(build_plan(root, _evidence("child-1")), "child-1")
    assert result["action"] == "KEEP_CANONICAL"
    assert result["reason"] == "REFERENCED_BY_OTHER_MANIFEST"
    assert result["referenced_by"] == ["parent-1"]


def test_parity_must_be_family_scoped_and_complete(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "temporary.json", {
        "manifest_id": "candidate",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    bad = _evidence("candidate")
    bad["candidate"]["parity"] = {
        "status": "PASS",
        "payload_family": "example@1",
        "source_identity_preserved": True,
        "duplicate_free": True,
        "missing_events": 1,
        "extra_events": 0,
    }

    result = _row(build_plan(root, bad), "candidate")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "EVENT_SET_MISMATCH"


def test_invalid_json_is_quarantined_not_deleted(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    source = _write_manifest(root, "corrupt.json", "{not-json")

    result = _row(build_plan(root, {}), f"sha256:{hashlib.sha256(source.read_bytes()).hexdigest()}")
    assert result["action"] == "QUARANTINE"
    assert source.exists()


def test_archive_index_marks_copy_verified_only_after_digest_and_size_match(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    source = _write_manifest(root, "temporary.json", {
        "manifest_id": "archived-1",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    archive_root = tmp_path / "archive"
    archived = archive_root / "sha256" / "temporary.json"
    archived.parent.mkdir(parents=True)
    shutil.copyfile(source, archived)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    index = {
        "schema_version": 1,
        "entries": [{
            "manifest_id": "archived-1",
            "source_sha256": digest,
            "archive_path": "sha256/temporary.json",
            "archive_bytes": source.stat().st_size,
        }],
    }
    (archive_root / "manifest_archive_index.json").write_text(json.dumps(index), encoding="utf-8")

    result = _row(build_plan(root, _evidence("archived-1"), archive_root), "archived-1")
    assert result["action"] == "ARCHIVED_VERIFIED"

    archived.write_text("tampered", encoding="utf-8")
    result = _row(build_plan(root, _evidence("archived-1"), archive_root), "archived-1")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "ARCHIVE_CONTENT_MISMATCH"


def test_duplicate_manifest_ids_are_blocked_as_ambiguous(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "copy-a.json", {
        "manifest_id": "duplicate-id",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    _write_manifest(root, "copy-b.json", {
        "manifest_id": "duplicate-id",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })

    rows = build_plan(root, _evidence("duplicate-id"))
    assert len(rows) == 2
    assert all(row["action"] == "BLOCKED" for row in rows)
    assert all(row["reason"] == "AMBIGUOUS_MANIFEST_ID" for row in rows)


def test_corrupt_archive_index_blocks_archive_candidate(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "temporary.json", {
        "manifest_id": "candidate-archive-index",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    archive_root = tmp_path / "archive"
    archive_root.mkdir()
    (archive_root / "manifest_archive_index.json").write_text("{corrupt", encoding="utf-8")

    result = _row(
        build_plan(root, _evidence("candidate-archive-index"), archive_root),
        "candidate-archive-index",
    )
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "ARCHIVE_INDEX_INVALID"


def test_archive_eligible_copies_and_verifies_without_pruning_source(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    source = _write_manifest(root, "temporary.json", {
        "manifest_id": "archive-copy-1",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    original = source.read_bytes()
    archive_root = tmp_path / "archive"

    rows = archive_eligible_manifests(root, _evidence("archive-copy-1"), archive_root)

    result = _row(rows, "archive-copy-1")
    digest = hashlib.sha256(original).hexdigest()
    archived = archive_root / "sha256" / digest[:2] / f"{digest}.json"
    assert result["action"] == "ARCHIVED_VERIFIED"
    assert archived.read_bytes() == original
    assert source.read_bytes() == original
    assert json.loads((archive_root / "manifest_archive_index.json").read_text())["entries"][0]["source_sha256"] == digest


def test_incomplete_reference_scan_blocks_other_archive_candidates(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "temporary.json", {
        "manifest_id": "candidate-incomplete-scan",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    _write_manifest(root, "corrupt.json", "{invalid-json")

    result = _row(build_plan(root, _evidence("candidate-incomplete-scan")), "candidate-incomplete-scan")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "REFERENCE_SCAN_INCOMPLETE"


def test_duplicate_silver_receipt_records_are_rejected(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "temporary.json", {
        "manifest_id": "duplicate-receipt-1",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    record = _evidence("duplicate-receipt-1")["duplicate-receipt-1"]
    evidence_index = {"schema_version": 1, "receipts": [record, record]}

    result = _row(build_plan(root, evidence_index), "duplicate-receipt-1")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "DUPLICATE_SILVER_RECEIPT"


def test_archive_index_rejects_path_traversal(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    source = _write_manifest(root, "temporary.json", {
        "manifest_id": "path-traversal-1",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    archive_root = tmp_path / "archive"
    archive_root.mkdir()
    (archive_root / "manifest_archive_index.json").write_text(json.dumps({
        "schema_version": 1,
        "entries": [{
            "manifest_id": "path-traversal-1",
            "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "archive_path": "../outside.json",
            "archive_bytes": source.stat().st_size,
        }],
    }))

    result = _row(build_plan(root, _evidence("path-traversal-1"), archive_root), "path-traversal-1")
    assert result["action"] == "BLOCKED"
    assert result["reason"] == "ARCHIVE_INDEX_INVALID"


def test_unrecognized_terminal_status_is_preserved(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "temporary.json", {
        "manifest_id": "unknown-status-1",
        "manifest_type": "temporary_export",
        "status": "ARCHIVE_REVIEW_PENDING",
        "temporary": True,
    })

    result = _row(build_plan(root, _evidence("unknown-status-1")), "unknown-status-1")
    assert result["action"] == "KEEP_ACTIVE"
    assert result["reason"] == "STATUS_NOT_TERMINAL_SUCCESS"


def test_nested_manifest_reference_prevents_archival(tmp_path: Path) -> None:
    root = tmp_path / "manifests"
    _write_manifest(root, "child.json", {
        "manifest_id": "nested-child-1",
        "manifest_type": "temporary_export",
        "status": "SUCCEEDED",
        "temporary": True,
    })
    _write_manifest(root, "parent.json", {
        "manifest_id": "parent-publication-1",
        "manifest_type": "gold_publication",
        "status": "PUBLISHED",
        "inputs": [{"manifest_id": "nested-child-1"}],
    })

    result = _row(build_plan(root, _evidence("nested-child-1")), "nested-child-1")
    assert result["action"] == "KEEP_CANONICAL"
    assert result["reason"] == "REFERENCED_BY_OTHER_MANIFEST"
    assert result["referenced_by"] == ["parent-publication-1"]

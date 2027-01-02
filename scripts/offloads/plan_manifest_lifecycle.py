"""Fail-closed lifecycle planning for the Medallion manifest tree.

By default this command only inventories manifests. Explicit archive mode copies
eligible manifests byte-for-byte and verifies readback. Canonical local files are
never moved or deleted.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

from nse_quant.data_platform.json_codec import dumps_pretty

DEFAULT_MANIFESTS_DIR = Path("data/medallion/manifests")
DEFAULT_OUTPUT_DIR = Path("data/medallion/lifecycle_plans")
ARCHIVE_INDEX = "manifest_archive_index.json"
MAX_JSON_BYTES = 64 * 1024 * 1024
SHA256 = re.compile(r"^[0-9a-f]{64}$")
CANONICAL_WORDS = {
    "ack", "acknowledgement", "audit", "checkpoint", "lineage", "pin",
    "provenance", "publication", "receipt", "replay", "revision", "session", "source",
}
DISPOSABLE_WORDS = {"disposable", "duplicate", "ephemeral", "superseded", "temporary", "transient"}
DISPOSABLE_MARKERS = ("disposable", "temporary", "superseded", "duplicate", "ephemeral")
SUCCESS_STATUSES = {"closed", "completed", "done", "published", "succeeded", "success", "superseded"}
REFERENCE_FIELDS = {
    "manifest_ref", "manifest_refs", "manifest_reference", "manifest_references",
    "referenced_manifest", "referenced_manifests", "input_manifests", "source_manifests",
    "upstream_manifests", "dependency_manifests", "references", "dependencies",
    "inputs", "lineage", "source_refs",
}


class ManifestPlanningError(RuntimeError):
    """Unsafe or incomplete planner input."""


def _norm(value: object) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(value).strip().lower()).strip("_")


def _has_symlink(path: Path) -> bool:
    current = path.expanduser().absolute()
    while True:
        if current.is_symlink():
            return True
        if current.parent == current:
            return False
        current = current.parent


def _directory(path: Path, *, required: bool) -> Path:
    path = path.expanduser()
    if _has_symlink(path):
        raise ManifestPlanningError(f"SYMLINK_PATH_COMPONENT:{path}")
    if path.exists() and not path.is_dir():
        raise ManifestPlanningError(f"PATH_NOT_DIRECTORY:{path}")
    if required and not path.is_dir():
        raise ManifestPlanningError(f"DIRECTORY_NOT_FOUND:{path}")
    return path.resolve()


def _disjoint(left: Path, right: Path, label: str) -> None:
    if left == right or left in right.parents or right in left.parents:
        raise ManifestPlanningError(f"OVERLAPPING_PATHS:{label}")


def _tokens(payload: Mapping[str, Any]) -> set[str]:
    result: set[str] = set()
    for value in (payload.get("manifest_type"), payload.get("kind")):
        if isinstance(value, str):
            result.update(part for part in _norm(value).split("_") if part)
    return result


def _references(payload: Mapping[str, Any]) -> set[str]:
    found: set[str] = set()

    def add(value: object) -> None:
        if isinstance(value, str) and value.strip():
            found.add(value.strip())
        elif isinstance(value, list):
            for child in value:
                add(child)

    def walk(value: object, root: bool = False) -> None:
        if isinstance(value, Mapping):
            for raw_key, child in value.items():
                key = _norm(raw_key)
                ref_field = (
                    key in REFERENCE_FIELDS
                    or key.endswith("_manifest_ids")
                    or key.endswith("_manifest_sha256")
                    or (key == "manifest_id" and not root)
                    or (key.endswith("_manifest_id") and not (root and key == "manifest_id"))
                )
                if ref_field:
                    add(child)
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(payload, root=True)
    return found


def _evidence_map(
    evidence: Mapping[str, Any] | Sequence[object] | None,
) -> tuple[dict[str, dict[str, Any]], set[str], str | None]:
    if evidence is None:
        return {}, set(), None
    if isinstance(evidence, Mapping) and "receipts" in evidence:
        if evidence.get("schema_version") != 1 or not isinstance(evidence.get("receipts"), list):
            return {}, set(), "EVIDENCE_INDEX_INVALID"
        records: Sequence[object] = evidence["receipts"]
    elif isinstance(evidence, Mapping):
        by_id: dict[str, dict[str, Any]] = {}
        duplicates: set[str] = set()
        for key, value in evidence.items():
            if not isinstance(key, str) or not isinstance(value, Mapping):
                return {}, set(), "EVIDENCE_INDEX_INVALID"
            record = dict(value)
            if record.get("manifest_id", key) != key:
                return {}, set(), "EVIDENCE_INDEX_INVALID"
            if key in by_id:
                duplicates.add(key)
            else:
                by_id[key] = record
        return by_id, duplicates, None
    elif isinstance(evidence, Sequence) and not isinstance(evidence, (str, bytes, bytearray)):
        records = evidence
    else:
        return {}, set(), "EVIDENCE_INDEX_INVALID"

    by_id = {}
    duplicates: set[str] = set()
    for record in records:
        if not isinstance(record, Mapping):
            return {}, set(), "EVIDENCE_INDEX_INVALID"
        identity = record.get("manifest_id")
        if not isinstance(identity, str) or not identity.strip():
            return {}, set(), "EVIDENCE_INDEX_INVALID"
        identity = identity.strip()
        if identity in by_id:
            duplicates.add(identity)
        else:
            by_id[identity] = dict(record)
    return by_id, duplicates, None


def _evidence_reason(record: Mapping[str, Any] | None) -> tuple[str | None, str | None]:
    if record is None or not isinstance(record.get("silver_receipt_id"), str):
        return "MISSING_SILVER_RECEIPT", None
    if not record["silver_receipt_id"].strip():
        return "MISSING_SILVER_RECEIPT", None
    if _norm(record.get("receipt_status")) != "durable":
        return "SILVER_RECEIPT_NOT_DURABLE", None
    if _norm(record.get("session_status")) not in {"closed", "completed", "finalized"}:
        return "SESSION_NOT_CLOSED", None
    parity = record.get("parity")
    if not isinstance(parity, Mapping) or _norm(parity.get("status")) != "pass":
        return "PARITY_NOT_PASSED", None
    family = parity.get("payload_family")
    if not isinstance(family, str) or not family.strip():
        return "PARITY_PAYLOAD_FAMILY_MISSING", None
    if parity.get("source_identity_preserved") is not True:
        return "SOURCE_IDENTITY_NOT_VERIFIED", None
    if parity.get("duplicate_free") is not True:
        return "DUPLICATE_EVENTS", None
    if type(parity.get("missing_events")) is not int or parity["missing_events"] != 0:
        return "EVENT_SET_MISMATCH", None
    if type(parity.get("extra_events")) is not int or parity["extra_events"] != 0:
        return "EVENT_SET_MISMATCH", None
    return None, family.strip()


def _archive_index(
    root: Path | None,
) -> tuple[dict[str, dict[str, Any]], set[str], str | None]:
    if root is None or not root.exists():
        return {}, set(), None
    path = root / ARCHIVE_INDEX
    if path.is_symlink() or (path.exists() and not path.is_file()):
        return {}, set(), "ARCHIVE_INDEX_INVALID"
    if not path.exists():
        return {}, set(), None
    try:
        if path.stat().st_size > 16 * 1024 * 1024:
            return {}, set(), "ARCHIVE_INDEX_INVALID"
        doc = json.loads(path.read_bytes())
    except (OSError, ValueError, UnicodeDecodeError):
        return {}, set(), "ARCHIVE_INDEX_INVALID"
    if not isinstance(doc, Mapping) or doc.get("schema_version") != 1 or not isinstance(doc.get("entries"), list):
        return {}, set(), "ARCHIVE_INDEX_INVALID"

    entries: dict[str, dict[str, Any]] = {}
    duplicates: set[str] = set()
    for entry in doc["entries"]:
        if not isinstance(entry, Mapping):
            return {}, set(), "ARCHIVE_INDEX_INVALID"
        identity, digest = entry.get("manifest_id"), entry.get("source_sha256")
        relative, size = entry.get("archive_path"), entry.get("archive_bytes")
        if (
            not isinstance(identity, str) or not identity.strip()
            or not isinstance(digest, str) or SHA256.fullmatch(digest) is None
            or not isinstance(relative, str) or not relative.strip() or "\\" in relative
            or type(size) is not int or size < 0
        ):
            return {}, set(), "ARCHIVE_INDEX_INVALID"
        rel = PurePosixPath(relative)
        if rel.is_absolute() or not rel.parts or ".." in rel.parts:
            return {}, set(), "ARCHIVE_INDEX_INVALID"
        identity = identity.strip()
        if identity in entries:
            duplicates.add(identity)
        else:
            entries[identity] = {"source_sha256": digest, "archive_path": rel, "archive_bytes": size}
    return entries, duplicates, None


def _verify_archive(
    root: Path | None,
    identity: str,
    digest: str,
    entries: Mapping[str, Mapping[str, Any]],
    duplicates: set[str],
    index_error: str | None,
) -> tuple[str | None, str | None]:
    if index_error:
        return "BLOCKED", index_error
    if identity in duplicates:
        return "BLOCKED", "AMBIGUOUS_ARCHIVE_INDEX_ENTRY"
    entry = entries.get(identity)
    if entry is None:
        return None, None
    if entry.get("source_sha256") != digest:
        return "BLOCKED", "ARCHIVE_SOURCE_DIGEST_MISMATCH"
    if root is None:
        return "BLOCKED", "ARCHIVE_ROOT_MISSING"
    relative = entry.get("archive_path")
    if not isinstance(relative, PurePosixPath):
        return "BLOCKED", "ARCHIVE_INDEX_INVALID"
    target = root.joinpath(*relative.parts)
    if _has_symlink(target) or not target.is_file():
        return "BLOCKED", "ARCHIVE_TARGET_MISSING"
    try:
        expected_size = entry.get("archive_bytes")
        if type(expected_size) is not int or expected_size > MAX_JSON_BYTES or target.stat().st_size != expected_size:
            return "BLOCKED", "ARCHIVE_CONTENT_MISMATCH"
        raw = target.read_bytes()
    except OSError:
        return "BLOCKED", "ARCHIVE_TARGET_MISSING"
    if hashlib.sha256(raw).hexdigest() != digest:
        return "BLOCKED", "ARCHIVE_CONTENT_MISMATCH"
    return "ARCHIVED_VERIFIED", None


def build_plan(
    manifests_dir: Path,
    evidence: Mapping[str, Any] | Sequence[object] | None = None,
    archive_root: Path | None = None,
) -> list[dict[str, Any]]:
    """Return a fail-closed row per entry; never mutates the manifest tree."""
    root = _directory(Path(manifests_dir), required=True)
    archive = _directory(Path(archive_root), required=False) if archive_root is not None else None
    if archive is not None:
        _disjoint(root, archive, "manifests/archive")
    receipts, duplicate_receipts, evidence_error = _evidence_map(evidence)
    archive_entries, duplicate_archive_ids, archive_error = _archive_index(archive)

    rows: list[dict[str, Any]] = []
    payloads: dict[str, dict[str, Any]] = {}
    ids: dict[str, list[dict[str, Any]]] = {}
    digest_ids: dict[str, str] = {}
    scan_complete = True

    for path in sorted(root.rglob("*")):
        if path.is_dir() and not path.is_symlink():
            continue
        relative = path.relative_to(root).as_posix()
        row: dict[str, Any] = {
            "manifest_id": f"path:{relative}", "relative_path": relative, "manifest_sha256": None,
            "manifest_type": None, "status": None, "action": "BLOCKED", "reason": "UNINSPECTED",
            "referenced_by": [], "silver_receipt_id": None, "payload_family": None,
        }
        rows.append(row)
        if path.is_symlink():
            scan_complete = False
            row.update(action="BLOCKED", reason="SYMLINK_ENTRY")
            continue
        if not path.is_file() or path.suffix.lower() != ".json":
            scan_complete = False
            row.update(action="QUARANTINE", reason="UNSUPPORTED_NON_JSON_ENTRY")
            continue
        try:
            if path.stat().st_size > MAX_JSON_BYTES:
                scan_complete = False
                row.update(action="QUARANTINE", reason="MANIFEST_TOO_LARGE")
                continue
            raw = path.read_bytes()
            payload = json.loads(raw)
        except (OSError, ValueError, UnicodeDecodeError):
            scan_complete = False
            row.update(action="QUARANTINE", reason="INVALID_JSON_OR_READ_FAILURE")
            continue
        if not isinstance(payload, Mapping):
            scan_complete = False
            row.update(action="QUARANTINE", reason="JSON_OBJECT_REQUIRED")
            continue

        digest = hashlib.sha256(raw).hexdigest()
        identity = payload.get("manifest_id")
        identity = identity.strip() if isinstance(identity, str) and identity.strip() else f"sha256:{digest}"
        row.update(
            manifest_id=identity,
            manifest_sha256=digest,
            manifest_type=payload.get("manifest_type", payload.get("kind")),
            status=payload.get("status", payload.get("state")),
        )
        payloads[relative] = dict(payload)
        ids.setdefault(identity, []).append(row)
        digest_ids[digest] = identity

    duplicates = {identity for identity, group in ids.items() if len(group) > 1}
    inbound: dict[str, set[str]] = {}
    for source in rows:
        payload = payloads.get(source["relative_path"])
        if payload is None:
            continue
        source_id = str(source["manifest_id"])
        for ref in _references(payload):
            target_id = ref
            if ref.startswith("sha256:"):
                target_id = digest_ids.get(ref.removeprefix("sha256:"), ref)
            elif SHA256.fullmatch(ref):
                target_id = digest_ids.get(ref, ref)
            if target_id in ids and target_id != source_id:
                inbound.setdefault(target_id, set()).add(source_id)

    for row in rows:
        payload = payloads.get(row["relative_path"])
        if payload is None:
            continue
        identity, digest = str(row["manifest_id"]), str(row["manifest_sha256"])
        if identity in duplicates:
            row.update(action="BLOCKED", reason="AMBIGUOUS_MANIFEST_ID")
            continue
        status = _norm(row.get("status")) if row.get("status") is not None else ""
        if status not in SUCCESS_STATUSES:
            row.update(action="KEEP_ACTIVE", reason="STATUS_NOT_TERMINAL_SUCCESS")
            continue
        if _tokens(payload) & CANONICAL_WORDS:
            row.update(action="KEEP_CANONICAL", reason="CANONICAL_LINEAGE_OR_RECOVERY_RECORD")
            continue
        refs = sorted(inbound.get(identity, set()))
        if refs:
            row.update(action="KEEP_CANONICAL", reason="REFERENCED_BY_OTHER_MANIFEST", referenced_by=refs)
            continue
        is_disposable = (
            any(payload.get(marker) is True for marker in DISPOSABLE_MARKERS)
            or _norm(row.get("status")) == "superseded"
            or bool(_tokens(payload) & DISPOSABLE_WORDS)
        )
        if not is_disposable:
            row.update(action="KEEP_CANONICAL", reason="NO_EXPLICIT_DISPOSABLE_MARKER")
            continue
        if not scan_complete:
            row.update(action="BLOCKED", reason="REFERENCE_SCAN_INCOMPLETE")
            continue
        if evidence_error:
            row.update(action="BLOCKED", reason=evidence_error)
            continue
        if identity in duplicate_receipts:
            row.update(action="BLOCKED", reason="DUPLICATE_SILVER_RECEIPT")
            continue
        evidence_reason, family = _evidence_reason(receipts.get(identity))
        if evidence_reason:
            row.update(action="BLOCKED", reason=evidence_reason)
            continue
        row["silver_receipt_id"] = receipts[identity]["silver_receipt_id"]
        row["payload_family"] = family
        archive_action, archive_reason = _verify_archive(
            archive, identity, digest, archive_entries, duplicate_archive_ids, archive_error
        )
        if archive_action == "BLOCKED":
            row.update(action="BLOCKED", reason=archive_reason)
        elif archive_action == "ARCHIVED_VERIFIED":
            row.update(action="ARCHIVED_VERIFIED", reason="ARCHIVE_COPY_VERIFIED")
        else:
            row.update(action="READY_TO_ARCHIVE", reason="RECEIPT_AND_PARITY_VERIFIED")
    return rows


def archive_eligible_manifests(
    manifests_dir: Path,
    evidence: Mapping[str, Any] | Sequence[object] | None,
    archive_root: Path,
) -> list[dict[str, Any]]:
    """Copy eligible files to content-addressed archive paths and verify readback."""
    root = _directory(Path(manifests_dir), required=True)
    archive = _directory(Path(archive_root), required=False)
    _disjoint(root, archive, "manifests/archive")
    rows = build_plan(root, evidence, archive)
    candidates = [row for row in rows if row["action"] == "READY_TO_ARCHIVE"]
    if not candidates:
        return rows

    archive.mkdir(parents=True, exist_ok=True)
    if _has_symlink(archive):
        raise ManifestPlanningError("ARCHIVE_ROOT_BECAME_SYMLINK")
    index_path = archive / ARCHIVE_INDEX
    if index_path.is_symlink():
        raise ManifestPlanningError("ARCHIVE_INDEX_INVALID")
    if index_path.exists():
        try:
            if index_path.stat().st_size > 16 * 1024 * 1024:
                raise ValueError("ARCHIVE_INDEX_TOO_LARGE")
            doc = json.loads(index_path.read_bytes())
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            raise ManifestPlanningError("ARCHIVE_INDEX_INVALID") from exc
        if not isinstance(doc, Mapping) or doc.get("schema_version") != 1 or not isinstance(doc.get("entries"), list):
            raise ManifestPlanningError("ARCHIVE_INDEX_INVALID")
        entries = list(doc["entries"])
    else:
        entries = []

    existing_ids: set[str] = set()
    for entry in entries:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("manifest_id"), str):
            raise ManifestPlanningError("ARCHIVE_INDEX_INVALID")
        if entry["manifest_id"] in existing_ids:
            raise ManifestPlanningError("AMBIGUOUS_ARCHIVE_INDEX_ENTRY")
        existing_ids.add(entry["manifest_id"])

    failed: dict[str, str] = {}
    index_changed = False
    for row in candidates:
        identity, digest = str(row["manifest_id"]), str(row["manifest_sha256"])
        source = root / row["relative_path"]
        try:
            if source.is_symlink() or not source.is_file():
                raise ValueError("SOURCE_MISSING_OR_UNSAFE")
            raw = source.read_bytes()
            if hashlib.sha256(raw).hexdigest() != digest:
                raise ValueError("SOURCE_CHANGED_AFTER_PLAN")
            relative = PurePosixPath("sha256") / digest[:2] / f"{digest}.json"
            target = archive.joinpath(*relative.parts)
            if _has_symlink(target):
                raise ValueError("ARCHIVE_TARGET_IS_SYMLINK")
            target.parent.mkdir(parents=True, exist_ok=True)
            if _has_symlink(target):
                raise ValueError("ARCHIVE_TARGET_IS_SYMLINK")
            if target.exists():
                if not target.is_file() or target.read_bytes() != raw:
                    raise ValueError("ARCHIVE_TARGET_CONTENT_CONFLICT")
            else:
                try:
                    with target.open("xb") as handle:
                        handle.write(raw)
                        handle.flush()
                        os.fsync(handle.fileno())
                except FileExistsError:
                    if not target.is_file() or target.read_bytes() != raw:
                        raise ValueError("ARCHIVE_TARGET_CONTENT_CONFLICT")
            if identity not in existing_ids:
                entries.append({
                    "manifest_id": identity, "source_sha256": digest,
                    "archive_path": relative.as_posix(), "archive_bytes": len(raw),
                })
                existing_ids.add(identity)
                index_changed = True
        except (OSError, ValueError) as exc:
            failed[identity] = str(exc) or type(exc).__name__

    if index_changed:
        temporary = index_path.with_name(f".{index_path.name}.{os.getpid()}.tmp")
        try:
            with temporary.open("x", encoding="utf-8") as handle:
                handle.write(json.dumps({"schema_version": 1, "entries": entries}, sort_keys=True, indent=2) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, index_path)
        finally:
            if temporary.exists():
                temporary.unlink()

    verified = build_plan(root, evidence, archive)
    for row in verified:
        if row["manifest_id"] in failed:
            row.update(action="BLOCKED", reason="ARCHIVE_WRITE_OR_VERIFY_FAILED", detail=failed[row["manifest_id"]])
    return verified


def _read_evidence_index(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    if _has_symlink(path) or not path.is_file():
        raise ManifestPlanningError(f"EVIDENCE_INDEX_MISSING_OR_UNSAFE:{path}")
    try:
        if path.stat().st_size > 16 * 1024 * 1024:
            raise ValueError("EVIDENCE_INDEX_TOO_LARGE")
        doc = json.loads(path.read_bytes())
    except (OSError, ValueError, UnicodeDecodeError) as exc:
        raise ManifestPlanningError("EVIDENCE_INDEX_INVALID") from exc
    if not isinstance(doc, Mapping) or doc.get("schema_version") != 1 or not isinstance(doc.get("receipts"), list):
        raise ManifestPlanningError("EVIDENCE_INDEX_INVALID")
    return dict(doc)


def _write_report(report: Mapping[str, Any], output: Path, root: Path, archive: Path | None) -> Path:
    if _has_symlink(output):
        raise ManifestPlanningError(f"OUTPUT_PATH_CONTAINS_SYMLINK:{output}")
    target = output.expanduser().resolve()
    _disjoint(root, target, "manifests/output")
    if archive is not None:
        _disjoint(archive, target, "archive/output")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            handle.write(dumps_pretty(dict(report), sort_keys=True, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        if temporary.exists():
            temporary.unlink()
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifests-dir", type=Path, default=DEFAULT_MANIFESTS_DIR)
    parser.add_argument("--evidence-index", type=Path, default=None)
    parser.add_argument("--archive-root", type=Path, default=None)
    parser.add_argument("--archive-eligible", action="store_true",
                        help="Copy eligible files to archive and verify readback; never remove local files")
    parser.add_argument("--output", type=Path, default=None, help="Exact output JSON path")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args(argv)
    try:
        root = _directory(args.manifests_dir, required=True)
        archive = _directory(args.archive_root, required=False) if args.archive_root else None
        evidence = _read_evidence_index(args.evidence_index)
        if args.archive_eligible and (evidence is None or archive is None):
            raise ManifestPlanningError("ARCHIVE_REQUIRES_EVIDENCE_INDEX_AND_ARCHIVE_ROOT")
        rows = (
            archive_eligible_manifests(root, evidence, archive)
            if args.archive_eligible and archive is not None
            else build_plan(root, evidence, archive)
        )
        summary = {
            "manifest_count": len(rows),
            "ready_to_archive_count": sum(row["action"] == "READY_TO_ARCHIVE" for row in rows),
            "archived_verified_count": sum(row["action"] == "ARCHIVED_VERIFIED" for row in rows),
            "blocked_count": sum(row["action"] == "BLOCKED" for row in rows),
            "keep_active_count": sum(row["action"] == "KEEP_ACTIVE" for row in rows),
            "keep_canonical_count": sum(row["action"] == "KEEP_CANONICAL" for row in rows),
            "quarantine_count": sum(row["action"] == "QUARANTINE" for row in rows),
            "local_pruning_authorized": False,
        }
        report = {
            "schema_version": "manifest-lifecycle-plan@1",
            "generated_at_utc": datetime.now(UTC).isoformat(),
            "manifests_dir": str(root),
            "evidence_index": str(args.evidence_index.resolve()) if args.evidence_index else None,
            "archive_root": str(archive) if archive else None,
            "source_manifests_mutated": False,
            "local_pruning_authorized": False,
            "summary": summary,
            "manifests": rows,
        }
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        output = args.output or args.output_dir / f"manifest_lifecycle_plan_{stamp}.json"
        output_path = _write_report(report, output, root, archive)
    except (ManifestPlanningError, OSError, ValueError) as exc:
        parser.exit(2, f"Manifest lifecycle planning failed: {type(exc).__name__}: {exc}\n")
    print(f"Plan written: {output_path}")
    for key, value in summary.items():
        print(f"  {key}: {value}")
    return 2 if summary["blocked_count"] or summary["quarantine_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

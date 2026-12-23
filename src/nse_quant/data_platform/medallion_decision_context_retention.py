"""Verified archival and hot-spool compaction for decision-context relay files.

Only receipt-confirmed events whose Medallion outbox row is DELIVERED are
eligible. Event and receipt bytes are archived together, content-addressed,
listed in a verified monthly manifest, and only then removed from the hot
spool. Archives and operational audit/inbox records are never auto-deleted.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import islice
from pathlib import Path
from typing import Any

import structlog

from nse_quant.data_platform import medallion_decision_context_relay as relay
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_utf8_bytes,
    is_sha256_hex,
    loads,
    sha256_hex,
)

logger = structlog.get_logger(__name__)

ARCHIVE_SCHEMA_VERSION = 1
RETENTION_POLICY_ID = "decision-context-relay-retention@1"
MAX_SCAN = 100_000


def _safe_archive_root(relay_root: Path) -> Path:
    root = relay_root.expanduser()
    if root.is_symlink():
        raise relay.DecisionContextRelayRejected("RELAY_ROOT_MUST_NOT_BE_SYMLINK")
    archive = root / "archive"
    if archive.is_symlink():
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_ROOT_MUST_NOT_BE_SYMLINK")
    archive.mkdir(parents=True, exist_ok=True)
    for name in ("events", "receipts", "manifests"):
        directory = archive / name
        if directory.is_symlink():
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_DIRECTORY_MUST_NOT_BE_SYMLINK")
        directory.mkdir(parents=True, exist_ok=True)
    return archive


def _verified_receipt(path: Path, *, event: dict[str, Any]) -> tuple[bytes, datetime]:
    if path.is_symlink() or not path.is_file():
        raise relay.DecisionContextRelayRejected("RELAY_RECEIPT_FILE_INVALID")
    raw = path.read_bytes()
    try:
        receipt = loads(raw)
    except JSONDecodeError as exc:
        raise relay.DecisionContextRelayRejected("RELAY_RECEIPT_JSON_INVALID") from exc
    if (
        not isinstance(receipt, dict)
        or receipt.get("schema_version") != relay.SCHEMA_VERSION
        or receipt.get("receipt_type") != "decision_context.received"
        or receipt.get("event_id") != event["event_id"]
        or receipt.get("bundle_id") != event["bundle_id"]
        or receipt.get("payload_sha256") != event["payload_sha256"]
        or receipt.get("receiver_id") != relay.RECEIVER_ID
        or receipt.get("decision_eligibility_asserted") is not False
    ):
        raise relay.DecisionContextRelayRejected("RELAY_RECEIPT_EVENT_MISMATCH")
    received_at = relay._clock(receipt.get("received_at"), "RECEIPT_RECEIVED_AT")
    return raw, received_at


def _archive_file(
    archive_root: Path,
    *,
    category: str,
    month: str,
    event_id: str,
    raw: bytes,
) -> dict[str, Any]:
    digest = sha256_hex(raw)
    relative = Path(category) / month / f"{event_id}.{digest}.json"
    target = archive_root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.parent.is_symlink():
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_DIRECTORY_MUST_NOT_BE_SYMLINK")
    relay._atomic_write(target, raw)
    if target.is_symlink() or not target.is_file():
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_FILE_MISSING")
    archived = target.read_bytes()
    if len(archived) != len(raw) or sha256_hex(archived) != digest or archived != raw:
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_HASH_VERIFICATION_FAILED")
    return {"path": relative.as_posix(), "sha256": digest, "size_bytes": len(raw)}


def _verify_manifest(archive_root: Path, path: Path) -> dict[str, Any]:
    if path.parent.is_symlink() or path.is_symlink() or not path.is_file():
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_INVALID")
    raw = path.read_bytes()
    digest = sha256_hex(raw)
    if path.stem != digest:
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_HASH_MISMATCH")
    try:
        document = loads(raw)
    except JSONDecodeError as exc:
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_JSON_INVALID") from exc
    if (
        not isinstance(document, dict)
        or document.get("schema_version") != ARCHIVE_SCHEMA_VERSION
        or document.get("policy_id") != RETENTION_POLICY_ID
        or document.get("archive_retention") != "indefinite"
        or document.get("manifest_month") != path.parent.name
        or not isinstance(document.get("entries"), list)
    ):
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_CONTRACT_INVALID")
    for entry in document["entries"]:
        if not isinstance(entry, dict):
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_ENTRY_INVALID")
        for field in ("event_archive", "receipt_archive"):
            item = entry.get(field)
            if not isinstance(item, dict):
                raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_ENTRY_INVALID")
            relative = Path(str(item.get("path", "")))
            if relative.is_absolute() or ".." in relative.parts:
                raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_PATH_INVALID")
            expected_category = "events" if field == "event_archive" else "receipts"
            if (
                len(relative.parts) != 3
                or relative.parts[0] != expected_category
                or relative.parts[1] != document["manifest_month"]
            ):
                raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_PATH_INVALID")
            archived_path = archive_root / relative
            if (
                archived_path.parent.is_symlink()
                or archived_path.is_symlink()
                or not archived_path.is_file()
                or not is_sha256_hex(item.get("sha256"))
                or archived_path.name != f"{entry.get('event_id')}.{item.get('sha256')}.json"
                or type(item.get("size_bytes")) is not int
                or archived_path.stat().st_size != item["size_bytes"]
                or sha256_hex(archived_path.read_bytes()) != item.get("sha256")
            ):
                raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_ENTRY_INVALID")
        event_path = archive_root / str(entry["event_archive"]["path"])
        try:
            event_doc = loads(event_path.read_bytes())
        except (OSError, JSONDecodeError) as exc:
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_EVENT_INVALID") from exc
        if not isinstance(event_doc, dict):
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_EVENT_INVALID")
        relay._event_document(event_doc, event_doc.get("payload", {}))
        if (
            event_doc.get("schema_version") != relay.SCHEMA_VERSION
            or event_doc.get("event_type") != relay.EVENT_TYPE
            or event_doc.get("event_id") != entry.get("event_id")
            or event_doc.get("bundle_id") != entry.get("bundle_id")
            or event_doc.get("payload_sha256") != entry.get("payload_sha256")
            or event_doc.get("symbol") != entry.get("symbol")
            or event_doc.get("publication_seq") != entry.get("publication_seq")
            or relay._clock(event_doc.get("created_at"), "ARCHIVE_EVENT_CREATED_AT").isoformat()
            != entry.get("event_created_at")
            or relay._clock(event_doc.get("created_at"), "ARCHIVE_EVENT_CREATED_AT").strftime("%Y-%m")
            != document.get("manifest_month")
        ):
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_EVENT_MANIFEST_MISMATCH")
        receipt_raw = (archive_root / str(entry["receipt_archive"]["path"])).read_bytes()
        receipt_doc = loads(receipt_raw)
        if (
            not isinstance(receipt_doc, dict)
            or receipt_doc.get("event_id") != entry.get("event_id")
            or receipt_doc.get("bundle_id") != entry.get("bundle_id")
            or receipt_doc.get("payload_sha256") != entry.get("payload_sha256")
            or receipt_doc.get("schema_version") != relay.SCHEMA_VERSION
            or receipt_doc.get("receipt_type") != "decision_context.received"
            or relay._clock(receipt_doc.get("received_at"), "ARCHIVE_RECEIPT_RECEIVED_AT").isoformat()
            != entry.get("received_at")
            or receipt_doc.get("receiver_id") != relay.RECEIVER_ID
            or receipt_doc.get("decision_eligibility_asserted") is not False
        ):
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_RECEIPT_MANIFEST_MISMATCH")
    return document


def _cleanup_manifested_residue(
    archive_root: Path,
    events_dir: Path,
    receipts_dir: Path,
) -> list[dict[str, Any]]:
    """Finish a prior interrupted two-file unlink only from verified manifests."""
    cleaned: list[dict[str, Any]] = []
    manifest_paths = list(islice((archive_root / "manifests").glob("*/*.json"), MAX_SCAN + 1))
    if len(manifest_paths) > MAX_SCAN:
        raise relay.DecisionContextRelayRejected("RELAY_MANIFEST_SCAN_LIMIT_REACHED")
    manifest_paths.sort()
    for manifest_path in manifest_paths:
        if manifest_path.is_symlink() or manifest_path.parent.is_symlink():
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_INVALID")
        try:
            raw_manifest = loads(manifest_path.read_bytes())
        except (OSError, JSONDecodeError) as err:
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_JSON_INVALID") from err
        entries = raw_manifest.get("entries") if isinstance(raw_manifest, dict) else None
        if not isinstance(entries, list):
            raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_CONTRACT_INVALID")
        residue_ids = {
            entry.get("event_id")
            for entry in entries
            if isinstance(entry, dict)
            and isinstance(entry.get("event_id"), str)
            and is_sha256_hex(entry.get("event_id"))
            and (
                (events_dir / f"{entry['event_id']}.json").exists()
                or (receipts_dir / f"{entry['event_id']}.json").exists()
            )
        }
        if not residue_ids:
            continue
        document = _verify_manifest(archive_root, manifest_path)
        for entry in document["entries"]:
            event_id = entry.get("event_id")
            if not isinstance(event_id, str) or not is_sha256_hex(event_id):
                raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_EVENT_ID_INVALID")
            if event_id not in residue_ids:
                continue
            for hot_dir, archive_field in (
                (events_dir, "event_archive"),
                (receipts_dir, "receipt_archive"),
            ):
                hot_path = hot_dir / f"{event_id}.json"
                if not hot_path.exists():
                    continue
                if hot_path.is_symlink() or not hot_path.is_file():
                    raise relay.DecisionContextRelayRejected("RELAY_HOT_FILE_INVALID_DURING_RECOVERY")
                archived_path = archive_root / str(entry[archive_field]["path"])
                if hot_path.read_bytes() != archived_path.read_bytes():
                    raise relay.DecisionContextRelayRejected("RELAY_HOT_ARCHIVE_CONFLICT_DURING_RECOVERY")
                hot_path.unlink()
                logger.info("relay_archive_residue_cleaned", event_id=event_id, hot_file=hot_path.name)
            cleaned.append({"event_id": event_id, "status": "ARCHIVED_RESIDUE_CLEANED"})
    return cleaned


def _write_manifest(
    archive_root: Path,
    *,
    month: str,
    entries: list[dict[str, Any]],
) -> tuple[Path, str]:
    document = {
        "schema_version": ARCHIVE_SCHEMA_VERSION,
        "policy_id": RETENTION_POLICY_ID,
        "manifest_month": month,
        "archive_retention": "indefinite",
        "entries": sorted(entries, key=lambda item: str(item["event_id"])),
    }
    raw = canonical_utf8_bytes(document)
    digest = sha256_hex(raw)
    directory = archive_root / "manifests" / month
    directory.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink():
        raise relay.DecisionContextRelayRejected("RELAY_MANIFEST_DIRECTORY_MUST_NOT_BE_SYMLINK")
    path = directory / f"{digest}.json"
    relay._atomic_write(path, raw)
    verified = _verify_manifest(archive_root, path)
    if verified != document:
        raise relay.DecisionContextRelayRejected("RELAY_ARCHIVE_MANIFEST_CONTENT_MISMATCH")
    return path, digest


def archive_and_compact(
    conn: Any,
    *,
    relay_root: Path,
    hot_retention_days: int = 30,
    limit: int = 100,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Archive delivered event/receipt pairs and compact only after verification."""
    if type(hot_retention_days) is not int or hot_retention_days < 1:
        raise relay.DecisionContextRelayRejected("RELAY_HOT_RETENTION_INVALID")
    if type(limit) is not int or not 1 <= limit <= relay.MAX_BATCH:
        raise relay.DecisionContextRelayRejected("RELAY_BATCH_LIMIT_INVALID")
    captured = now or datetime.now(UTC)
    if captured.tzinfo is None or captured.utcoffset() is None:
        raise relay.DecisionContextRelayRejected("RELAY_COMPACTION_CLOCK_MUST_BE_AWARE")
    captured = captured.astimezone(UTC)
    cutoff = captured - timedelta(days=hot_retention_days)
    events_dir, receipts_dir = relay._directories(relay_root)
    archive_root = _safe_archive_root(relay_root)
    outcomes = _cleanup_manifested_residue(archive_root, events_dir, receipts_dir)
    paths = list(islice(events_dir.glob("*.json"), MAX_SCAN + 1))
    if len(paths) > MAX_SCAN:
        raise relay.DecisionContextRelayRejected("RELAY_COMPACTION_SCAN_LIMIT_REACHED")
    candidates: list[dict[str, Any]] = []
    skipped_invalid = 0
    for event_path in paths:
        if len(candidates) >= limit:
            break
        try:
            event = relay._read_event(event_path)
            event_created = relay._clock(event.get("created_at"), "EVENT_CREATED_AT")
            if event_created > cutoff:
                continue
            receipt_path = receipts_dir / f"{event['event_id']}.json"
            if not receipt_path.exists():
                continue
            receipt_raw, received_at = _verified_receipt(receipt_path, event=event)
            if received_at > cutoff:
                continue
            outbox = conn.execute(
                """
                SELECT bundle_id,payload_sha256,status,delivered_at,created_at
                FROM medallion_audit.decision_context_outbox WHERE event_id=?
                """,
                [event["event_id"]],
            ).fetchone()
            if (
                outbox is None
                or outbox[0] != event["bundle_id"]
                or outbox[1] != event["payload_sha256"]
                or outbox[2] != "DELIVERED"
                or outbox[3] is None
                or relay._clock(outbox[3], "OUTBOX_DELIVERED_AT") != received_at
                or relay._clock(outbox[4], "OUTBOX_CREATED_AT") != event_created
            ):
                continue
            candidates.append(
                {
                    "event": event,
                    "event_path": event_path,
                    "receipt_path": receipt_path,
                    "event_raw": event_path.read_bytes(),
                    "receipt_raw": receipt_raw,
                    "event_created": event_created,
                    "received_at": received_at,
                    "month": event_created.strftime("%Y-%m"),
                }
            )
        except (relay.DecisionContextRelayRejected, OSError, JSONDecodeError) as exc:
            skipped_invalid += 1
            logger.warning(
                "relay_compaction_skipped_invalid_file",
                file=event_path.name,
                reason=str(exc)[:240],
            )
            continue
    by_month: dict[str, list[dict[str, Any]]] = {}
    for candidate in candidates:
        by_month.setdefault(str(candidate["month"]), []).append(candidate)
    for month, items in sorted(by_month.items()):
        manifest_entries: list[dict[str, Any]] = []
        for item in items:
            event = item["event"]
            event_archive = _archive_file(
                archive_root,
                category="events",
                month=month,
                event_id=str(event["event_id"]),
                raw=item["event_raw"],
            )
            receipt_archive = _archive_file(
                archive_root,
                category="receipts",
                month=month,
                event_id=str(event["event_id"]),
                raw=item["receipt_raw"],
            )
            manifest_entries.append(
                {
                    "event_id": event["event_id"],
                    "bundle_id": event["bundle_id"],
                    "payload_sha256": event["payload_sha256"],
                    "symbol": event["symbol"],
                    "publication_seq": event["publication_seq"],
                    "event_created_at": item["event_created"].isoformat(),
                    "received_at": item["received_at"].isoformat(),
                    "event_archive": event_archive,
                    "receipt_archive": receipt_archive,
                }
            )
        manifest_path, manifest_sha = _write_manifest(
            archive_root,
            month=month,
            entries=manifest_entries,
        )
        for item in items:
            for hot_path in (item["event_path"], item["receipt_path"]):
                if hot_path.is_symlink() or not hot_path.is_file():
                    raise relay.DecisionContextRelayRejected("RELAY_HOT_FILE_CHANGED_BEFORE_COMPACTION")
            item["event_path"].unlink()
            item["receipt_path"].unlink()
            outcomes.append(
                {
                    "event_id": item["event"]["event_id"],
                    "bundle_id": item["event"]["bundle_id"],
                    "status": "ARCHIVED_AND_COMPACTED",
                    "manifest_month": month,
                    "manifest_sha256": manifest_sha,
                    "manifest_path": manifest_path.relative_to(archive_root).as_posix(),
                    "decision_eligibility_asserted": False,
                }
            )
    if outcomes or skipped_invalid:
        logger.info(
            "relay_compaction_completed",
            compacted=len(outcomes),
            skipped_invalid=skipped_invalid,
        )
    return outcomes

"""Durable file-spool relay for immutable Medallion decision contexts.

The Medallion owner is the sole writer of its analytical database. paper_loop
is the sole writer of decisions.duckdb. Immutable event and receipt files bridge
the two ownership domains without cross-process DuckDB access.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from typing import Any
from uuid import uuid4

from nse_quant.data_platform import medallion_decision_context

SCHEMA_VERSION = 1
EVENT_TYPE = "decision_context.published"
RECEIVER_ID = "paper_loop"
MAX_BATCH = 1000


class DecisionContextRelayRejected(ValueError):
    """A relay event or durable receipt violates the transport contract."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise DecisionContextRelayRejected(f"RELAY_{field}_INVALID") from exc
    else:
        raise DecisionContextRelayRejected(f"RELAY_{field}_INVALID")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DecisionContextRelayRejected(f"RELAY_{field}_MUST_BE_AWARE")
    return parsed.astimezone(UTC)


def _directories(root: Path) -> tuple[Path, Path]:
    requested = root.expanduser()
    if requested.is_symlink():
        raise DecisionContextRelayRejected("RELAY_ROOT_MUST_NOT_BE_SYMLINK")
    requested.mkdir(parents=True, exist_ok=True)
    resolved = requested.resolve()
    events = resolved / "events"
    receipts = resolved / "receipts"
    for directory in (events, receipts):
        if directory.is_symlink():
            raise DecisionContextRelayRejected("RELAY_DIRECTORY_MUST_NOT_BE_SYMLINK")
        directory.mkdir(parents=True, exist_ok=True)
    return events, receipts


def _atomic_write(path: Path, content: bytes) -> bool:
    """Create one immutable file; return False for an identical existing file."""
    if path.is_symlink():
        raise DecisionContextRelayRejected("RELAY_TARGET_MUST_NOT_BE_SYMLINK")
    if path.exists():
        if not path.is_file() or path.read_bytes() != content:
            raise DecisionContextRelayRejected("RELAY_IMMUTABLE_FILE_CONFLICT")
        return False
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        if path.exists():
            if path.is_symlink() or not path.is_file() or path.read_bytes() != content:
                raise DecisionContextRelayRejected("RELAY_IMMUTABLE_FILE_CONFLICT")
            temporary.unlink(missing_ok=True)
            return False
        os.replace(temporary, path)
        return True
    finally:
        temporary.unlink(missing_ok=True)


def _event_document(event: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    event_id = event.get("event_id")
    bundle_id = event.get("bundle_id")
    symbol = event.get("symbol")
    sequence = event.get("publication_seq")
    payload_sha = event.get("payload_sha256")
    if (
        not _pin(event_id)
        or event_id != bundle_id
        or not isinstance(symbol, str)
        or not symbol
        or symbol != symbol.strip()
        or symbol != symbol.upper()
        or type(sequence) is not int
        or sequence <= 0
        or not _pin(payload_sha)
    ):
        raise DecisionContextRelayRejected("RELAY_OUTBOX_EVENT_METADATA_INVALID")
    if not isinstance(payload, dict):
        raise DecisionContextRelayRejected("RELAY_CONTEXT_PAYLOAD_INVALID")
    payload_bytes = _canonical(payload)
    if _sha(payload_bytes) != payload_sha:
        raise DecisionContextRelayRejected("RELAY_OUTBOX_PAYLOAD_DIGEST_MISMATCH")
    members = payload.get("members")
    if (
        payload.get("version") != medallion_decision_context.VERSION
        or payload.get("symbol") != symbol
        or payload.get("instrument") != f"NSE:{symbol}"
        or payload.get("publication_asserted") is not True
        or payload.get("decision_eligibility_asserted") is not False
        or type(payload.get("instrument_token")) is not int
        or payload.get("instrument_token", 0) <= 0
        or not isinstance(payload.get("feature_set_version"), str)
        or not payload.get("feature_set_version", "").strip()
        or not isinstance(members, dict)
        or set(members) != set(medallion_decision_context.MEMBER_KEYS)
    ):
        raise DecisionContextRelayRejected("RELAY_CONTEXT_PAYLOAD_CONTRACT_INVALID")
    market = _clock(payload.get("market_as_of"), "CONTEXT_MARKET_AS_OF")
    knowledge = _clock(payload.get("knowledge_cutoff"), "CONTEXT_KNOWLEDGE_CUTOFF")
    if market > knowledge:
        raise DecisionContextRelayRejected("RELAY_CONTEXT_CUTOFF_ORDER_INVALID")
    for family in medallion_decision_context.MEMBER_KEYS:
        member = members[family]
        if not isinstance(member, dict) or not _pin(member.get("build_id")):
            raise DecisionContextRelayRejected("RELAY_CONTEXT_MEMBER_PIN_INVALID")
        if (
            _clock(member.get("market_as_of"), "MEMBER_MARKET_AS_OF") > market
            or _clock(member.get("knowledge_cutoff"), "MEMBER_KNOWLEDGE_CUTOFF") > knowledge
        ):
            raise DecisionContextRelayRejected("RELAY_CONTEXT_MEMBER_OUTSIDE_CUTOFF")
    _clock(event.get("created_at"), "EVENT_CREATED_AT")
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": EVENT_TYPE,
        "event_id": event_id,
        "bundle_id": bundle_id,
        "symbol": symbol,
        "publication_seq": sequence,
        "payload_sha256": payload_sha,
        "created_at": _clock(event.get("created_at"), "EVENT_CREATED_AT").isoformat(),
        "payload": payload,
    }


def publish_pending(
    conn: Any,
    *,
    relay_root: Path,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Export pending outbox events to an immutable, atomically written spool."""
    if type(limit) is not int or not 1 <= limit <= MAX_BATCH:
        raise DecisionContextRelayRejected("RELAY_BATCH_LIMIT_INVALID")
    events_dir, _receipts_dir = _directories(relay_root)
    outcomes: list[dict[str, Any]] = []
    for event in medallion_decision_context.pending_outbox(conn, limit=limit):
        bundle_id = str(event["bundle_id"])
        record = medallion_decision_context.read(conn, bundle_id=bundle_id)
        document = _event_document(event, record["payload"])
        path = events_dir / f"{event['event_id']}.json"
        created = _atomic_write(path, _canonical(document))
        outcomes.append(
            {
                "event_id": event["event_id"],
                "bundle_id": bundle_id,
                "status": "EXPORTED" if created else "ALREADY_EXPORTED",
                "decision_eligibility_asserted": False,
            }
        )
    return outcomes


def initialize_inbox(conn: Any) -> None:
    """Initialize the paper_loop-owned durable context inbox."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS decision_context_inbox (
            event_id VARCHAR PRIMARY KEY,
            bundle_id VARCHAR NOT NULL UNIQUE,
            symbol VARCHAR NOT NULL,
            publication_seq BIGINT NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            payload_json JSON NOT NULL,
            received_at TIMESTAMPTZ NOT NULL,
            receiver_id VARCHAR NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL
                CHECK (decision_eligibility_asserted = FALSE)
        )
        """
    )


def _read_event(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise DecisionContextRelayRejected("RELAY_EVENT_FILE_INVALID")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DecisionContextRelayRejected("RELAY_EVENT_JSON_INVALID") from exc
    if not isinstance(document, dict):
        raise DecisionContextRelayRejected("RELAY_EVENT_DOCUMENT_INVALID")
    if (
        document.get("schema_version") != SCHEMA_VERSION
        or document.get("event_type") != EVENT_TYPE
        or document.get("event_id") != path.stem
        or document.get("bundle_id") != document.get("event_id")
    ):
        raise DecisionContextRelayRejected("RELAY_EVENT_ENVELOPE_INVALID")
    _event_document(document, document.get("payload", {}))
    return document


def _receipt_document(
    *,
    event_id: str,
    bundle_id: str,
    payload_sha256: str,
    received_at: datetime,
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "receipt_type": "decision_context.received",
        "event_id": event_id,
        "bundle_id": bundle_id,
        "payload_sha256": payload_sha256,
        "receiver_id": RECEIVER_ID,
        "received_at": received_at.astimezone(UTC).isoformat(),
        "decision_eligibility_asserted": False,
    }


def consume_pending(
    conn: Any,
    *,
    relay_root: Path,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Persist event payloads in decisions.duckdb before emitting receipts."""
    if type(limit) is not int or not 1 <= limit <= MAX_BATCH:
        raise DecisionContextRelayRejected("RELAY_BATCH_LIMIT_INVALID")
    events_dir, receipts_dir = _directories(relay_root)
    initialize_inbox(conn)
    outcomes: list[dict[str, Any]] = []
    paths = sorted(events_dir.glob("*.json"), key=lambda item: item.name)
    new_receipts = 0
    for path in paths:
        document = _read_event(path)
        event_id = str(document["event_id"])
        receipt_path = receipts_dir / f"{event_id}.json"
        payload_json = _canonical(document["payload"]).decode("utf-8")
        metadata = (
            document["bundle_id"],
            document["symbol"],
            document["publication_seq"],
            document["payload_sha256"],
            payload_json,
        )
        existing = conn.execute(
            """
            SELECT bundle_id,symbol,publication_seq,payload_sha256,
                   CAST(payload_json AS VARCHAR),received_at,receiver_id,
                   decision_eligibility_asserted
            FROM decision_context_inbox WHERE event_id=?
            """,
            [event_id],
        ).fetchone()
        if receipt_path.exists():
            if receipt_path.is_symlink() or not receipt_path.is_file() or existing is None:
                raise DecisionContextRelayRejected("RELAY_EXISTING_RECEIPT_WITHOUT_DURABLE_INBOX")
            try:
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise DecisionContextRelayRejected("RELAY_EXISTING_RECEIPT_INVALID") from exc
            if (
                not isinstance(receipt, dict)
                or receipt.get("schema_version") != SCHEMA_VERSION
                or receipt.get("receipt_type") != "decision_context.received"
                or receipt.get("event_id") != event_id
                or receipt.get("bundle_id") != document["bundle_id"]
                or receipt.get("payload_sha256") != document["payload_sha256"]
                or receipt.get("receiver_id") != RECEIVER_ID
                or receipt.get("decision_eligibility_asserted") is not False
                or receipt.get("received_at") != existing[5].astimezone(UTC).isoformat()
                or tuple(existing[:5]) != metadata
                or existing[6] != RECEIVER_ID
                or existing[7] is not False
            ):
                raise DecisionContextRelayRejected("RELAY_EXISTING_RECEIPT_CONFLICT")
            outcomes.append(
                {
                    "event_id": event_id,
                    "bundle_id": document["bundle_id"],
                    "status": "ALREADY_RECEIVED",
                    "receipt_status": "ALREADY_WRITTEN",
                    "decision_eligibility_asserted": False,
                }
            )
            continue
        if new_receipts >= limit:
            break
        if existing is None:
            received_at = datetime.now(UTC)
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(
                    """
                    INSERT INTO decision_context_inbox
                        (event_id,bundle_id,symbol,publication_seq,payload_sha256,
                         payload_json,received_at,receiver_id,decision_eligibility_asserted)
                    VALUES (?,?,?,?,?,?,?,'paper_loop',FALSE)
                    """,
                    [event_id, *metadata[:4], metadata[4], received_at],
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            status = "RECEIVED"
        else:
            if tuple(existing[:5]) != metadata or existing[6] != RECEIVER_ID or existing[7] is not False:
                raise DecisionContextRelayRejected("RELAY_INBOX_IDEMPOTENCY_CONFLICT")
            received_at = existing[5]
            status = "ALREADY_RECEIVED"
        receipt = _receipt_document(
            event_id=event_id,
            bundle_id=str(document["bundle_id"]),
            payload_sha256=str(document["payload_sha256"]),
            received_at=received_at,
        )
        _atomic_write(receipts_dir / f"{event_id}.json", _canonical(receipt))
        new_receipts += 1
        outcomes.append(
            {
                "event_id": event_id,
                "bundle_id": document["bundle_id"],
                "status": status,
                "receipt_status": "WRITTEN",
                "decision_eligibility_asserted": False,
            }
        )
    return outcomes


def reconcile_receipts(
    conn: Any,
    *,
    relay_root: Path,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Mark source outbox rows delivered only after matching durable receipts exist."""
    if type(limit) is not int or not 1 <= limit <= MAX_BATCH:
        raise DecisionContextRelayRejected("RELAY_BATCH_LIMIT_INVALID")
    _events_dir, receipts_dir = _directories(relay_root)
    outcomes: list[dict[str, Any]] = []
    paths = sorted(receipts_dir.glob("*.json"), key=lambda item: item.name)
    newly_delivered = 0
    for path in paths:
        if path.is_symlink() or not path.is_file():
            outcomes.append({"status": "REJECTED", "reason": "RELAY_RECEIPT_FILE_INVALID"})
            continue
        try:
            receipt = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(receipt, dict):
                raise DecisionContextRelayRejected("RELAY_RECEIPT_DOCUMENT_INVALID")
            event_id = receipt.get("event_id")
            bundle_id = receipt.get("bundle_id")
            payload_sha = receipt.get("payload_sha256")
            received_at = _clock(receipt.get("received_at"), "RECEIPT_RECEIVED_AT")
            if (
                receipt.get("schema_version") != SCHEMA_VERSION
                or receipt.get("receipt_type") != "decision_context.received"
                or receipt.get("receiver_id") != RECEIVER_ID
                or receipt.get("decision_eligibility_asserted") is not False
                or not _pin(event_id)
                or event_id != path.stem
                or event_id != bundle_id
                or not _pin(payload_sha)
            ):
                raise DecisionContextRelayRejected("RELAY_RECEIPT_ENVELOPE_INVALID")
            row = conn.execute(
                """
                SELECT bundle_id,payload_sha256,status
                FROM medallion_audit.decision_context_outbox WHERE event_id=?
                """,
                [event_id],
            ).fetchone()
            if row is None or row[0] != bundle_id or row[1] != payload_sha:
                raise DecisionContextRelayRejected("RELAY_RECEIPT_DOES_NOT_MATCH_OUTBOX")
            if row[2] == "DELIVERED":
                status = "ALREADY_DELIVERED"
            elif row[2] == "PENDING":
                if newly_delivered >= limit:
                    break
                conn.execute(
                    """
                    UPDATE medallion_audit.decision_context_outbox
                    SET status='DELIVERED',delivered_at=?
                    WHERE event_id=? AND status='PENDING'
                    """,
                    [received_at, event_id],
                )
                status = "DELIVERED"
                newly_delivered += 1
            else:
                raise DecisionContextRelayRejected("RELAY_OUTBOX_STATUS_INVALID")
            outcomes.append(
                {
                    "event_id": event_id,
                    "bundle_id": bundle_id,
                    "status": status,
                    "decision_eligibility_asserted": False,
                }
            )
        except (DecisionContextRelayRejected, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            outcomes.append({"status": "REJECTED", "reason": str(exc)[:240], "file": path.name})
    return outcomes



def read_received_context(
    *,
    relay_root: Path,
    bundle_id: str,
) -> dict[str, Any] | None:
    """Read one exact receipt-confirmed context without scanning relay history."""
    if not _pin(bundle_id):
        raise DecisionContextRelayRejected("RELAY_READ_BUNDLE_ID_INVALID")
    root = relay_root.expanduser()
    if root.is_symlink():
        raise DecisionContextRelayRejected("RELAY_ROOT_MUST_NOT_BE_SYMLINK")
    if not root.exists():
        return None
    if not root.is_dir():
        raise DecisionContextRelayRejected("RELAY_ROOT_INVALID")
    events_dir = root / "events"
    receipts_dir = root / "receipts"
    for directory in (events_dir, receipts_dir):
        if directory.is_symlink():
            raise DecisionContextRelayRejected("RELAY_DIRECTORY_MUST_NOT_BE_SYMLINK")
        if not directory.exists():
            return None
        if not directory.is_dir():
            raise DecisionContextRelayRejected("RELAY_DIRECTORY_INVALID")
    event_path = events_dir / f"{bundle_id}.json"
    receipt_path = receipts_dir / f"{bundle_id}.json"
    if event_path.is_symlink() or receipt_path.is_symlink():
        raise DecisionContextRelayRejected("RELAY_EVENT_OR_RECEIPT_MUST_NOT_BE_SYMLINK")
    if not event_path.exists() or not receipt_path.exists():
        return None
    event = _read_event(event_path)
    if event.get("bundle_id") != bundle_id:
        raise DecisionContextRelayRejected("RELAY_EVENT_BUNDLE_ID_MISMATCH")
    if receipt_path.is_symlink() or not receipt_path.is_file():
        raise DecisionContextRelayRejected("RELAY_RECEIPT_FILE_INVALID")
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DecisionContextRelayRejected("RELAY_RECEIPT_JSON_INVALID") from exc
    if (
        not isinstance(receipt, dict)
        or receipt.get("schema_version") != SCHEMA_VERSION
        or receipt.get("receipt_type") != "decision_context.received"
        or receipt.get("event_id") != event["event_id"]
        or receipt.get("bundle_id") != bundle_id
        or receipt.get("payload_sha256") != event["payload_sha256"]
        or receipt.get("receiver_id") != RECEIVER_ID
        or receipt.get("decision_eligibility_asserted") is not False
    ):
        raise DecisionContextRelayRejected("RELAY_RECEIPT_EVENT_MISMATCH")
    received_at = _clock(receipt.get("received_at"), "RECEIPT_RECEIVED_AT")
    return {
        "event_id": event["event_id"],
        "bundle_id": bundle_id,
        "symbol": event["symbol"],
        "publication_seq": event["publication_seq"],
        "payload_sha256": event["payload_sha256"],
        "created_at": event["created_at"],
        "received_at": received_at.isoformat(),
        "payload": event["payload"],
        "decision_eligibility_asserted": False,
    }


def read_received_contexts(
    *,
    relay_root: Path,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Read receipt-confirmed contexts for read-only consumers.

    This function never creates directories, opens DuckDB, or mutates relay
    files. A context is visible only after paper_loop has committed its inbox
    row and written the matching durable receipt.
    """
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise DecisionContextRelayRejected("RELAY_READ_LIMIT_INVALID")
    root = relay_root.expanduser()
    if root.is_symlink():
        raise DecisionContextRelayRejected("RELAY_ROOT_MUST_NOT_BE_SYMLINK")
    if not root.exists():
        return []
    if not root.is_dir():
        raise DecisionContextRelayRejected("RELAY_ROOT_INVALID")
    events_dir = root / "events"
    receipts_dir = root / "receipts"
    for directory in (events_dir, receipts_dir):
        if directory.is_symlink():
            raise DecisionContextRelayRejected("RELAY_DIRECTORY_MUST_NOT_BE_SYMLINK")
        if not directory.exists():
            return []
        if not directory.is_dir():
            raise DecisionContextRelayRejected("RELAY_DIRECTORY_INVALID")
    event_paths = list(islice(events_dir.glob("*.json"), MAX_BATCH + 1))
    if len(event_paths) > MAX_BATCH:
        raise DecisionContextRelayRejected("RELAY_READ_EVENT_LIMIT_EXCEEDED")
    records: list[dict[str, Any]] = []
    for event_path in sorted(event_paths, key=lambda item: item.name):
        event = _read_event(event_path)
        receipt_path = receipts_dir / f"{event['event_id']}.json"
        if not receipt_path.exists():
            continue
        if receipt_path.is_symlink() or not receipt_path.is_file():
            raise DecisionContextRelayRejected("RELAY_RECEIPT_FILE_INVALID")
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise DecisionContextRelayRejected("RELAY_RECEIPT_JSON_INVALID") from exc
        if (
            not isinstance(receipt, dict)
            or receipt.get("schema_version") != SCHEMA_VERSION
            or receipt.get("receipt_type") != "decision_context.received"
            or receipt.get("event_id") != event["event_id"]
            or receipt.get("bundle_id") != event["bundle_id"]
            or receipt.get("payload_sha256") != event["payload_sha256"]
            or receipt.get("receiver_id") != RECEIVER_ID
            or receipt.get("decision_eligibility_asserted") is not False
        ):
            raise DecisionContextRelayRejected("RELAY_RECEIPT_EVENT_MISMATCH")
        received_at = _clock(receipt.get("received_at"), "RECEIPT_RECEIVED_AT")
        records.append(
            {
                "event_id": event["event_id"],
                "bundle_id": event["bundle_id"],
                "symbol": event["symbol"],
                "publication_seq": event["publication_seq"],
                "payload_sha256": event["payload_sha256"],
                "created_at": event["created_at"],
                "received_at": received_at.isoformat(),
                "payload": event["payload"],
                "decision_eligibility_asserted": False,
            }
        )
    records.sort(key=lambda item: item["received_at"], reverse=True)
    return records[:limit]

"""Verify a real six-family context through the durable paper-loop receipt.

This command is read-only. It does not run builders, create schemas, publish
contexts, consume relay events, or repair outbox state.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform import json_codec, medallion_decision_context, medallion_decision_context_relay


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False)


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"ACCEPTANCE_{field}_CLOCK_INVALID")
    return value.astimezone(UTC)


def verify_inbox_receipt(
    decisions_conn: Any,
    *,
    record: dict[str, Any],
) -> dict[str, Any]:
    """Require an exact durable inbox row matching the receipt-confirmed event."""
    event_id = record.get("event_id")
    bundle_id = record.get("bundle_id")
    payload = record.get("payload")
    payload_sha256 = record.get("payload_sha256")
    if (
        not isinstance(event_id, str)
        or event_id != bundle_id
        or not isinstance(payload, dict)
        or not isinstance(payload_sha256, str)
        or payload.get("decision_eligibility_asserted") is not False
    ):
        raise ValueError("ACCEPTANCE_RELAY_RECORD_INVALID")
    rows = decisions_conn.execute(
        """
        SELECT bundle_id,symbol,publication_seq,payload_sha256,
               CAST(payload_json AS VARCHAR),received_at,receiver_id,
               decision_eligibility_asserted
        FROM decision_context_inbox WHERE event_id=?
        """,
        [event_id],
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("ACCEPTANCE_DURABLE_INBOX_ROW_MISSING_OR_AMBIGUOUS")
    row = rows[0]
    expected_payload = _canonical(payload)
    receipt_clock = _clock(record.get("received_at"), "RECEIPT_RECEIVED_AT")
    if (
        row[0] != bundle_id
        or row[1] != record.get("symbol")
        or row[2] != record.get("publication_seq")
        or row[3] != payload_sha256
        or row[4] != expected_payload
        or _clock(row[5], "INBOX_RECEIVED_AT") != receipt_clock
        or row[6] != medallion_decision_context_relay.RECEIVER_ID
        or row[7] is not False
    ):
        raise ValueError("ACCEPTANCE_INBOX_RECEIPT_MISMATCH")
    return {
        "event_id": event_id,
        "bundle_id": bundle_id,
        "payload_sha256": payload_sha256,
        "received_at": receipt_clock.isoformat(),
        "receiver_id": row[6],
        "decision_eligibility_asserted": False,
    }


def verify(
    *,
    medallion_db: Path,
    decisions_db: Path,
    relay_root: Path,
    symbol: str,
) -> dict[str, Any]:
    """Verify current published head, all six source-pinned members and receipt."""
    for path, label in (
        (medallion_db, "MEDALLION"),
        (decisions_db, "DECISIONS"),
    ):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"ACCEPTANCE_{label}_DATABASE_MISSING_OR_UNSAFE")
    if relay_root.is_symlink() or not relay_root.is_dir():
        raise ValueError("ACCEPTANCE_RELAY_ROOT_MISSING_OR_UNSAFE")

    medallion_conn = duckdb.connect(str(medallion_db), read_only=True)
    try:
        head = medallion_decision_context.read_head(medallion_conn, symbol=symbol)
        payload = head["payload"]
        if (
            head["decision_eligibility_asserted"] is not False
            or payload.get("decision_eligibility_asserted") is not False
            or set(head["members"]) != set(medallion_decision_context.MEMBER_KEYS)
            or any(
                head["members"][family].get("decision_eligibility_asserted") is not False
                for family in medallion_decision_context.MEMBER_KEYS
            )
        ):
            raise ValueError("ACCEPTANCE_SIX_FAMILY_CONTEXT_SAFETY_OR_MEMBERSHIP_INVALID")
        outbox_rows = medallion_conn.execute(
            """
            SELECT event_id,bundle_id,publication_seq,payload_sha256,status,delivered_at
            FROM medallion_audit.decision_context_outbox WHERE event_id=?
            """,
            [head["bundle_id"]],
        ).fetchall()
        if len(outbox_rows) != 1:
            raise ValueError("ACCEPTANCE_OUTBOX_ROW_MISSING_OR_AMBIGUOUS")
        outbox = outbox_rows[0]
        if (
            outbox[0] != head["bundle_id"]
            or outbox[1] != head["bundle_id"]
            or outbox[2] != head["publication_seq"]
            or outbox[3] != head["payload_sha256"]
            or outbox[4] != "DELIVERED"
            or outbox[5] is None
        ):
            raise ValueError("ACCEPTANCE_OUTBOX_NOT_RECEIPT_RECONCILED")
    finally:
        medallion_conn.close()

    relay_record = medallion_decision_context_relay.read_received_context(
        relay_root=relay_root,
        bundle_id=str(head["bundle_id"]),
    )
    if relay_record is None or relay_record.get("symbol") != symbol:
        raise ValueError("ACCEPTANCE_MATCHING_DURABLE_RELAY_RECEIPT_MISSING_OR_AMBIGUOUS")
    if (
        relay_record.get("payload_sha256") != head["payload_sha256"]
        or relay_record.get("publication_seq") != head["publication_seq"]
        or relay_record.get("decision_eligibility_asserted") is not False
        or _clock(outbox[5], "OUTBOX_DELIVERED_AT") != _clock(relay_record.get("received_at"), "RELAY_RECEIVED_AT")
    ):
        raise ValueError("ACCEPTANCE_RELAY_OUTBOX_RECEIPT_MISMATCH")

    decisions_conn = duckdb.connect(str(decisions_db), read_only=True)
    try:
        inbox = verify_inbox_receipt(decisions_conn, record=relay_record)
    finally:
        decisions_conn.close()

    return {
        "status": "ACCEPTED",
        "symbol": symbol,
        "bundle_id": head["bundle_id"],
        "publication_seq": head["publication_seq"],
        "market_as_of": _clock(head["market_as_of"], "MARKET_AS_OF").isoformat(),
        "knowledge_cutoff": _clock(head["knowledge_cutoff"], "KNOWLEDGE_CUTOFF").isoformat(),
        "member_families": list(medallion_decision_context.MEMBER_KEYS),
        "member_build_ids": {
            family: head["members"][family]["build_id"] for family in medallion_decision_context.MEMBER_KEYS
        },
        "payload_sha256": head["payload_sha256"],
        "outbox_status": outbox[4],
        "inbox_receipt": inbox,
        "decision_eligibility_asserted": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--medallion-db", type=Path, required=True)
    parser.add_argument("--decisions-db", type=Path, required=True)
    parser.add_argument("--relay-root", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(
            medallion_db=args.medallion_db,
            decisions_db=args.decisions_db,
            relay_root=args.relay_root,
            symbol=args.symbol,
        )
    except Exception as exc:  # noqa: BLE001
        print(
            json_codec.dumps_pretty(
                {"status": "BLOCKED", "reason": f"{type(exc).__name__}:{str(exc)[:240]}"},
                sort_keys=False,
                indent=None,
            )
        )
        return 2
    print(json_codec.dumps_pretty(result, sort_keys=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

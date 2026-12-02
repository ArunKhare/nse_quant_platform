"""At-least-once decision-context outbox relay tests."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform import medallion_decision_context as context
from nse_quant.data_platform import medallion_decision_context_relay as relay


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _sha(value: object) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _fixture(
    tmp_path: Path,
) -> tuple[Any, Any, Path, dict[str, Any], dict[str, Any]]:
    source = duckdb.connect(":memory:")
    source.execute("CREATE SCHEMA medallion_audit")
    source.execute(
        """
        CREATE TABLE medallion_audit.decision_context_outbox (
            event_id VARCHAR PRIMARY KEY, bundle_id VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL, publication_seq BIGINT NOT NULL,
            payload_sha256 VARCHAR NOT NULL, status VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL, delivered_at TIMESTAMPTZ
        )
        """
    )
    decisions = duckdb.connect(":memory:")
    relay.initialize_inbox(decisions)
    root = tmp_path / "decision_context_relay"
    payload = {
        "version": "medallion-decision-context@1",
        "symbol": "NIFTY",
        "instrument": "NSE:NIFTY",
        "instrument_token": 256265,
        "market_as_of": "2026-12-02T08:00:00+00:00",
        "knowledge_cutoff": "2026-12-02T08:00:00+00:00",
        "feature_set_version": "nse-decision-context-v1",
        "members": {
            family: {
                "build_id": str(index) * 64,
                "market_as_of": "2026-12-02T08:00:00+00:00",
                "knowledge_cutoff": "2026-12-02T08:00:00+00:00",
            }
            for index, family in enumerate(context.MEMBER_KEYS, start=1)
        },
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
    }
    bundle_id = "a" * 64
    event = {
        "event_id": bundle_id,
        "bundle_id": bundle_id,
        "symbol": "NIFTY",
        "publication_seq": 1,
        "payload_sha256": _sha(payload),
        "created_at": datetime.now(UTC),
    }
    source.execute(
        "INSERT INTO medallion_audit.decision_context_outbox VALUES (?,?,?,?,?,'PENDING',?,NULL)",
        [
            bundle_id,
            bundle_id,
            "NIFTY",
            1,
            event["payload_sha256"],
            event["created_at"],
        ],
    )
    return source, decisions, root, event, payload


def _patch_source(
    monkeypatch: pytest.MonkeyPatch,
    event: dict[str, Any],
    payload: dict[str, Any],
) -> None:
    monkeypatch.setattr(
        context,
        "pending_outbox",
        lambda _conn, limit=100: [event][:limit],
    )
    monkeypatch.setattr(
        context,
        "read",
        lambda _conn, bundle_id: {
            "bundle_id": bundle_id,
            "payload": payload,
            "payload_sha256": event["payload_sha256"],
        },
    )


def test_outbox_relay_exports_consumes_and_acknowledges_durably(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        exported = relay.publish_pending(source, relay_root=root)
        assert exported[0]["status"] == "EXPORTED"
        assert relay.publish_pending(source, relay_root=root)[0]["status"] == "ALREADY_EXPORTED"

        received = relay.consume_pending(decisions, relay_root=root)
        assert received[0]["status"] == "RECEIVED"
        assert received[0]["receipt_status"] == "WRITTEN"
        stored = decisions.execute(
            """
            SELECT event_id,bundle_id,payload_sha256,decision_eligibility_asserted
            FROM decision_context_inbox
            """
        ).fetchone()
        assert stored == (
            event["event_id"],
            event["bundle_id"],
            event["payload_sha256"],
            False,
        )

        reconciled = relay.reconcile_receipts(source, relay_root=root)
        assert reconciled[0]["status"] == "DELIVERED"
        assert source.execute(
            "SELECT status,delivered_at IS NOT NULL FROM medallion_audit.decision_context_outbox"
        ).fetchone() == ("DELIVERED", True)

        assert relay.consume_pending(decisions, relay_root=root)[0]["status"] == "ALREADY_RECEIVED"
        assert relay.reconcile_receipts(source, relay_root=root)[0]["status"] == "ALREADY_DELIVERED"
    finally:
        source.close()
        decisions.close()


def test_relay_ack_is_not_written_before_decisions_inbox_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        original = relay._atomic_write

        def fail_receipt(path: Path, content: bytes) -> bool:
            if path.parent.name == "receipts":
                raise OSError("simulated receipt spool interruption")
            return original(path, content)

        monkeypatch.setattr(relay, "_atomic_write", fail_receipt)
        with pytest.raises(OSError, match="simulated receipt spool interruption"):
            relay.consume_pending(decisions, relay_root=root)
        assert decisions.execute("SELECT count(*) FROM decision_context_inbox").fetchone() == (1,)
        assert not list((root / "receipts").glob("*.json"))

        monkeypatch.setattr(relay, "_atomic_write", original)
        retried = relay.consume_pending(decisions, relay_root=root)
        assert retried[0]["status"] == "ALREADY_RECEIVED"
        assert len(list((root / "receipts").glob("*.json"))) == 1
    finally:
        source.close()
        decisions.close()


def test_relay_rejects_tampered_payload_and_mismatched_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        event_path = root / "events" / f"{event['event_id']}.json"
        document = json.loads(event_path.read_text(encoding="utf-8"))
        document["payload"]["symbol"] = "BANKNIFTY"
        event_path.write_bytes(_canonical(document))
        with pytest.raises(relay.DecisionContextRelayRejected, match="PAYLOAD_DIGEST_MISMATCH"):
            relay.consume_pending(decisions, relay_root=root)
        assert decisions.execute("SELECT count(*) FROM decision_context_inbox").fetchone() == (0,)

        receipt_dir = root / "receipts"
        receipt_dir.mkdir(parents=True, exist_ok=True)
        receipt = {
            "schema_version": relay.SCHEMA_VERSION,
            "receipt_type": "decision_context.received",
            "event_id": event["event_id"],
            "bundle_id": event["bundle_id"],
            "payload_sha256": "b" * 64,
            "receiver_id": relay.RECEIVER_ID,
            "received_at": datetime.now(UTC).isoformat(),
            "decision_eligibility_asserted": False,
        }
        (receipt_dir / f"{event['event_id']}.json").write_bytes(_canonical(receipt))
        rejected = relay.reconcile_receipts(source, relay_root=root)
        assert rejected[0]["status"] == "REJECTED"
        assert source.execute(
            "SELECT status FROM medallion_audit.decision_context_outbox"
        ).fetchone() == ("PENDING",)
    finally:
        source.close()
        decisions.close()


def test_read_received_contexts_exposes_only_receipt_confirmed_contexts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        assert relay.read_received_contexts(relay_root=root) == []
        relay.consume_pending(decisions, relay_root=root)
        contexts = relay.read_received_contexts(relay_root=root)
        assert len(contexts) == 1
        assert contexts[0]["bundle_id"] == event["bundle_id"]
        assert contexts[0]["payload"] == payload
        assert contexts[0]["decision_eligibility_asserted"] is False
    finally:
        source.close()
        decisions.close()


def test_read_received_contexts_rejects_receipt_digest_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        receipt_path = root / "receipts" / f"{event['event_id']}.json"
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        receipt["payload_sha256"] = "b" * 64
        receipt_path.write_bytes(_canonical(receipt))
        with pytest.raises(relay.DecisionContextRelayRejected, match="RECEIPT_EVENT_MISMATCH"):
            relay.read_received_contexts(relay_root=root)
    finally:
        source.close()
        decisions.close()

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


def _age_delivered_pair(
    source: Any,
    root: Path,
    event: dict[str, Any],
    *,
    event_age_days: int = 45,
    receipt_age_days: int = 40,
) -> tuple[Path, Path]:
    from datetime import timedelta

    event_path = root / "events" / f"{event['event_id']}.json"
    receipt_path = root / "receipts" / f"{event['event_id']}.json"
    event_time = datetime.now(UTC) - timedelta(days=event_age_days)
    event_doc = json.loads(event_path.read_text(encoding="utf-8"))
    event_doc["created_at"] = event_time.isoformat()
    event_path.write_bytes(_canonical(event_doc))
    receipt_time = datetime.now(UTC) - timedelta(days=receipt_age_days)
    receipt_doc = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt_doc["received_at"] = receipt_time.isoformat()
    receipt_path.write_bytes(_canonical(receipt_doc))
    source.execute(
        "UPDATE medallion_audit.decision_context_outbox "
        "SET status='DELIVERED', created_at=?, delivered_at=? WHERE event_id=?",
        [event_time, receipt_time, event["event_id"]],
    )
    return event_path, receipt_path


def test_relay_archive_compacts_only_old_delivered_pairs_after_manifest_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from nse_quant.data_platform import medallion_decision_context_retention as retention

    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        relay.reconcile_receipts(source, relay_root=root)
        event_path, receipt_path = _age_delivered_pair(source, root, event)

        outcomes = retention.archive_and_compact(source, relay_root=root)
        assert outcomes[0]["status"] == "ARCHIVED_AND_COMPACTED"
        assert not event_path.exists()
        assert not receipt_path.exists()
        archive_root = root / "archive"
        manifest_path = archive_root / outcomes[0]["manifest_path"]
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["policy_id"] == retention.RETENTION_POLICY_ID
        assert manifest["archive_retention"] == "indefinite"
        entry = manifest["entries"][0]
        for key in ("event_archive", "receipt_archive"):
            archived = archive_root / entry[key]["path"]
            assert archived.is_file()
            assert hashlib.sha256(archived.read_bytes()).hexdigest() == entry[key]["sha256"]
        assert source.execute(
            "SELECT status FROM medallion_audit.decision_context_outbox"
        ).fetchone() == ("DELIVERED",)
        assert decisions.execute("SELECT count(*) FROM decision_context_inbox").fetchone() == (1,)
        assert retention.archive_and_compact(source, relay_root=root) == []
    finally:
        source.close()
        decisions.close()


def test_relay_archive_keeps_unacknowledged_and_fresh_receipt_pairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import timedelta

    from nse_quant.data_platform import medallion_decision_context_retention as retention

    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        event_path = root / "events" / f"{event['event_id']}.json"
        event_doc = json.loads(event_path.read_text(encoding="utf-8"))
        event_doc["created_at"] = (datetime.now(UTC) - timedelta(days=60)).isoformat()
        event_path.write_bytes(_canonical(event_doc))
        assert retention.archive_and_compact(source, relay_root=root) == []
        assert event_path.exists()

        relay.consume_pending(decisions, relay_root=root)
        relay.reconcile_receipts(source, relay_root=root)
        # The receipt is recent even though the event itself is older than retention.
        assert retention.archive_and_compact(source, relay_root=root) == []
        assert event_path.exists()
        assert (root / "receipts" / f"{event['event_id']}.json").exists()
    finally:
        source.close()
        decisions.close()


def test_relay_archive_failure_before_manifest_never_deletes_hot_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from nse_quant.data_platform import medallion_decision_context_retention as retention

    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        relay.reconcile_receipts(source, relay_root=root)
        event_path, receipt_path = _age_delivered_pair(source, root, event)
        original = retention._write_manifest

        def fail_manifest(*args: Any, **kwargs: Any) -> tuple[Path, str]:
            raise OSError("manifest write interrupted")

        monkeypatch.setattr(retention, "_write_manifest", fail_manifest)
        with pytest.raises(OSError, match="manifest write interrupted"):
            retention.archive_and_compact(source, relay_root=root)
        assert event_path.exists()
        assert receipt_path.exists()

        monkeypatch.setattr(retention, "_write_manifest", original)
        result = retention.archive_and_compact(source, relay_root=root)
        assert result[0]["status"] == "ARCHIVED_AND_COMPACTED"
    finally:
        source.close()
        decisions.close()


def test_relay_archive_rejects_outbox_receipt_clock_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import timedelta

    from nse_quant.data_platform import medallion_decision_context_retention as retention

    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        relay.reconcile_receipts(source, relay_root=root)
        event_path, receipt_path = _age_delivered_pair(source, root, event)
        source.execute(
            "UPDATE medallion_audit.decision_context_outbox SET delivered_at=?",
            [datetime.now(UTC) - timedelta(days=39)],
        )
        assert retention.archive_and_compact(source, relay_root=root) == []
        assert event_path.exists()
        assert receipt_path.exists()
    finally:
        source.close()
        decisions.close()


def test_relay_archive_recovers_hot_file_left_by_interrupted_pair_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from nse_quant.data_platform import medallion_decision_context_retention as retention

    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        relay.reconcile_receipts(source, relay_root=root)
        event_path, receipt_path = _age_delivered_pair(source, root, event)
        original_unlink = Path.unlink
        interrupted = {"value": False}

        def interrupt_second_unlink(path: Path, *args: Any, **kwargs: Any) -> None:
            if path == receipt_path and not interrupted["value"]:
                interrupted["value"] = True
                raise OSError("simulated process interruption")
            original_unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", interrupt_second_unlink)
        with pytest.raises(OSError, match="simulated process interruption"):
            retention.archive_and_compact(source, relay_root=root)
        assert not event_path.exists()
        assert receipt_path.exists()

        monkeypatch.setattr(Path, "unlink", original_unlink)
        recovered = retention.archive_and_compact(source, relay_root=root)
        assert recovered[0]["status"] == "ARCHIVED_RESIDUE_CLEANED"
        assert not receipt_path.exists()
    finally:
        source.close()
        decisions.close()


def test_read_received_context_resolves_exact_bundle_without_scanning_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        relay.publish_pending(source, relay_root=root)
        assert relay.read_received_context(relay_root=root, bundle_id=event["bundle_id"]) is None
        relay.consume_pending(decisions, relay_root=root)
        events_dir = root / "events"
        for index in range(1001):
            (events_dir / f"{index:064x}.json").write_text("not-json", encoding="utf-8")
        record = relay.read_received_context(relay_root=root, bundle_id=event["bundle_id"])
        assert record is not None
        assert record["bundle_id"] == event["bundle_id"]
        assert record["payload"] == payload
        assert record["decision_eligibility_asserted"] is False
    finally:
        source.close()
        decisions.close()


def test_read_received_context_rejects_invalid_bundle_id_and_tampered_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, decisions, root, event, payload = _fixture(tmp_path)
    _patch_source(monkeypatch, event, payload)
    try:
        with pytest.raises(relay.DecisionContextRelayRejected, match="READ_BUNDLE_ID_INVALID"):
            relay.read_received_context(relay_root=root, bundle_id="../unsafe")
        relay.publish_pending(source, relay_root=root)
        relay.consume_pending(decisions, relay_root=root)
        receipt_path = root / "receipts" / f"{event['event_id']}.json"
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        receipt["payload_sha256"] = "b" * 64
        receipt_path.write_bytes(_canonical(receipt))
        with pytest.raises(relay.DecisionContextRelayRejected, match="RECEIPT_EVENT_MISMATCH"):
            relay.read_received_context(relay_root=root, bundle_id=event["bundle_id"])
    finally:
        source.close()
        decisions.close()

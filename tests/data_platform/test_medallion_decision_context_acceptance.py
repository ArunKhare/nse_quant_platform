from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import duckdb
import pytest

from scripts.inspect.verify_medallion_decision_context import verify_inbox_receipt


def _record() -> dict[str, Any]:
    payload = {
        "version": "medallion-decision-context@1",
        "symbol": "NIFTY",
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
        "members": {
            "spot_features": {"build_id": "1" * 64},
            "multi_timeframe": {"build_id": "2" * 64},
            "har_rv": {"build_id": "3" * 64},
            "vrp": {"build_id": "4" * 64},
            "institutional_regime": {"build_id": "5" * 64},
            "option_chain": {"build_id": "6" * 64},
        },
    }
    import hashlib
    import json

    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    received_at = datetime(2026, 12, 5, 9, 30, tzinfo=UTC)
    return {
        "event_id": "a" * 64,
        "bundle_id": "a" * 64,
        "symbol": "NIFTY",
        "publication_seq": 1,
        "payload_sha256": digest,
        "received_at": received_at.isoformat(),
        "payload": payload,
        "decision_eligibility_asserted": False,
    }


def _inbox(conn: Any, record: dict[str, Any]) -> None:
    import json

    conn.execute(
        """
        CREATE TABLE decision_context_inbox (
            event_id VARCHAR, bundle_id VARCHAR, symbol VARCHAR,
            publication_seq BIGINT, payload_sha256 VARCHAR, payload_json JSON,
            received_at TIMESTAMPTZ, receiver_id VARCHAR,
            decision_eligibility_asserted BOOLEAN
        )
        """
    )
    conn.execute(
        "INSERT INTO decision_context_inbox VALUES (?,?,?,?,?,?,?,'paper_loop',FALSE)",
        [
            record["event_id"],
            record["bundle_id"],
            record["symbol"],
            record["publication_seq"],
            record["payload_sha256"],
            json.dumps(record["payload"], sort_keys=True, separators=(",", ":")),
            datetime.fromisoformat(record["received_at"]),
        ],
    )


def test_acceptance_verifier_requires_exact_inbox_receipt_match() -> None:
    record = _record()
    conn = duckdb.connect(":memory:")
    try:
        _inbox(conn, record)
        result = verify_inbox_receipt(conn, record=record)
        assert result["bundle_id"] == record["bundle_id"]
        assert result["decision_eligibility_asserted"] is False
    finally:
        conn.close()


def test_acceptance_verifier_rejects_missing_inbox_receipt() -> None:
    record = _record()
    conn = duckdb.connect(":memory:")
    try:
        _inbox(conn, record)
        conn.execute("DELETE FROM decision_context_inbox")
        with pytest.raises(ValueError, match="ACCEPTANCE_DURABLE_INBOX_ROW_MISSING_OR_AMBIGUOUS"):
            verify_inbox_receipt(conn, record=record)
    finally:
        conn.close()


def test_acceptance_verifier_rejects_payload_digest_or_receipt_mismatch() -> None:
    record = _record()
    conn = duckdb.connect(":memory:")
    try:
        _inbox(conn, record)
        record["payload_sha256"] = "f" * 64
        with pytest.raises(ValueError, match="ACCEPTANCE_INBOX_RECEIPT_MISMATCH"):
            verify_inbox_receipt(conn, record=record)
    finally:
        conn.close()

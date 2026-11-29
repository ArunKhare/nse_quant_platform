"""Quack read-only serving for exact, point-in-time Gold feature bundles.

The Gold owner computes and verifies the bundle. This module only publishes that
immutable receipt into an isolated in-memory serving slot; it never opens a Gold
or operational database and never asserts decision eligibility.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from datetime import datetime
from typing import Any

from nse_quant.data_platform.decision_eligibility import (
    EligibilityRejected,
    validate_decision_eligibility,
)
from nse_quant.data_platform.gold_feature_retrieval import retrieve_gold_feature
from nse_quant.market_data.quack_snapshot_boundary import (
    GOLD_FEATURE_READ_SQL,
    QuackSnapshotSession,
    connect_reader,
    serve,
)

BUNDLE_VERSION = "gold_decision_bundle@1"
FEATURE_SET = "option_chain_features@1"
MAX_RECEIPT_BYTES = 1_048_576
RECEIPT_KEYS = frozenset({"status", "bundle", "bundle_sha256", "decision_eligibility_asserted"})
BUNDLE_KEYS = frozenset(
    {
        "version",
        "feature_set",
        "underlying",
        "as_of",
        "available_at",
        "feature_revision_id",
        "feature_context_sha256",
        "silver_revision_id",
        "silver_context_sha256",
        "bronze_pins",
        "feature",
        "decision_eligibility_asserted",
    }
)
BRONZE_PIN_KEYS = frozenset(
    {"snapshot_id", "capture_event_id", "envelope_hash", "recording_fingerprint", "source_label"}
)


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _strict_json(raw: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("GOLD_FEATURE_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("GOLD_FEATURE_NONFINITE_JSON")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def _pin(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _aware(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("GOLD_FEATURE_TIME_INVALID")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("GOLD_FEATURE_TIME_MUST_BE_AWARE")
    return parsed


def validate_gold_feature_receipt(receipt: object) -> tuple[dict[str, Any], bytes]:
    """Validate the exact retrieval receipt before it enters the serving slot."""
    if not isinstance(receipt, dict) or set(receipt) != RECEIPT_KEYS:
        raise ValueError("GOLD_FEATURE_RECEIPT_SCHEMA_MISMATCH")
    if (
        receipt["status"] != "FEATURE_AVAILABLE"
        or not _pin(receipt["bundle_sha256"])
    ):
        raise ValueError("GOLD_FEATURE_RECEIPT_NOT_SERVABLE")
    try:
        validate_decision_eligibility(
            contract_version=BUNDLE_VERSION,
            asserted=receipt["decision_eligibility_asserted"],
            evaluated_at=receipt["bundle"].get("as_of", ""),
        )
    except (EligibilityRejected, AttributeError) as exc:
        raise ValueError("GOLD_FEATURE_RECEIPT_NOT_SERVABLE") from exc
    bundle = receipt["bundle"]
    if not isinstance(bundle, dict) or set(bundle) != BUNDLE_KEYS:
        raise ValueError("GOLD_FEATURE_BUNDLE_SCHEMA_MISMATCH")
    if (
        bundle["version"] != BUNDLE_VERSION
        or bundle["feature_set"] != FEATURE_SET
        or not isinstance(bundle["underlying"], str)
        or not bundle["underlying"].strip()
    ):
        raise ValueError("GOLD_FEATURE_BUNDLE_NOT_SERVABLE")
    try:
        validate_decision_eligibility(
            contract_version=bundle["version"],
            asserted=bundle["decision_eligibility_asserted"],
            evaluated_at=bundle["as_of"],
        )
    except EligibilityRejected as exc:
        raise ValueError("GOLD_FEATURE_BUNDLE_NOT_SERVABLE") from exc
    for key in (
        "feature_revision_id",
        "feature_context_sha256",
        "silver_revision_id",
        "silver_context_sha256",
    ):
        if not _pin(bundle[key]):
            raise ValueError("GOLD_FEATURE_LINEAGE_PIN_INVALID")
    bronze = bundle["bronze_pins"]
    feature = bundle["feature"]
    if not isinstance(bronze, dict) or set(bronze) != BRONZE_PIN_KEYS:
        raise ValueError("GOLD_FEATURE_BRONZE_LINEAGE_INCOMPLETE")
    required_pins = ("snapshot_id", "capture_event_id", "envelope_hash", "recording_fingerprint")
    if not all(_pin(bronze[key]) for key in required_pins):
        raise ValueError("GOLD_FEATURE_BRONZE_PIN_INVALID")
    if not isinstance(bronze["source_label"], str) or not bronze["source_label"].strip():
        raise ValueError("GOLD_FEATURE_SOURCE_LABEL_REQUIRED")
    if (
        not isinstance(feature, dict)
        or feature.get("version") != FEATURE_SET
        or feature.get("underlying") != bundle["underlying"]
    ):
        raise ValueError("GOLD_FEATURE_RECORD_MISMATCH")
    try:
        validate_decision_eligibility(
            contract_version=FEATURE_SET,
            asserted=feature.get("decision_eligibility_asserted"),
            evaluated_at=bundle["as_of"],
        )
    except EligibilityRejected as exc:
        raise ValueError("GOLD_FEATURE_RECORD_MISMATCH") from exc
    as_of = _aware(bundle["as_of"])
    available_at = _aware(bundle["available_at"])
    if available_at > as_of:
        raise ValueError("GOLD_FEATURE_NOT_AVAILABLE_AS_OF")
    if hashlib.sha256(_canonical(bundle)).hexdigest() != receipt["bundle_sha256"]:
        raise ValueError("GOLD_FEATURE_BUNDLE_HASH_MISMATCH")
    raw = _canonical(receipt)
    if len(raw) > MAX_RECEIPT_BYTES:
        raise ValueError("GOLD_FEATURE_RECEIPT_SIZE")
    return bundle, raw


class GoldFeatureSnapshotPublisher:
    """Single process/thread owns a disposable in-memory Quack publisher DB."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("gold_feature_publisher_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError("gold_feature_publisher_thread_mismatch")

    def initialize(self) -> None:
        self._owned()
        self._connection.execute(
            "CREATE TABLE gold_feature_snapshot_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )

    def publish_from_gold(
        self, gold: Any, *, underlying: str, as_of: datetime
    ) -> str:
        """Retrieve and serve a verified point-in-time bundle from the Gold owner."""
        self._owned()
        receipt = retrieve_gold_feature(gold, underlying=underlying, as_of=as_of)
        if receipt.get("status") != "FEATURE_AVAILABLE":
            raise ValueError("GOLD_FEATURE_NOT_AVAILABLE")
        return self.publish(receipt)

    def publish(self, receipt: object) -> str:
        """Publish a receipt; callers should prefer publish_from_gold()."""
        self._owned()
        bundle, raw = validate_gold_feature_receipt(receipt)
        payload = raw.decode("utf-8")
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._connection.execute("DELETE FROM gold_feature_snapshot_slot")
            self._connection.execute(
                "INSERT INTO gold_feature_snapshot_slot VALUES (1, ?)", [payload]
            )
            rows = self._connection.execute(GOLD_FEATURE_READ_SQL).fetchmany(2)
            if len(rows) != 1 or rows[0][0] != payload:
                raise ValueError("GOLD_FEATURE_SNAPSHOT_READBACK_MISMATCH")
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        return hashlib.sha256(_canonical(bundle)).hexdigest()


def serve_gold_feature_snapshot(
    connection: Any, *, port: int, memory_limit: str = "512MB", threads: int = 2
) -> tuple[str, str]:
    """Serve only the fixed Gold feature slot query; no arbitrary SQL endpoint."""
    return serve(
        connection,
        port=port,
        memory_limit=memory_limit,
        threads=threads,
        service="gold_feature_snapshot",
    )


def connect_gold_feature_reader(uri: str, token: str) -> QuackSnapshotSession:
    """Open a process/thread-owned Quack reader; the host authorizes one SQL string."""
    return connect_reader(uri, token)


def read_gold_feature_snapshot(session: QuackSnapshotSession) -> dict[str, Any]:
    """Read and revalidate the one authorized receipt from the Quack snapshot."""
    rows = session.execute(GOLD_FEATURE_READ_SQL).fetchmany(2)
    if len(rows) != 1 or not isinstance(rows[0][0], str):
        raise ValueError("GOLD_FEATURE_SNAPSHOT_UNAVAILABLE")
    try:
        receipt = _strict_json(rows[0][0])
    except ValueError as exc:
        if str(exc).startswith("GOLD_FEATURE_"):
            raise
        raise ValueError("GOLD_FEATURE_SNAPSHOT_MALFORMED") from exc
    except (TypeError, RecursionError) as exc:
        raise ValueError("GOLD_FEATURE_SNAPSHOT_MALFORMED") from exc
    validate_gold_feature_receipt(receipt)
    if _canonical(receipt).decode("utf-8") != rows[0][0]:
        raise ValueError("GOLD_FEATURE_SNAPSHOT_NOT_CANONICAL")
    return receipt

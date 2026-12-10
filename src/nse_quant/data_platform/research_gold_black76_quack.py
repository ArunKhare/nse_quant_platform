"""Read-only Quack serving for immutable Research Gold Black-76 artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import threading
from datetime import datetime
from typing import Any

from nse_quant.data_platform import research_gold_black76 as black76
from nse_quant.data_platform.research_gold_black76_store import (
    retrieve_research_gold_black76,
)
from nse_quant.market_data.quack_snapshot_boundary import (
    RESEARCH_BLACK76_READ_SQL,
    QuackSnapshotSession,
    connect_reader,
    serve,
)

MAX_RECEIPT_BYTES = black76.MAX_INPUT_BYTES + 4096
RECEIPT_KEYS = frozenset(
    {
        "status", "artifact", "artifact_sha256", "available_at",
        "decision_eligibility_asserted",
    }
)
ARTIFACT_KEYS = frozenset(
    {
        "version", "artifact_id", "evidence_pins", "policy",
        "bundle_sha256", "bundle", "contract_analytics",
        "decision_eligibility_asserted",
    }
)
LEGACY_ARTIFACT_KEYS = ARTIFACT_KEYS - {"contract_analytics"}


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _strict_json(raw: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("RESEARCH_BLACK76_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("RESEARCH_BLACK76_NONFINITE_JSON")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def validate_research_black76_receipt(
    receipt: object,
) -> tuple[dict[str, Any], bytes]:
    """Validate immutable artifact identity, evidence pins and exact bundle replay."""
    if not isinstance(receipt, dict) or set(receipt) != RECEIPT_KEYS:
        raise ValueError("RESEARCH_BLACK76_RECEIPT_SCHEMA_MISMATCH")
    if (
        receipt["status"] != "AVAILABLE"
        or receipt["decision_eligibility_asserted"] is not False
        or not black76._pin(receipt["artifact_sha256"])
    ):
        raise ValueError("RESEARCH_BLACK76_RECEIPT_NOT_SERVABLE")
    artifact = receipt["artifact"]
    if not isinstance(artifact, dict) or set(artifact) not in (ARTIFACT_KEYS, LEGACY_ARTIFACT_KEYS):
        raise ValueError("RESEARCH_BLACK76_ARTIFACT_SCHEMA_MISMATCH")
    raw_artifact = _canonical(artifact)
    if (
        artifact["version"] != black76.VERSION
        or artifact["decision_eligibility_asserted"] is not False
        or not black76._pin(artifact["artifact_id"])
        or not black76._pin(artifact["bundle_sha256"])
        or hashlib.sha256(raw_artifact).hexdigest() != receipt["artifact_sha256"]
    ):
        raise ValueError("RESEARCH_BLACK76_ARTIFACT_NOT_SERVABLE")
    try:
        available_at = black76._clock(receipt["available_at"])
        snapshot_at = black76._clock(artifact["evidence_pins"]["snapshot_ts"])
        if available_at != snapshot_at:
            raise ValueError("RESEARCH_BLACK76_AVAILABILITY_MISMATCH")
        identity_parts = [
            black76.VERSION,
            artifact["evidence_pins"],
            artifact["policy"],
            artifact["bundle_sha256"],
        ]
        if "contract_analytics" in artifact:
            identity_parts.append(black76._sha(black76._canonical(artifact["contract_analytics"])))
        if black76._sha(black76._canonical(identity_parts)) != artifact["artifact_id"]:
            raise ValueError("RESEARCH_BLACK76_ARTIFACT_ID_MISMATCH")
        black76.replay_research_gold_black76_bundle(
            artifact,
            expected_sha256=receipt["artifact_sha256"],
        )
    except (KeyError, TypeError, ValueError) as exc:
        if isinstance(exc, ValueError) and str(exc).startswith("RESEARCH_BLACK76_"):
            raise
        raise ValueError("RESEARCH_BLACK76_ARTIFACT_REPLAY_INVALID") from exc
    raw = _canonical(receipt)
    if len(raw) > MAX_RECEIPT_BYTES:
        raise ValueError("RESEARCH_BLACK76_RECEIPT_SIZE_LIMIT")
    return artifact, raw


class ResearchBlack76SnapshotPublisher:
    """One process/thread owns the disposable Quack serving connection."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("research_black76_publisher_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError("research_black76_publisher_thread_mismatch")

    def initialize(self) -> None:
        self._owned()
        self._connection.execute(
            "CREATE TABLE research_black76_surface_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )

    def publish_from_gold(
        self,
        gold: Any,
        *,
        artifact_id: str,
        expected_sha256: str,
        as_of: datetime,
    ) -> str:
        """Retrieve the exact audited Gold artifact before publishing its receipt."""
        self._owned()
        receipt = retrieve_research_gold_black76(
            gold,
            artifact_id=artifact_id,
            expected_sha256=expected_sha256,
            as_of=as_of,
        )
        return self.publish(receipt)

    def publish(self, receipt: object) -> str:
        """Publish one validated immutable Research Black-76 receipt."""
        self._owned()
        artifact, raw = validate_research_black76_receipt(receipt)
        payload = raw.decode("utf-8")
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._connection.execute("DELETE FROM research_black76_surface_slot")
            self._connection.execute(
                "INSERT INTO research_black76_surface_slot VALUES (1, ?)",
                [payload],
            )
            rows = self._connection.execute(RESEARCH_BLACK76_READ_SQL).fetchmany(2)
            if len(rows) != 1 or rows[0][0] != payload:
                raise ValueError("RESEARCH_BLACK76_READBACK_MISMATCH")
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        return hashlib.sha256(_canonical(artifact)).hexdigest()


def serve_research_black76_snapshot(
    connection: Any,
    *,
    port: int,
    memory_limit: str = "512MB",
    threads: int = 2,
) -> tuple[str, str]:
    """Serve only the fixed Research Black-76 artifact query."""
    return serve(
        connection,
        port=port,
        memory_limit=memory_limit,
        threads=threads,
        service="research_black76_surface",
    )


def connect_research_black76_reader(uri: str, token: str) -> QuackSnapshotSession:
    """Open a process/thread-owned Quack reader session."""
    return connect_reader(uri, token)


def read_research_black76_snapshot(
    session: QuackSnapshotSession,
) -> dict[str, Any]:
    """Read and revalidate the immutable Research Black-76 receipt."""
    rows = session.execute(RESEARCH_BLACK76_READ_SQL).fetchmany(2)
    if len(rows) != 1 or not isinstance(rows[0][0], str):
        raise ValueError("RESEARCH_BLACK76_SNAPSHOT_UNAVAILABLE")
    try:
        receipt = _strict_json(rows[0][0])
    except ValueError as exc:
        if str(exc).startswith("RESEARCH_BLACK76_"):
            raise
        raise ValueError("RESEARCH_BLACK76_SNAPSHOT_MALFORMED") from exc
    except (TypeError, RecursionError) as exc:
        raise ValueError("RESEARCH_BLACK76_SNAPSHOT_MALFORMED") from exc
    validate_research_black76_receipt(receipt)
    if _canonical(receipt).decode("utf-8") != rows[0][0]:
        raise ValueError("RESEARCH_BLACK76_SNAPSHOT_NOT_CANONICAL")
    return receipt

"""Read-only Quack serving for immutable Research Gold option-chain artifacts."""

from __future__ import annotations

import os
import re
import threading
from datetime import date, datetime
from typing import Any

from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes,
    loads,
    sha256_hex,
)
from nse_quant.data_platform.research_gold_option_chain import (
    VERSION,
    retrieve_research_gold_option_chain,
)
from nse_quant.market_data.quack_snapshot_boundary import (
    RESEARCH_GOLD_READ_SQL,
    QuackSnapshotSession,
    connect_reader,
    serve,
)

MAX_ARTIFACT_BYTES = 65 * 1024 * 1024
RECEIPT_KEYS = frozenset({"status", "artifact", "artifact_sha256", "decision_eligibility_asserted"})
ARTIFACT_KEYS = frozenset(
    {
        "version",
        "underlying",
        "start_date",
        "end_date",
        "silver_revision_ids",
        "artifact_id",
        "available_at",
        "decision_eligibility_asserted",
        "source_revisions",
        "quality",
        "observations",
    }
)
OBSERVATION_KEYS = frozenset(
    {
        "revision_id",
        "source_ordinal",
        "bronze_snapshot_id",
        "bronze_capture_event_id",
        "bronze_envelope_hash",
        "bronze_recording_fingerprint",
        "bronze_source_label",
        "ts",
        "underlying",
        "expiry",
        "strike",
        "option_type",
        "tradingsymbol",
        "instrument_token",
        "lot_size",
        "spot",
        "ltp",
        "bid",
        "ask",
        "volume",
        "oi",
        "iv",
        "delta",
        "gamma",
        "vega",
        "theta",
        "quote_status",
        "payload_json",
        "quality_status",
        "quality_reason",
        "recorded_at",
    }
)
REVISION_KEYS = frozenset(
    {
        "revision_id",
        "bronze_snapshot_id",
        "bronze_capture_event_id",
        "bronze_envelope_hash",
        "bronze_recording_fingerprint",
        "bronze_source_label",
        "silver_context_sha256",
        "observation_count",
        "quarantined_count",
        "recorded_at",
    }
)


def _canonical(value: object) -> bytes:
    return canonical_utf8_bytes(value)


def _pin(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _aware(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("RESEARCH_GOLD_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("RESEARCH_GOLD_TIME_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("RESEARCH_GOLD_TIME_MUST_BE_AWARE")
    return parsed


def validate_research_gold_receipt(receipt: object) -> tuple[dict[str, Any], bytes]:
    """Validate the exact historical observation artifact before serving."""
    if not isinstance(receipt, dict) or set(receipt) != RECEIPT_KEYS:
        raise ValueError("RESEARCH_GOLD_RECEIPT_SCHEMA_MISMATCH")
    if (
        receipt["status"] != "AVAILABLE"
        or receipt["decision_eligibility_asserted"] is not False
        or not _pin(receipt["artifact_sha256"])
    ):
        raise ValueError("RESEARCH_GOLD_RECEIPT_NOT_SERVABLE")
    artifact = receipt["artifact"]
    if not isinstance(artifact, dict) or set(artifact) != ARTIFACT_KEYS:
        raise ValueError("RESEARCH_GOLD_ARTIFACT_SCHEMA_MISMATCH")
    if (
        artifact["version"] != VERSION
        or artifact["decision_eligibility_asserted"] is not False
        or not isinstance(artifact["underlying"], str)
        or not artifact["underlying"].strip()
        or not _pin(artifact["artifact_id"])
        or not isinstance(artifact["silver_revision_ids"], list)
        or not all(_pin(item) for item in artifact["silver_revision_ids"])
        or artifact["silver_revision_ids"] != sorted(set(artifact["silver_revision_ids"]))
        or not isinstance(artifact["source_revisions"], list)
        or not isinstance(artifact["observations"], list)
        or not artifact["observations"]
        or not isinstance(artifact["quality"], dict)
        or set(artifact["quality"])
        != {
            "valid_observation_count",
            "quarantined_observation_count",
            "quarantined_rows_included",
            "imputation_performed",
        }
        or type(artifact["quality"]["valid_observation_count"]) is not int
        or artifact["quality"]["valid_observation_count"] != len(artifact["observations"])
        or artifact["quality"]["quarantined_rows_included"] is not False
        or artifact["quality"]["imputation_performed"] is not False
        or type(artifact["quality"]["quarantined_observation_count"]) is not int
        or artifact["quality"]["quarantined_observation_count"] < 0
    ):
        raise ValueError("RESEARCH_GOLD_ARTIFACT_NOT_SERVABLE")
    if sha256_hex(_canonical(artifact)) != receipt["artifact_sha256"]:
        raise ValueError("RESEARCH_GOLD_ARTIFACT_HASH_MISMATCH")
    available_at = _aware(artifact["available_at"])
    try:
        date.fromisoformat(artifact["start_date"])
        date.fromisoformat(artifact["end_date"])
    except (TypeError, ValueError) as exc:
        raise ValueError("RESEARCH_GOLD_DATE_RANGE_INVALID") from exc
    if artifact["end_date"] < artifact["start_date"]:
        raise ValueError("RESEARCH_GOLD_DATE_RANGE_INVALID")
    identity = {
        "version": artifact["version"],
        "underlying": artifact["underlying"],
        "start_date": artifact["start_date"],
        "end_date": artifact["end_date"],
        "silver_revision_ids": artifact["silver_revision_ids"],
    }
    if sha256_hex(_canonical(identity)) != artifact["artifact_id"]:
        raise ValueError("RESEARCH_GOLD_ARTIFACT_ID_MISMATCH")
    source_revisions = artifact["source_revisions"]
    if len(source_revisions) != len(artifact["silver_revision_ids"]):
        raise ValueError("RESEARCH_GOLD_REVISION_MANIFEST_MISMATCH")

    manifest: dict[str, dict[str, Any]] = {}
    availability_times: list[datetime] = []
    for item in source_revisions:
        if not isinstance(item, dict) or set(item) != REVISION_KEYS:
            raise ValueError("RESEARCH_GOLD_REVISION_SCHEMA_INVALID")
        if (
            not _pin(item["revision_id"])
            or item["revision_id"] not in artifact["silver_revision_ids"]
            or not all(
                _pin(item[key])
                for key in (
                    "bronze_snapshot_id",
                    "bronze_capture_event_id",
                    "bronze_envelope_hash",
                    "bronze_recording_fingerprint",
                    "silver_context_sha256",
                )
            )
            or not isinstance(item["bronze_source_label"], str)
            or not item["bronze_source_label"].strip()
            or type(item["observation_count"]) is not int
            or item["observation_count"] < 0
            or type(item["quarantined_count"]) is not int
            or item["quarantined_count"] < 0
            or item["quarantined_count"] > item["observation_count"]
        ):
            raise ValueError("RESEARCH_GOLD_REVISION_LINEAGE_INVALID")
        availability_times.append(_aware(item["recorded_at"]))
        manifest[item["revision_id"]] = item
    if (
        set(manifest) != set(artifact["silver_revision_ids"])
        or [item["revision_id"] for item in source_revisions] != artifact["silver_revision_ids"]
        or sum(item["quarantined_count"] for item in source_revisions)
        != artifact["quality"]["quarantined_observation_count"]
    ):
        raise ValueError("RESEARCH_GOLD_REVISION_MANIFEST_MISMATCH")

    for observation in artifact["observations"]:
        if (
            not isinstance(observation, dict)
            or set(observation) != OBSERVATION_KEYS
            or not _pin(observation["revision_id"])
        ):
            raise ValueError("RESEARCH_GOLD_OBSERVATION_SCHEMA_INVALID")
        source = manifest.get(observation["revision_id"])
        if source is None:
            raise ValueError("RESEARCH_GOLD_OBSERVATION_REVISION_MISSING")
        if (
            observation.get("underlying") != artifact["underlying"]
            or observation.get("quality_status") != "VALID"
            or observation.get("bronze_snapshot_id") != source["bronze_snapshot_id"]
            or observation.get("bronze_capture_event_id") != source["bronze_capture_event_id"]
            or observation.get("bronze_envelope_hash") != source["bronze_envelope_hash"]
            or observation.get("bronze_recording_fingerprint") != source["bronze_recording_fingerprint"]
            or observation.get("bronze_source_label") != source["bronze_source_label"]
        ):
            raise ValueError("RESEARCH_GOLD_OBSERVATION_LINEAGE_MISMATCH")
        _aware(observation["ts"])
        observation_recorded_at = _aware(observation["recorded_at"])
        availability_times.append(observation_recorded_at)
        if not isinstance(observation["option_type"], str) or observation["option_type"] not in {"CE", "PE"}:
            raise ValueError("RESEARCH_GOLD_OPTION_TYPE_INVALID")
        if observation["expiry"] is not None:
            date.fromisoformat(observation["expiry"])
    raw = _canonical(receipt)
    if len(raw) > MAX_ARTIFACT_BYTES:
        raise ValueError("RESEARCH_GOLD_RECEIPT_SIZE_LIMIT")
    if not availability_times or available_at != max(availability_times):
        raise ValueError("RESEARCH_GOLD_AVAILABILITY_MISMATCH")
    return artifact, raw


class ResearchGoldSnapshotPublisher:
    """One process/thread owns the disposable Quack serving connection."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()

    def _owned(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("research_gold_publisher_process_mismatch")
        if threading.get_ident() != self._thread_id:
            raise RuntimeError("research_gold_publisher_thread_mismatch")

    def initialize(self) -> None:
        self._owned()
        self._connection.execute(
            "CREATE TABLE research_gold_option_chain_slot "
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
        """Retrieve an exact point-in-time artifact from the Gold owner and publish it."""
        self._owned()
        receipt = retrieve_research_gold_option_chain(
            gold,
            artifact_id=artifact_id,
            expected_sha256=expected_sha256,
            as_of=as_of,
        )
        return self.publish(receipt)

    def publish(self, receipt: object) -> str:
        """Publish only a validated immutable Research Gold receipt."""
        self._owned()
        artifact, raw = validate_research_gold_receipt(receipt)
        payload = raw.decode("utf-8")
        self._connection.execute("BEGIN TRANSACTION")
        try:
            self._connection.execute("DELETE FROM research_gold_option_chain_slot")
            self._connection.execute(
                "INSERT INTO research_gold_option_chain_slot VALUES (1, ?)",
                [payload],
            )
            rows = self._connection.execute(RESEARCH_GOLD_READ_SQL).fetchmany(2)
            if len(rows) != 1 or rows[0][0] != payload:
                raise ValueError("RESEARCH_GOLD_SNAPSHOT_READBACK_MISMATCH")
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        return sha256_hex(_canonical(artifact))


def serve_research_gold_option_chain(
    connection: Any,
    *,
    port: int,
    memory_limit: str = "512MB",
    threads: int = 2,
) -> tuple[str, str]:
    """Serve only the fixed Research Gold observation query."""
    return serve(
        connection,
        port=port,
        memory_limit=memory_limit,
        threads=threads,
        service="research_gold_option_chain",
    )


def connect_research_gold_reader(uri: str, token: str) -> QuackSnapshotSession:
    """Open a process/thread-owned Quack reader session."""
    return connect_reader(uri, token)


def _strict_json(raw: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("RESEARCH_GOLD_DUPLICATE_JSON_KEY")
            result[key] = value
        return result

    def invalid(_value: str) -> Any:
        raise ValueError("RESEARCH_GOLD_NONFINITE_JSON")

    return loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def read_research_gold_option_chain_snapshot(
    session: QuackSnapshotSession,
) -> dict[str, Any]:
    """Read and revalidate the exact historical Research Gold receipt."""
    rows = session.execute(RESEARCH_GOLD_READ_SQL).fetchmany(2)
    if len(rows) != 1 or not isinstance(rows[0][0], str):
        raise ValueError("RESEARCH_GOLD_SNAPSHOT_UNAVAILABLE")
    try:
        receipt = _strict_json(rows[0][0])
    except ValueError as exc:
        if str(exc).startswith("RESEARCH_GOLD_"):
            raise
        raise ValueError("RESEARCH_GOLD_SNAPSHOT_MALFORMED") from exc
    except (TypeError, RecursionError) as exc:
        raise ValueError("RESEARCH_GOLD_SNAPSHOT_MALFORMED") from exc
    validate_research_gold_receipt(receipt)
    if _canonical(receipt).decode("utf-8") != rows[0][0]:
        raise ValueError("RESEARCH_GOLD_SNAPSHOT_NOT_CANONICAL")
    return receipt

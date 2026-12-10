"""Atomic point-in-time decision-context publication in the Medallion owner store.

The bundle is a publication/read boundary, not a trading authorization. Every
member is an exact immutable Gold build, Research Gold artifact, or retained
legacy option-chain feature revision with independently verified lineage.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform import (
    medallion_evidence_registry,
    medallion_regime_gold,
    medallion_vrp_gold,
    research_gold_black76_store,
)
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.medallion_har_rv_gold import read_har_rv_gold
from nse_quant.data_platform.medallion_multi_timeframe_gold import (
    COMMAND as MULTI_TIMEFRAME_COMMAND,
)
from nse_quant.data_platform.medallion_multi_timeframe_gold import (
    read_multi_timeframe_gold,
)
from nse_quant.data_platform.medallion_option_chain_cohort import (
    OptionChainCohortRejected,
    assemble_option_chain_cohort,
)
from nse_quant.data_platform.medallion_spot_features_gold import (
    COMMAND as SPOT_FEATURES_COMMAND,
)
from nse_quant.data_platform.medallion_spot_features_gold import (
    read_spot_features_gold,
)
from nse_quant.data_platform.native_option_chain_snapshot import replay_snapshot
from nse_quant.data_platform.option_stream_gold import (
    COMMAND as OPTION_CHAIN_COMMAND,
)
from nse_quant.data_platform.option_stream_gold import (
    VERSION as OPTION_CHAIN_VERSION,
)

VERSION = "medallion-decision-context@1"
COMMAND = "medallion.publish_decision_context@1"
MEMBER_KEYS = (
    "spot_features",
    "multi_timeframe",
    "har_rv",
    "vrp",
    "institutional_regime",
    "option_chain",
)
MEMBER_COMMANDS = {
    "spot_features": SPOT_FEATURES_COMMAND,
    "multi_timeframe": MULTI_TIMEFRAME_COMMAND,
    "har_rv": "medallion.publish_har_rv_gold@2",
    "vrp": "medallion.publish_vrp_gold@1",
    "institutional_regime": "medallion.publish_institutional_regime_gold@1",
    "option_chain": OPTION_CHAIN_COMMAND,
}


class DecisionContextRejected(ValueError):
    """A point-in-time context cannot be verified or atomically published."""


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def _validate_freshness_assessment(
    assessment: object,
    member_build_ids: dict[str, str],
) -> None:
    if assessment is None:
        return
    if not isinstance(assessment, dict):
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_ASSESSMENT_INVALID")
    policy = assessment.get("policy")
    families = assessment.get("families")
    policy_hash = assessment.get("policy_sha256")
    mode = assessment.get("mode")
    if (
        not isinstance(policy, dict)
        or not isinstance(families, dict)
        or set(families) != set(MEMBER_KEYS)
        or not _pin(policy_hash)
        or _sha(_canonical(policy)) != policy_hash
        or policy.get("policy_id") != assessment.get("policy_id")
        or policy.get("policy_version") != assessment.get("policy_version")
        or policy.get("mode") != mode
        or mode not in {"observe", "enforce"}
        or assessment.get("decision_eligibility_asserted") is not False
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_ASSESSMENT_INVALID")
    all_fresh = True
    for family in MEMBER_KEYS:
        item = families[family]
        if (
            not isinstance(item, dict)
            or item.get("build_id") != member_build_ids[family]
            or item.get("status") not in {"FRESH", "STALE", "MISSING", "INVALID", "DEFERRED"}
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_MEMBER_MISMATCH")
        all_fresh = all_fresh and item["status"] == "FRESH"
    if assessment.get("all_fresh") is not all_fresh:
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_SUMMARY_MISMATCH")
    has_deferred = any(item["status"] == "DEFERRED" for item in families.values())
    expected_allowed = all_fresh or (mode == "observe" and not has_deferred)
    if assessment.get("publication_allowed") is not expected_allowed:
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_PUBLICATION_POLICY_MISMATCH")
    if not expected_allowed:
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_POLICY_BLOCKED")


def _clock(value: object, field: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError as exc:
            raise DecisionContextRejected(f"DECISION_CONTEXT_{field}_MUST_BE_AWARE") from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise DecisionContextRejected(f"DECISION_CONTEXT_{field}_MUST_BE_AWARE")
    return value.astimezone(UTC)


def _iso(value: object, field: str) -> str:
    return _clock(value, field).isoformat()


def initialize(conn: Any) -> None:
    """Initialize immutable bundle, active-head and transactional outbox tables."""
    AuditLedger(conn).initialize()
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."decision_context_schema_versions" '
        "(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)"
    )
    versions = conn.execute('SELECT version,definition FROM "gold"."decision_context_schema_versions"').fetchall()
    if versions and versions != [(1, VERSION)]:
        raise DecisionContextRejected("DECISION_CONTEXT_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."decision_context_bundles" (
            bundle_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            publication_seq BIGINT NOT NULL,
            feature_set_version VARCHAR NOT NULL,
            member_manifest_sha256 VARCHAR NOT NULL,
            members BLOB NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            publication_asserted BOOLEAN NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."decision_context_heads" (
            symbol VARCHAR PRIMARY KEY,
            bundle_id VARCHAR NOT NULL,
            publication_seq BIGINT NOT NULL,
            market_as_of TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            published_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS medallion_audit.decision_context_outbox (
            event_id VARCHAR PRIMARY KEY,
            bundle_id VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            publication_seq BIGINT NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            delivered_at TIMESTAMPTZ
        )
        """
    )
    expected = (
        "bundle_id",
        "version",
        "symbol",
        "instrument_token",
        "market_as_of",
        "knowledge_cutoff",
        "publication_seq",
        "feature_set_version",
        "member_manifest_sha256",
        "members",
        "payload",
        "payload_sha256",
        "job_id",
        "published_at",
        "publication_asserted",
        "decision_eligibility_asserted",
    )
    actual = tuple(str(row[1]) for row in conn.execute("PRAGMA table_info('gold.decision_context_bundles')").fetchall())
    if actual != expected:
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."decision_context_bundles" LIMIT 1').fetchone():
            raise DecisionContextRejected("DECISION_CONTEXT_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "gold"."decision_context_schema_versions" VALUES (1,?)',
            [VERSION],
        )


def _verify_job(
    conn: Any,
    *,
    job_id: object,
    expected_command: str,
    knowledge_cutoff: datetime | None,
    expected_scope: str | None = None,
    expected_config_hash: str | None = None,
) -> None:
    if not isinstance(job_id, str) or not job_id:
        raise DecisionContextRejected("DECISION_CONTEXT_MEMBER_JOB_MISSING")
    jobs = conn.execute(
        """
        SELECT command_name, actor_id, code_revision, created_at, scope_ref, config_hash
        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    events = conn.execute(
        """
        SELECT event_index,state,recorded_at
        FROM medallion_audit.job_events
        WHERE job_id=? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    if (
        len(jobs) != 1
        or jobs[0][0] != expected_command
        or not isinstance(jobs[0][1], str)
        or not jobs[0][1]
        or not isinstance(jobs[0][2], str)
        or len(jobs[0][2]) != 40
        or any(char not in "0123456789abcdef" for char in jobs[0][2])
        or not isinstance(jobs[0][3], datetime)
        or jobs[0][3].tzinfo is None
        or (expected_scope is not None and jobs[0][4] != expected_scope)
        or (expected_config_hash is not None and jobs[0][5] != expected_config_hash)
        or [(row[0], row[1]) for row in events] != [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
        or any(not isinstance(row[2], datetime) or row[2].tzinfo is None for row in events)
        or (knowledge_cutoff is not None and any(row[2].astimezone(UTC) > knowledge_cutoff for row in events))
        or (knowledge_cutoff is not None and jobs[0][3].astimezone(UTC) > knowledge_cutoff)
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_MEMBER_AUDIT_INVALID")


def _verify_research_gold_job(
    conn: Any,
    *,
    job_id: str,
    artifact_id: str,
    artifact_sha256: str,
    knowledge_cutoff: datetime,
    recorded_at: datetime,
) -> None:
    """Verify the six-stage immutable Research Gold publication audit."""
    jobs = conn.execute(
        """
        SELECT command_name, actor_id, code_revision, created_at, scope_ref, config_hash
        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
        """,
        [job_id],
    ).fetchall()
    events = conn.execute(
        """
        SELECT event_index, state, recorded_at
        FROM medallion_audit.job_events
        WHERE job_id=? ORDER BY event_index
        """,
        [job_id],
    ).fetchall()
    expected_states = [
        (1, "PLANNED"),
        (2, "RUNNING"),
        (3, "STAGED"),
        (4, "VALIDATED"),
        (5, "PUBLISHED"),
        (6, "SUCCEEDED"),
    ]
    if (
        len(jobs) != 1
        or jobs[0][0] != research_gold_black76_store.BUILD_COMMAND
        or not isinstance(jobs[0][1], str)
        or not jobs[0][1]
        or not isinstance(jobs[0][2], str)
        or len(jobs[0][2]) != 40
        or any(char not in "0123456789abcdef" for char in jobs[0][2])
        or jobs[0][4] != artifact_id
        or jobs[0][5] != artifact_sha256
        or [(row[0], row[1]) for row in events] != expected_states
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_GOLD_AUDIT_INVALID")
    event_clocks = [row[2] for row in events]
    clocks = [
        jobs[0][3],
        event_clocks[0],
        event_clocks[1],
        recorded_at,
        *event_clocks[2:],
    ]
    if any(
        not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None
        for value in clocks
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_GOLD_AUDIT_CLOCK_INVALID")
    normalized = [value.astimezone(UTC) for value in clocks]
    if normalized != sorted(normalized) or any(value > knowledge_cutoff for value in normalized):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_GOLD_AUDIT_CUTOFF_INVALID")


def _option_chain_feature_member(
    conn: Any,
    *,
    feature_revision_id: str,
    symbol: str,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Verify one exact per-expiry option-chain Gold revision and its lineage."""
    if not _pin(feature_revision_id):
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_BUILD_ID_INVALID")
    rows = conn.execute(
        """
        SELECT silver_revision_id, feature_context, feature_context_sha256, recorded_at
        FROM gold.option_chain_feature_sets
        WHERE feature_revision_id=? LIMIT 2
        """,
        [feature_revision_id],
    ).fetchall()
    attempts = conn.execute(
        """
        SELECT job_id,recorded_at FROM gold.option_chain_feature_attempts
        WHERE feature_revision_id=? LIMIT 2
        """,
        [feature_revision_id],
    ).fetchall()
    observations = conn.execute(
        """
        SELECT feature_ordinal,feature_record,recorded_at
        FROM gold.option_chain_feature_observations
        WHERE feature_revision_id=? ORDER BY feature_ordinal
        """,
        [feature_revision_id],
    ).fetchall()
    if len(rows) != 1 or len(attempts) != 1 or len(observations) != 1:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_LINEAGE_INVALID")
    silver_revision, raw_value, digest, recorded_at = rows[0]
    raw = bytes(raw_value)
    if (
        not _pin(str(silver_revision))
        or not _pin(str(digest))
        or _sha(raw) != digest
        or observations[0][0] != 0
        or bytes(observations[0][1]) != raw
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_INTEGRITY_FAILURE")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_PAYLOAD_INVALID") from exc
    if _canonical(document) != raw:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_NONCANONICAL")
    feature = document.get("feature")
    bronze = document.get("bronze_pins")
    if (
        document.get("version") != OPTION_CHAIN_VERSION
        or document.get("silver_revision_id") != silver_revision
        or document.get("silver_audit_verified") is not True
        or not isinstance(feature, dict)
        or feature.get("underlying") != symbol
        or feature.get("quality_status") != "VALID"
        or feature.get("decision_eligibility_asserted") is not False
        or not _pin(document.get("silver_context_sha256"))
        or not isinstance(bronze, dict)
        or not _pin(bronze.get("recording_fingerprint"))
        or any(
            not isinstance(bronze.get(key), str) or not bronze[key]
            for key in (
                "snapshot_id",
                "capture_event_id",
                "envelope_hash",
                "recording_fingerprint",
                "source_label",
            )
        )
        or not str(bronze.get("source_label", "")).startswith("kite_live_option_stream:")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_CONTEXT_INVALID")
    try:
        event_time = datetime.fromisoformat(str(feature["ts"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_EVENT_TIME_INVALID") from exc
    event_clock = _clock(event_time, "OPTION_CHAIN_EVENT_TIME")
    recorded_clock = _clock(recorded_at, "OPTION_CHAIN_RECORDED_AT")
    attempt_clock = _clock(attempts[0][1], "OPTION_CHAIN_ATTEMPT_AT")
    observation_clock = _clock(observations[0][2], "OPTION_CHAIN_OBSERVATION_AT")
    if event_clock > market_as_of or max(recorded_clock, attempt_clock, observation_clock) > knowledge_cutoff:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_OUTSIDE_CUTOFF")
    feature_context_sha = str(digest)
    publication_clock = max(recorded_clock, attempt_clock, observation_clock)
    expected_id = _sha(
        _canonical(
            [
                OPTION_CHAIN_VERSION,
                silver_revision,
                document.get("silver_context_sha256"),
                bronze.get("recording_fingerprint"),
            ]
        )
    )
    if expected_id != feature_revision_id:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_BUILD_ID_MISMATCH")
    job_id = attempts[0][0]
    _verify_job(
        conn,
        job_id=job_id,
        expected_command=OPTION_CHAIN_COMMAND,
        knowledge_cutoff=knowledge_cutoff,
        expected_scope=f"sha256:{feature_revision_id}",
        expected_config_hash=feature_context_sha,
    )
    return {
        "build_id": feature_revision_id,
        "version": OPTION_CHAIN_VERSION,
        "payload_sha256": feature_context_sha,
        "source_manifest_sha256": str(document.get("silver_context_sha256")),
        "source_pins": {
            "silver_revision_id": silver_revision,
            "bronze_pins": bronze,
        },
        "payload": document,
        "job_id": job_id,
        "market_as_of": event_clock,
        "knowledge_cutoff": publication_clock,
        "published_at": publication_clock,
        "decision_eligibility_asserted": False,
    }


def _native_research_gold_option_chain_member(
    conn: Any,
    *,
    artifact_id: str,
    expected_sha256: str | None,
    source_snapshot_ts: datetime | None,
    symbol: str,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Verify native Research Gold contract analytics and exact Silver lineage."""
    artifact_receipt = (
        research_gold_black76_store.retrieve_research_gold_black76_owner(
            conn,
            artifact_id=artifact_id,
            expected_sha256=expected_sha256,
            as_of=knowledge_cutoff,
        )
        if expected_sha256 is not None
        else research_gold_black76_store.retrieve_research_gold_black76_by_id_owner(
            conn,
            artifact_id=artifact_id,
            as_of=knowledge_cutoff,
        )
    )
    document = artifact_receipt["artifact"]
    analytics = document.get("contract_analytics")
    pins = document.get("evidence_pins")
    if (
        not isinstance(analytics, dict)
        or analytics.get("version") != "native-black76-contract-analytics@1"
        or analytics.get("decision_eligibility_asserted") is not False
        or not isinstance(pins, dict)
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_ANALYTICS_MISSING")
    source_pins = analytics.get("source_pins")
    if (
        not isinstance(source_pins, dict)
        or source_pins.get("underlying") != symbol
        or analytics.get("source_artifact_id") != pins.get("source_artifact_id")
        or analytics.get("source_artifact_sha256") != pins.get("source_artifact_sha256")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SOURCE_PINS_INVALID")
    source_snapshot_clock = _clock(source_pins.get("source_as_of"), "NATIVE_OPTION_SOURCE_AS_OF")
    if (
        source_snapshot_ts is not None
        and source_snapshot_clock != _clock(source_snapshot_ts, "NATIVE_OPTION_SCHEDULE_SOURCE_AS_OF")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SCHEDULE_SOURCE_AS_OF_MISMATCH")
    market_clock = _clock(pins.get("snapshot_ts"), "NATIVE_OPTION_VALUATION_AS_OF")
    published_clock = _clock(artifact_receipt["recorded_at"], "NATIVE_OPTION_GOLD_RECORDED_AT")
    available_clock = _clock(artifact_receipt["available_at"], "NATIVE_OPTION_GOLD_AVAILABLE_AT")
    knowledge_clock = max(published_clock, available_clock)
    if (
        market_clock > market_as_of
        or knowledge_clock > knowledge_cutoff
        or market_clock != available_clock
        or analytics.get("as_of") != market_clock.isoformat()
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_OUTSIDE_CUTOFF")
    records = analytics.get("records")
    if (
        not isinstance(records, list)
        or not records
        or analytics.get("quality_status") != "VALID"
        or analytics.get("excluded_quote_count") != 0
        or analytics.get("source_quote_count") != len(records)
        or analytics.get("included_quote_count") != len(records)
        or analytics.get("record_count") != len(records)
        or analytics.get("kernel") != document["policy"].get("kernel")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_RECORDS_INVALID")

    snapshot_pins = source_pins.get("snapshots")
    if not isinstance(snapshot_pins, list) or not snapshot_pins:
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SNAPSHOTS_MISSING")
    token_to_pin: dict[int, dict[str, Any]] = {}
    for pin in snapshot_pins:
        if not isinstance(pin, dict) or not isinstance(pin.get("instrument_tokens"), list):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SNAPSHOT_PIN_INVALID")
        capture_event_id = pin.get("capture_event_id")
        envelope_hash = pin.get("envelope_hash")
        snapshot_id = pin.get("snapshot_id")
        silver_revision_id = pin.get("silver_revision_id")
        silver_job_id = pin.get("silver_job_id")
        if (
            not isinstance(capture_event_id, str)
            or not isinstance(envelope_hash, str)
            or not isinstance(snapshot_id, str)
            or not isinstance(silver_revision_id, str)
            or not isinstance(silver_job_id, str)
            or not isinstance(pin.get("source_label"), str)
            or not pin["source_label"].startswith("kite_live_option_chain:")
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SNAPSHOT_PIN_INVALID")
        snapshot_rows = conn.execute(
            """
            SELECT revision_id, payload_hash, recording_fingerprint, source_label,
                   snapshot_ts, underlying, expiry, capture_session_id, job_id,
                   publication_asserted, decision_eligibility_asserted, source_payload, recorded_at
            FROM silver.native_option_chain_snapshots
            WHERE capture_event_id=? AND envelope_hash=?
            """,
            [capture_event_id, envelope_hash],
        ).fetchall()
        if len(snapshot_rows) != 1:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_SNAPSHOT_MISSING")
        (
            silver_revision,
            payload_hash,
            recording_fingerprint,
            source_label,
            snapshot_clock_value,
            snapshot_underlying,
            expiry_value,
            capture_session_id,
            silver_job,
            publication_asserted,
            decision_eligibility_asserted,
            source_payload,
            snapshot_recorded_at,
        ) = snapshot_rows[0]
        if (
            silver_revision != silver_revision_id
            or payload_hash != snapshot_id
            or recording_fingerprint != pin.get("recording_fingerprint")
            or source_label != pin.get("source_label")
            or snapshot_underlying != symbol
            or str(expiry_value) != pin.get("expiry")
            or _clock(snapshot_clock_value, "NATIVE_OPTION_SILVER_SNAPSHOT_TS")
            != source_snapshot_clock
            or silver_job != silver_job_id
            or publication_asserted is not False
            or decision_eligibility_asserted is not False
            or not isinstance(source_payload, (bytes, bytearray))
            or _sha(bytes(source_payload)) != snapshot_id
            or _clock(snapshot_recorded_at, "NATIVE_OPTION_SILVER_SNAPSHOT_RECORDED_AT") > knowledge_cutoff
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_SNAPSHOT_MISMATCH")
        try:
            decoded_snapshot = replay_snapshot(bytes(source_payload), expected_snapshot_id=snapshot_id)["snapshot"]
        except (ValueError, TypeError, KeyError) as exc:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SOURCE_PAYLOAD_INVALID") from exc
        if (
            decoded_snapshot.get("underlying") != symbol
            or decoded_snapshot.get("expiry") != pin.get("expiry")
            or _clock(decoded_snapshot.get("ts"), "NATIVE_OPTION_SOURCE_PAYLOAD_TS")
            != source_snapshot_clock
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SOURCE_PAYLOAD_MISMATCH")
        quote_rows = conn.execute(
            """
            SELECT source_ordinal, instrument_token, tradingsymbol, strike, option_type,
                   lot_size, ltp, bid, ask, volume, oi, exchange_ts, trade_ts,
                   quote_received_at, source_label, snapshot_id,
                   publication_asserted, decision_eligibility_asserted, recorded_at
            FROM silver.native_option_quotes
            WHERE capture_event_id=? AND envelope_hash=?
            ORDER BY source_ordinal
            """,
            [capture_event_id, envelope_hash],
        ).fetchall()
        source_quotes = decoded_snapshot.get("quotes")
        expected_tokens = sorted(pin["instrument_tokens"])
        if (
            not isinstance(source_quotes, list)
            or len(quote_rows) != len(source_quotes)
            or sorted(row[1] for row in quote_rows) != expected_tokens
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_QUOTES_MISSING")
        silver_quotes_by_token: dict[int, dict[str, Any]] = {}
        for ordinal, (row, source_quote) in enumerate(zip(quote_rows, source_quotes, strict=True)):
            instrument = source_quote["instrument"]
            expected_exchange = (
                _clock(source_quote["exchange_ts"], "NATIVE_OPTION_EXCHANGE_TS")
                if source_quote["exchange_ts"] is not None
                else None
            )
            expected_trade = (
                _clock(source_quote["trade_ts"], "NATIVE_OPTION_TRADE_TS")
                if source_quote["trade_ts"] is not None
                else None
            )
            expected_received = _clock(source_quote["received_at"], "NATIVE_OPTION_QUOTE_RECEIVED_AT")
            if (
                row[0] != ordinal
                or row[1] != instrument["instrument_token"]
                or row[2] != instrument["tradingsymbol"]
                or row[3] != instrument["strike"]
                or row[4] != instrument["option_type"]
                or row[5] != instrument["lot_size"]
                or row[6] != source_quote["ltp"]
                or row[7] != source_quote["bid"]
                or row[8] != source_quote["ask"]
                or row[9] != source_quote["volume"]
                or row[10] != source_quote["oi"]
                or row[11] != expected_exchange
                or row[12] != expected_trade
                or row[13] != expected_received
                or row[14] != source_label
                or row[15] != snapshot_id
                or row[16] is not False
                or row[17] is not False
                or _clock(row[18], "NATIVE_OPTION_SILVER_QUOTE_RECORDED_AT") > knowledge_cutoff
            ):
                raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_QUOTE_SOURCE_MISMATCH")
            silver_quotes_by_token[row[1]] = {
                "bid": row[7],
                "ask": row[8],
                "strike": row[3],
                "option_type": row[4],
                "expiry": pin["expiry"],
                "exchange_ts": row[11],
                "trade_ts": row[12],
                "received_at": row[13],
                "source_snapshot_pins": pin,
            }
        receipt_rows = conn.execute(
            """
            SELECT parent_job_id, job_id, lineage_sha256, source_snapshots,
                   source_observations, normalized_at, publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_chain_session_receipts
            WHERE capture_session_id=?
            """,
            [capture_session_id],
        ).fetchall()
        if len(receipt_rows) != 1 or receipt_rows[0][1] != silver_job_id:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_RECEIPT_MISSING")
        (
            parent_job_id,
            receipt_job_id,
            lineage_sha256,
            source_snapshot_count,
            source_observation_count,
            silver_normalized_at,
            receipt_publication,
            receipt_eligibility,
        ) = receipt_rows[0]
        expected_source_observation_count = sum(len(pin["instrument_tokens"]) for pin in snapshot_pins)
        if (
            type(source_snapshot_count) is not int
            or source_snapshot_count < len(snapshot_pins)
            or type(source_observation_count) is not int
            or source_observation_count < expected_source_observation_count
            or _clock(silver_normalized_at, "NATIVE_OPTION_SILVER_NORMALIZED_AT") > knowledge_cutoff
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_RECEIPT_COUNTS_INVALID")
        ingestion_receipts = conn.execute(
            """
            SELECT ingestion_job_id, ingested_at
            FROM medallion_audit.capture_session_receipts
            WHERE capture_session_id=?
            """,
            [capture_session_id],
        ).fetchall()
        if (
            len(ingestion_receipts) != 1
            or ingestion_receipts[0][0] != parent_job_id
            or _clock(ingestion_receipts[0][1], "NATIVE_OPTION_CAPTURE_INGESTED_AT") > knowledge_cutoff
            or receipt_publication is not False
            or receipt_eligibility is not False
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_RECEIPT_UNSAFE")
        silver_job_rows = conn.execute(
            "SELECT parent_job_id FROM medallion_audit.jobs WHERE job_id=?",
            [silver_job_id],
        ).fetchall()
        if silver_job_rows != [(parent_job_id,)]:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_PARENT_JOB_MISMATCH")
        _verify_job(
            conn,
            job_id=silver_job_id,
            expected_command="medallion.normalize_native_option_chain@2",
            knowledge_cutoff=knowledge_cutoff,
            expected_scope="sha256:" + _sha(capture_session_id.encode()),
            expected_config_hash=lineage_sha256,
        )
        _verify_job(
            conn,
            job_id=parent_job_id,
            expected_command="medallion.ingest_kite_session@1",
            knowledge_cutoff=knowledge_cutoff,
        )
        for token in expected_tokens:
            if type(token) is not int or token <= 0 or token in token_to_pin:
                raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_TOKEN_DUPLICATE")
            token_to_pin[token] = pin

    seen_tokens: set[int] = set()
    for record in records:
        if not isinstance(record, dict):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_RECORD_LINEAGE_INVALID")
        token = record.get("instrument_token")
        if type(token) is not int or token <= 0 or token in seen_tokens:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_RECORD_TOKEN_INVALID")
        if (
            record.get("underlying") != symbol
            or record.get("quality_status") != "VALID"
            or record.get("source_snapshot_pins") != token_to_pin.get(token)
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_RECORD_LINEAGE_INVALID")
        seen_tokens.add(token)
        token_quote = silver_quotes_by_token.get(token)
        if token_quote is None:
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SILVER_QUOTE_MISSING")
        expected_source_time = token_quote["exchange_ts"] or token_quote["trade_ts"]
        if (
            record.get("bid") != token_quote["bid"]
            or record.get("ask") != token_quote["ask"]
            or record.get("strike") != token_quote["strike"]
            or record.get("option_type") != token_quote["option_type"]
            or record.get("expiry") != token_quote["expiry"]
            or _clock(record.get("received_at"), "NATIVE_OPTION_QUOTE_RECEIVED_AT")
            != token_quote["received_at"]
            or expected_source_time is None
            or _clock(record.get("source_time"), "NATIVE_OPTION_QUOTE_SOURCE_TIME")
            != expected_source_time
            or _clock(record.get("source_time"), "NATIVE_OPTION_QUOTE_SOURCE_TIME") > market_clock
            or _clock(record.get("received_at"), "NATIVE_OPTION_QUOTE_RECEIVED_AT") > market_clock
        ):
            raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_QUOTE_AFTER_AS_OF")

    gold_job_id = artifact_receipt["job_id"]
    _verify_research_gold_job(
        conn,
        job_id=gold_job_id,
        artifact_id=artifact_id,
        artifact_sha256=artifact_receipt["artifact_sha256"],
        knowledge_cutoff=knowledge_cutoff,
        recorded_at=published_clock,
    )
    payload = {
        "version": "native-option-chain-contract-analytics@1",
        "underlying": symbol,
        "market_as_of": market_clock.isoformat(),
        "source_snapshot_as_of": source_snapshot_clock.isoformat(),
        "surface": document["bundle"]["result"],
        "contract_analytics": analytics,
        "source_pins": source_pins,
        "reference_pins": pins,
        "decision_eligibility_asserted": False,
    }
    source_manifest = _sha(
        _canonical(
            {
                "artifact_id": artifact_id,
                "artifact_sha256": artifact_receipt["artifact_sha256"],
                "source_artifact_id": analytics["source_artifact_id"],
                "source_artifact_sha256": analytics["source_artifact_sha256"],
                "source_pins": source_pins,
                "reference_pins": pins,
            }
        )
    )
    return {
        "build_id": artifact_id,
        "version": payload["version"],
        "payload_sha256": artifact_receipt["artifact_sha256"],
        "source_manifest_sha256": source_manifest,
        "source_pins": {
            "research_gold_artifact_id": artifact_id,
            "research_gold_artifact_sha256": artifact_receipt["artifact_sha256"],
            "source_artifact_id": analytics["source_artifact_id"],
            "source_artifact_sha256": analytics["source_artifact_sha256"],
            "native_snapshots": snapshot_pins,
            "reference_pins": pins,
        },
        "payload": payload,
        "job_id": gold_job_id,
        "market_as_of": market_clock,
        "knowledge_cutoff": knowledge_clock,
        "published_at": published_clock,
        "decision_eligibility_asserted": False,
    }


def build_option_chain_cohort_member(
    conn: Any,
    *,
    symbol: str,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Build a point-in-time cohort from every exact expiry revision at one market time."""
    market = _clock(market_as_of, "OPTION_CHAIN_COHORT_MARKET_AS_OF")
    knowledge = _clock(knowledge_cutoff, "OPTION_CHAIN_COHORT_KNOWLEDGE_CUTOFF")
    rows = conn.execute(
        """
        SELECT feature_revision_id, feature_context
        FROM gold.option_chain_feature_sets
        WHERE recorded_at <= ?
        ORDER BY recorded_at, feature_revision_id
        """,
        [knowledge],
    ).fetchall()
    revisions: list[dict[str, Any]] = []
    members: list[dict[str, Any]] = []
    for feature_revision_id, raw_context in rows:
        try:
            document = json.loads(bytes(raw_context))
            feature = document.get("feature")
            if not isinstance(feature, dict) or feature.get("underlying") != symbol:
                continue
            event_clock = _clock(feature.get("ts"), "OPTION_CHAIN_COHORT_SOURCE_TS")
        except (TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if event_clock != market:
            continue
        member = _option_chain_feature_member(
            conn,
            feature_revision_id=str(feature_revision_id),
            symbol=symbol,
            market_as_of=market,
            knowledge_cutoff=knowledge,
        )
        members.append(member)
        payload = member["payload"]
        revisions.append(
            {
                "build_id": member["build_id"],
                "version": member["version"],
                "payload_sha256": member["payload_sha256"],
                "source_manifest_sha256": member["source_manifest_sha256"],
                "job_id": member["job_id"],
                "market_as_of": member["market_as_of"],
                "knowledge_cutoff": member["knowledge_cutoff"],
                "payload": payload,
                "decision_eligibility_asserted": False,
            }
        )
    if not revisions:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_COHORT_EMPTY")
    cohort_knowledge = max(member["published_at"] for member in members)
    try:
        cohort = assemble_option_chain_cohort(
            revisions,
            underlying=symbol,
            market_as_of=market,
            knowledge_cutoff=cohort_knowledge,
        )
    except OptionChainCohortRejected as exc:
        raise DecisionContextRejected(str(exc)) from exc
    payload = cohort["payload"]
    source_pins = {
        "cohort_id": cohort["cohort_id"],
        "source_feature_revision_ids": sorted(member["build_id"] for member in members),
        "expiries": payload["expiries"],
    }
    published_at = max(member["published_at"] for member in members)
    return {
        "build_id": cohort["cohort_id"],
        "version": payload["version"],
        "payload_sha256": cohort["payload_sha256"],
        "source_manifest_sha256": _sha(_canonical(source_pins)),
        "source_pins": source_pins,
        "payload": payload,
        "job_id": "option-chain-cohort:" + cohort["cohort_id"],
        "market_as_of": market,
        "knowledge_cutoff": cohort_knowledge,
        "published_at": published_at,
        "decision_eligibility_asserted": False,
    }


def _option_chain_member(
    conn: Any,
    *,
    feature_revision_id: str,
    symbol: str,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Resolve native Black-76 artifacts or the current Medallion option-chain cohort."""
    native_schedule_table = conn.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema='medallion_audit'
          AND table_name='research_gold_black76_schedule'
        LIMIT 1
        """
    ).fetchone()
    native_schedule = (
        conn.execute(
            """
            SELECT source_snapshot_ts, artifact_sha256
            FROM medallion_audit.research_gold_black76_schedule
            WHERE underlying=? AND artifact_id=? AND status IN ('PUBLISHED', 'EXACT_RETRY')
            LIMIT 2
            """,
            [symbol, feature_revision_id],
        ).fetchall()
        if native_schedule_table is not None
        else []
    )
    if len(native_schedule) == 1 and isinstance(native_schedule[0][0], datetime):
        return _native_research_gold_option_chain_member(
            conn,
            artifact_id=feature_revision_id,
            expected_sha256=str(native_schedule[0][1]),
            source_snapshot_ts=native_schedule[0][0],
            symbol=symbol,
            market_as_of=market_as_of,
            knowledge_cutoff=knowledge_cutoff,
        )
    if native_schedule:
        raise DecisionContextRejected("DECISION_CONTEXT_NATIVE_OPTION_CHAIN_SCHEDULE_INVALID")
    # A schedule can rotate while immutable native artifacts remain addressable
    # by ID. This lookup is native Research Gold only; it is not a legacy-table
    # fallback and must treat an uninitialized artifact store as absent.
    if research_gold_black76_store.research_gold_black76_artifact_exists_owner(
        conn,
        artifact_id=feature_revision_id,
    ):
        return _native_research_gold_option_chain_member(
            conn,
            artifact_id=feature_revision_id,
            expected_sha256=None,
            source_snapshot_ts=None,
            symbol=symbol,
            market_as_of=market_as_of,
            knowledge_cutoff=knowledge_cutoff,
        )
    schedule_table = conn.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema='medallion_audit'
          AND table_name='option_chain_gold_schedule'
        LIMIT 1
        """
    ).fetchone()
    schedule = (
        conn.execute(
            """
            SELECT market_as_of FROM medallion_audit.option_chain_gold_schedule
            WHERE underlying=? AND feature_revision_id=? AND last_status='PUBLISHED'
            LIMIT 2
            """,
            [symbol, feature_revision_id],
        ).fetchall()
        if schedule_table is not None
        else []
    )
    if len(schedule) == 1 and isinstance(schedule[0][0], datetime):
        member = build_option_chain_cohort_member(
            conn,
            symbol=symbol,
            market_as_of=schedule[0][0],
            knowledge_cutoff=knowledge_cutoff,
        )
        if member["build_id"] != feature_revision_id:
            raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_COHORT_PIN_MISMATCH")
        return member
    if schedule:
        raise DecisionContextRejected("DECISION_CONTEXT_OPTION_CHAIN_COHORT_SCHEDULE_INVALID")
    return _option_chain_feature_member(
        conn,
        feature_revision_id=feature_revision_id,
        symbol=symbol,
        market_as_of=market_as_of,
        knowledge_cutoff=knowledge_cutoff,
    )

def _gold_member(
    conn: Any,
    *,
    family: str,
    build_id: str,
    symbol: str,
    instrument_token: int,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    if family == "spot_features":
        record = read_spot_features_gold(conn, build_id=build_id)
        payload = record["payload"]
        member_market = _clock(record["market_as_of"], "SPOT_MARKET_AS_OF")
        member_knowledge = _clock(record["as_of"], "SPOT_KNOWLEDGE_CUTOFF")
        published = conn.execute(
            'SELECT published_at FROM "gold"."spot_feature_builds" WHERE build_id=?',
            [build_id],
        ).fetchone()
        manifest = record["source_manifest_sha256"]
        source_pins = record["source_pins"]
        job_id = record["job_id"]
        version = payload.get("version") if isinstance(payload, dict) else None
        eligible = record["decision_eligibility_asserted"]
    elif family == "multi_timeframe":
        record = read_multi_timeframe_gold(conn, build_id=build_id)
        payload = record["payload"]
        member_market = _clock(record["market_as_of"], "MULTI_MARKET_AS_OF")
        member_knowledge = _clock(record["knowledge_cutoff"], "MULTI_KNOWLEDGE_CUTOFF")
        published = conn.execute(
            'SELECT published_at FROM "gold"."multi_timeframe_builds" WHERE build_id=?',
            [build_id],
        ).fetchone()
        manifest = record["source_manifest_sha256"]
        source_pins = record["source_pins"]
        job_id = record["job_id"]
        version = payload.get("version") if isinstance(payload, dict) else None
        eligible = record["decision_eligibility_asserted"]
    elif family == "har_rv":
        record = read_har_rv_gold(conn, build_id=build_id)
        payload = record["payload"]
        member_market = _clock(record["market_as_of"], "HAR_RV_MARKET_AS_OF")
        member_knowledge = _clock(record["knowledge_cutoff"], "HAR_RV_KNOWLEDGE_CUTOFF")
        published = (record["published_at"],)
        manifest = record["source_manifest_sha256"]
        source_pins = record["source_pins"]
        job_id = record["job_id"]
        version = payload.get("version") if isinstance(payload, dict) else None
        eligible = record["decision_eligibility_asserted"]
    elif family == "vrp":
        record = medallion_vrp_gold.read_vrp_gold(conn, build_id=build_id)
        payload = record["payload"]
        member_market = _clock(record["market_as_of"], "VRP_MARKET_AS_OF")
        member_knowledge = _clock(record["knowledge_cutoff"], "VRP_KNOWLEDGE_CUTOFF")
        published = conn.execute(
            'SELECT published_at FROM "gold"."vrp_builds" WHERE build_id=?',
            [build_id],
        ).fetchone()
        manifest = _sha(
            _canonical(
                {
                    "iv30_observation_id": record["iv30_observation_id"],
                    "iv30_surface_sha256": record["iv30_surface_sha256"],
                    "har_rv_build_id": record["har_rv_build_id"],
                    "payload_sha256": record["payload_sha256"],
                }
            )
        )
        source_pins = {
            "iv30_observation_id": record["iv30_observation_id"],
            "iv30_surface_sha256": record["iv30_surface_sha256"],
            "har_rv_build_id": record["har_rv_build_id"],
            "har_rv_payload_sha256": record["har_rv_payload_sha256"],
        }
        job_id = record["job_id"]
        version = payload.get("version") if isinstance(payload, dict) else None
        eligible = record["decision_eligibility_asserted"]
    elif family == "institutional_regime":
        record = medallion_regime_gold.read(conn, build_id=build_id)
        payload = record["payload"]
        member_market = _clock(payload.get("market_as_of"), "REGIME_MARKET_AS_OF")
        member_knowledge = _clock(payload.get("knowledge_cutoff"), "REGIME_KNOWLEDGE_CUTOFF")
        published = (record["published_at"],)
        manifest = payload.get("source_manifest_sha256")
        source_pins = payload.get("source_pins")
        job_id = record["job_id"]
        version = payload.get("version")
        eligible = record["decision_eligibility_asserted"]
    else:
        raise DecisionContextRejected("DECISION_CONTEXT_MEMBER_FAMILY_UNSUPPORTED")
    identity_valid = (
        (
            payload.get("instrument") == f"NSE:{symbol}"
            if family in {"spot_features", "multi_timeframe", "har_rv"}
            else payload.get("underlying") == symbol
        )
        if isinstance(payload, dict)
        else False
    )
    if (
        not isinstance(payload, dict)
        or not identity_valid
        or (payload.get("instrument_token") is not None and payload.get("instrument_token") != instrument_token)
        or eligible is not False
        or not _pin(record.get("payload_sha256"))
        or not _pin(manifest)
        or not isinstance(source_pins, (list, dict))
        or not isinstance(job_id, str)
        or not isinstance(version, str)
        or published is None
        or len(published) != 1
    ):
        raise DecisionContextRejected(f"DECISION_CONTEXT_{family.upper()}_MEMBER_INVALID")
    published_clock = _clock(published[0], f"{family.upper()}_PUBLISHED_AT")
    if member_market > market_as_of or member_knowledge > knowledge_cutoff or published_clock > knowledge_cutoff:
        raise DecisionContextRejected(f"DECISION_CONTEXT_{family.upper()}_OUTSIDE_CUTOFF")
    _verify_job(
        conn,
        job_id=job_id,
        expected_command=MEMBER_COMMANDS[family],
        knowledge_cutoff=knowledge_cutoff,
        expected_scope=(
            f"NSE:{symbol}:{payload['session_date']}"
            if family == "spot_features"
            else (
                f"NSE:{symbol}:{','.join(payload['timeframes'])}:{member_market.isoformat()}"
                if family == "multi_timeframe"
                else (f"NSE:{symbol}:{member_market.isoformat()}" if family == "har_rv" else None)
            )
        ),
        expected_config_hash=(manifest if family in {"spot_features", "multi_timeframe", "har_rv"} else None),
    )
    return {
        "build_id": build_id,
        "version": version,
        "payload_sha256": record["payload_sha256"],
        "source_manifest_sha256": manifest,
        "source_pins": source_pins,
        "payload": payload,
        "job_id": job_id,
        "market_as_of": member_market,
        "knowledge_cutoff": member_knowledge,
        "published_at": published_clock,
        "decision_eligibility_asserted": False,
    }


def publish(
    conn: Any,
    *,
    symbol: str,
    instrument_token: int,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
    feature_set_version: str,
    member_build_ids: dict[str, str],
    freshness_assessment: dict[str, Any] | None = None,
    require_freshness_assessment: bool = False,
    evidence_policy: dict[str, Any] | None = None,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Atomically publish one complete context and its active head/outbox intent."""
    if (
        not isinstance(symbol, str)
        or not symbol
        or symbol != symbol.strip()
        or symbol != symbol.upper()
        or any(character.isspace() for character in symbol)
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_SYMBOL_INVALID")
    if type(instrument_token) is not int or instrument_token <= 0:
        raise DecisionContextRejected("DECISION_CONTEXT_INSTRUMENT_TOKEN_INVALID")
    if not isinstance(feature_set_version, str) or not feature_set_version.strip():
        raise DecisionContextRejected("DECISION_CONTEXT_FEATURE_SET_VERSION_REQUIRED")
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise DecisionContextRejected("DECISION_CONTEXT_ACTOR_REQUIRED")
    if (
        not isinstance(code_revision, str)
        or len(code_revision) != 40
        or any(character not in "0123456789abcdef" for character in code_revision)
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_CODE_REVISION_INVALID")
    market = _clock(market_as_of, "MARKET_AS_OF")
    knowledge = _clock(knowledge_cutoff, "KNOWLEDGE_CUTOFF")
    now = datetime.now(UTC)
    if market > knowledge or knowledge > now:
        raise DecisionContextRejected("DECISION_CONTEXT_CUTOFF_ORDER_INVALID")
    if (
        not isinstance(member_build_ids, dict)
        or set(member_build_ids) != set(MEMBER_KEYS)
        or any(not _pin(value) for value in member_build_ids.values())
        or len(set(member_build_ids.values())) != len(MEMBER_KEYS)
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_EXACT_MEMBER_PINS_REQUIRED")
    if type(require_freshness_assessment) is not bool:
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_REQUIREMENT_INVALID")
    if require_freshness_assessment and freshness_assessment is None:
        raise DecisionContextRejected("DECISION_CONTEXT_FRESHNESS_ASSESSMENT_REQUIRED")
    _validate_freshness_assessment(freshness_assessment, member_build_ids)

    initialize(conn)
    members: dict[str, Any] = {}
    for family in MEMBER_KEYS:
        build_id = member_build_ids[family]
        if family == "option_chain":
            member = _option_chain_member(
                conn,
                feature_revision_id=build_id,
                symbol=symbol,
                market_as_of=market,
                knowledge_cutoff=knowledge,
            )
        else:
            member = _gold_member(
                conn,
                family=family,
                build_id=build_id,
                symbol=symbol,
                instrument_token=instrument_token,
                market_as_of=market,
                knowledge_cutoff=knowledge,
            )
        members[family] = member
    bundle_evidence = (
        medallion_evidence_registry.persist_bundle_evidence(
            conn, symbol=symbol, members=members, policy=evidence_policy
        )
        if evidence_policy is not None
        else None
    )
    member_manifest = _canonical(
        {
            family: {
                "build_id": member["build_id"],
                "version": member["version"],
                "payload_sha256": member["payload_sha256"],
                "source_manifest_sha256": member["source_manifest_sha256"],
                "job_id": member["job_id"],
                "market_as_of": _iso(member["market_as_of"], "MEMBER_MARKET_AS_OF"),
                "knowledge_cutoff": _iso(member["knowledge_cutoff"], "MEMBER_KNOWLEDGE_CUTOFF"),
                "published_at": _iso(member["published_at"], "MEMBER_PUBLISHED_AT"),
                "source_pins": member["source_pins"],
            }
            for family, member in members.items()
        }
    )
    member_manifest_sha = _sha(member_manifest)
    payload_doc = {
        "version": VERSION,
        "symbol": symbol,
        "instrument": f"NSE:{symbol}",
        "instrument_token": instrument_token,
        "market_as_of": market.isoformat(),
        "knowledge_cutoff": knowledge.isoformat(),
        "feature_set_version": feature_set_version,
        "members": {
            family: {
                "build_id": member["build_id"],
                "version": member["version"],
                "payload_sha256": member["payload_sha256"],
                "source_manifest_sha256": member["source_manifest_sha256"],
                "job_id": member["job_id"],
                "market_as_of": _iso(member["market_as_of"], "MEMBER_MARKET_AS_OF"),
                "knowledge_cutoff": _iso(member["knowledge_cutoff"], "MEMBER_KNOWLEDGE_CUTOFF"),
                "published_at": _iso(member["published_at"], "MEMBER_PUBLISHED_AT"),
                "source_pins": member["source_pins"],
                "payload": member["payload"],
            }
            for family, member in members.items()
        },
        "member_manifest_sha256": member_manifest_sha,
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
    }
    if freshness_assessment is not None:
        payload_doc["freshness_assessment"] = freshness_assessment
    if bundle_evidence is not None:
        payload_doc["evidence"] = bundle_evidence
    payload = _canonical(payload_doc)
    payload_sha = _sha(payload)
    bundle_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                instrument_token,
                market.isoformat(),
                knowledge.isoformat(),
                feature_set_version,
                member_manifest_sha,
                payload_sha,
            ]
        )
    )
    existing = conn.execute(
        'SELECT payload_sha256 FROM "gold"."decision_context_bundles" WHERE bundle_id=?',
        [bundle_id],
    ).fetchone()
    if existing is not None:
        if existing[0] != payload_sha:
            raise DecisionContextRejected("DECISION_CONTEXT_IMMUTABLE_BUNDLE_CONFLICT")
        read(conn, bundle_id=bundle_id)
        return {
            "status": "ALREADY_PUBLISHED",
            "bundle_id": bundle_id,
            "payload_sha256": payload_sha,
            "decision_eligibility_asserted": False,
        }

    head = conn.execute(
        """
        SELECT publication_seq,market_as_of,knowledge_cutoff
        FROM "gold"."decision_context_heads" WHERE symbol=?
        """,
        [symbol],
    ).fetchone()
    if head is not None and (
        market < _clock(head[1], "HEAD_MARKET_AS_OF") or knowledge < _clock(head[2], "HEAD_KNOWLEDGE_CUTOFF")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_PUBLICATION_WOULD_ROLL_BACK_HEAD")
    sequence = int(head[0]) + 1 if head is not None else 1
    published_at = datetime.now(UTC)
    ledger = AuditLedger(conn)
    job_id = ledger.plan_job(
        command_name=COMMAND,
        actor_id=actor_id,
        scope_ref=f"NSE:{symbol}:{market.isoformat()}",
        code_revision=code_revision,
        config_hash=member_manifest_sha,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."decision_context_bundles" VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                [
                    bundle_id,
                    VERSION,
                    symbol,
                    instrument_token,
                    market,
                    knowledge,
                    sequence,
                    feature_set_version,
                    member_manifest_sha,
                    member_manifest,
                    payload,
                    payload_sha,
                    job_id,
                    published_at,
                    True,
                    False,
                ],
            )
            conn.execute(
                """
                INSERT INTO "gold"."decision_context_heads"
                    (symbol,bundle_id,publication_seq,market_as_of,knowledge_cutoff,published_at)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT (symbol) DO UPDATE SET
                    bundle_id=excluded.bundle_id,
                    publication_seq=excluded.publication_seq,
                    market_as_of=excluded.market_as_of,
                    knowledge_cutoff=excluded.knowledge_cutoff,
                    published_at=excluded.published_at
                """,
                [symbol, bundle_id, sequence, market, knowledge, published_at],
            )
            conn.execute(
                """
                INSERT INTO medallion_audit.decision_context_outbox
                    (event_id,bundle_id,symbol,publication_seq,payload_sha256,status,created_at,delivered_at)
                VALUES (?,?,?,?,?,'PENDING',?,NULL)
                """,
                [bundle_id, bundle_id, symbol, sequence, payload_sha, published_at],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "PUBLISHED",
        "bundle_id": bundle_id,
        "payload_sha256": payload_sha,
        "publication_seq": sequence,
        "published_at": published_at,
        "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def read(conn: Any, *, bundle_id: str) -> dict[str, Any]:
    """Read one exact context bundle and verify its immutable publication record."""
    if not _pin(bundle_id):
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_ID_INVALID")
    row = conn.execute(
        """
        SELECT version,symbol,instrument_token,market_as_of,knowledge_cutoff,
               publication_seq,feature_set_version,member_manifest_sha256,
               members,payload,payload_sha256,job_id,published_at,
               publication_asserted,decision_eligibility_asserted
        FROM "gold"."decision_context_bundles" WHERE bundle_id=?
        """,
        [bundle_id],
    ).fetchone()
    if row is None:
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_NOT_FOUND")
    (
        version,
        symbol,
        token,
        market,
        knowledge,
        sequence,
        feature_set,
        manifest,
        members_value,
        payload_value,
        payload_sha,
        job_id,
        published_at,
        publication,
        eligible,
    ) = row
    members_raw, payload = bytes(members_value), bytes(payload_value)
    if (
        version != VERSION
        or publication is not True
        or eligible is not False
        or _sha(members_raw) != manifest
        or _sha(payload) != payload_sha
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_INTEGRITY_FAILURE")
    try:
        members = json.loads(members_raw)
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_PAYLOAD_INVALID") from exc
    if (
        not isinstance(members, dict)
        or not isinstance(document, dict)
        or not isinstance(document.get("members"), dict)
        or any(not isinstance(document["members"].get(family), dict) for family in MEMBER_KEYS)
        or _canonical(members) != members_raw
        or _canonical(document) != payload
        or set(members) != set(MEMBER_KEYS)
        or document.get("version") != VERSION
        or document.get("symbol") != symbol
        or document.get("instrument_token") != token
        or document.get("market_as_of") != _clock(market, "MARKET_AS_OF").isoformat()
        or document.get("knowledge_cutoff") != _clock(knowledge, "KNOWLEDGE_CUTOFF").isoformat()
        or document.get("feature_set_version") != feature_set
        or document.get("member_manifest_sha256") != manifest
        or (document.get("freshness_assessment") is not None and (
            not isinstance(document.get("freshness_assessment"), dict)
            or document["freshness_assessment"].get("decision_eligibility_asserted") is not False
            or not _pin(document["freshness_assessment"].get("policy_sha256"))
        ))
        or document.get("publication_asserted") is not True
        or document.get("decision_eligibility_asserted") is not False
        or set(document.get("members", {})) != set(MEMBER_KEYS)
        or any(
            document["members"][family].get("build_id") != members[family].get("build_id")
            or document["members"][family].get("payload_sha256") != members[family].get("payload_sha256")
            for family in MEMBER_KEYS
        )
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_SEMANTIC_MISMATCH")
    payload_manifest = {
        family: {
            key: document["members"][family].get(key)
            for key in (
                "build_id",
                "version",
                "payload_sha256",
                "source_manifest_sha256",
                "job_id",
                "market_as_of",
                "knowledge_cutoff",
                "published_at",
                "source_pins",
            )
        }
        for family in MEMBER_KEYS
    }
    if _canonical(payload_manifest) != members_raw:
        raise DecisionContextRejected("DECISION_CONTEXT_MEMBER_MANIFEST_MISMATCH")
    _validate_freshness_assessment(document.get("freshness_assessment"), {
        family: str(members[family].get("build_id")) for family in MEMBER_KEYS
    })
    if document.get("evidence") is not None:
        try:
            medallion_evidence_registry.verify_bundle_evidence(
                conn, document["evidence"], symbol=str(symbol), members=document["members"]
            )
        except medallion_evidence_registry.EvidenceRegistryRejected as exc:
            raise DecisionContextRejected("DECISION_CONTEXT_EVIDENCE_REGISTRY_INVALID") from exc
    expected_id = _sha(
        _canonical(
            [
                VERSION,
                symbol,
                token,
                _clock(market, "MARKET_AS_OF").isoformat(),
                _clock(knowledge, "KNOWLEDGE_CUTOFF").isoformat(),
                feature_set,
                manifest,
                payload_sha,
            ]
        )
    )
    if expected_id != bundle_id:
        raise DecisionContextRejected("DECISION_CONTEXT_BUNDLE_IDENTITY_MISMATCH")
    _verify_job(
        conn,
        job_id=job_id,
        expected_command=COMMAND,
        knowledge_cutoff=None,
    )
    outbox = conn.execute(
        """
        SELECT bundle_id,publication_seq,payload_sha256,status
        FROM medallion_audit.decision_context_outbox WHERE event_id=?
        """,
        [bundle_id],
    ).fetchall()
    if (
        len(outbox) != 1
        or outbox[0][:3] != (bundle_id, sequence, payload_sha)
        or outbox[0][3] not in {"PENDING", "DELIVERED"}
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_OUTBOX_MISSING_OR_INVALID")
    _clock(published_at, "PUBLISHED_AT")
    return {
        "bundle_id": bundle_id,
        "symbol": symbol,
        "instrument_token": token,
        "market_as_of": market,
        "knowledge_cutoff": knowledge,
        "publication_seq": sequence,
        "feature_set_version": feature_set,
        "members": document["members"],
        "member_manifest_sha256": manifest,
        "payload": document,
        "payload_sha256": payload_sha,
        "job_id": job_id,
        "published_at": published_at,
        "publication_asserted": True,
        "decision_eligibility_asserted": False,
    }


def read_head(conn: Any, *, symbol: str) -> dict[str, Any]:
    """Resolve only the explicitly published head; no latest-Gold discovery."""
    row = conn.execute(
        """
        SELECT bundle_id,publication_seq,market_as_of,knowledge_cutoff
        FROM "gold"."decision_context_heads" WHERE symbol=?
        """,
        [symbol],
    ).fetchone()
    if row is None:
        raise DecisionContextRejected("DECISION_CONTEXT_HEAD_NOT_FOUND")
    record = read(conn, bundle_id=str(row[0]))
    if (
        record["publication_seq"] != row[1]
        or _clock(record["market_as_of"], "HEAD_MARKET_AS_OF") != _clock(row[2], "HEAD_MARKET_AS_OF")
        or _clock(record["knowledge_cutoff"], "HEAD_KNOWLEDGE_CUTOFF") != _clock(row[3], "HEAD_KNOWLEDGE_CUTOFF")
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_HEAD_MISMATCH")
    return record


def pending_outbox(conn: Any, *, limit: int = 100) -> list[dict[str, Any]]:
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise DecisionContextRejected("DECISION_CONTEXT_OUTBOX_LIMIT_INVALID")
    rows = conn.execute(
        """
        SELECT event_id,bundle_id,symbol,publication_seq,payload_sha256,created_at
        FROM medallion_audit.decision_context_outbox
        WHERE status='PENDING'
        ORDER BY created_at,event_id LIMIT ?
        """,
        [limit],
    ).fetchall()
    return [
        {
            "event_id": row[0],
            "bundle_id": row[1],
            "symbol": row[2],
            "publication_seq": row[3],
            "payload_sha256": row[4],
            "created_at": row[5],
        }
        for row in rows
    ]


def replay(
    conn: Any,
    *,
    bundle_id: str,
    actor_id: str,
    code_revision: str,
) -> dict[str, Any]:
    """Revalidate every exact member build and reproduce one published bundle."""
    stored = read(conn, bundle_id=bundle_id)
    document = stored["payload"]
    member_build_ids = {family: str(document["members"][family]["build_id"]) for family in MEMBER_KEYS}
    evidence_document = document.get("evidence")
    evidence_policy = (
        evidence_document.get("policy_snapshot")
        if isinstance(evidence_document, dict)
        else None
    )
    if isinstance(evidence_policy, dict) and isinstance(evidence_document, dict):
        policy_impact = evidence_document.get("policy_impact")
        if isinstance(policy_impact, dict):
            strategy_config = policy_impact.get("strategy_config")
            if isinstance(strategy_config, dict):
                evidence_policy = {**evidence_policy, "strategy_config": strategy_config}
        else:
            # Exact replay of pre-impact bundles must preserve their original payload.
            evidence_policy = {**evidence_policy, "policy_impact_enabled": False}
    result = publish(
        conn,
        symbol=str(stored["symbol"]),
        instrument_token=int(stored["instrument_token"]),
        market_as_of=_clock(stored["market_as_of"], "MARKET_AS_OF"),
        knowledge_cutoff=_clock(stored["knowledge_cutoff"], "KNOWLEDGE_CUTOFF"),
        feature_set_version=str(stored["feature_set_version"]),
        member_build_ids=member_build_ids,
        freshness_assessment=document.get("freshness_assessment"),
        evidence_policy=evidence_policy,
        actor_id=actor_id,
        code_revision=code_revision,
    )
    if (
        result.get("status") != "ALREADY_PUBLISHED"
        or result.get("bundle_id") != bundle_id
        or result.get("payload_sha256") != stored["payload_sha256"]
    ):
        raise DecisionContextRejected("DECISION_CONTEXT_EXACT_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED",
        "bundle_id": bundle_id,
        "payload_sha256": stored["payload_sha256"],
        "decision_eligibility_asserted": False,
    }


def verify_member(
    conn: Any,
    *,
    family: str,
    build_id: str,
    symbol: str,
    instrument_token: int,
    market_as_of: datetime,
    knowledge_cutoff: datetime,
) -> dict[str, Any]:
    """Verify one exact Gold build/revision without publishing a context."""
    market = _clock(market_as_of, "COVERAGE_MARKET_AS_OF")
    knowledge = _clock(knowledge_cutoff, "COVERAGE_KNOWLEDGE_CUTOFF")
    if family == "option_chain":
        member = _option_chain_member(
            conn, feature_revision_id=build_id, symbol=symbol,
            market_as_of=market, knowledge_cutoff=knowledge,
        )
    elif family in MEMBER_KEYS:
        member = _gold_member(
            conn, family=family, build_id=build_id, symbol=symbol,
            instrument_token=instrument_token, market_as_of=market,
            knowledge_cutoff=knowledge,
        )
    else:
        raise DecisionContextRejected("DECISION_CONTEXT_MEMBER_FAMILY_UNSUPPORTED")
    if member.get("build_id") != build_id or member.get("decision_eligibility_asserted") is not False:
        raise DecisionContextRejected("DECISION_CONTEXT_COVERAGE_MEMBER_INVALID")
    timeframe_market_as_of: dict[str, str] = {}
    if family == "multi_timeframe":
        payload = member.get("payload")
        features = payload.get("timeframes_features") if isinstance(payload, dict) else None
        if isinstance(features, dict):
            for timeframe, item in features.items():
                if isinstance(timeframe, str) and isinstance(item, dict) and item.get("latest_bucket_end") is not None:
                    timeframe_market_as_of[timeframe] = _iso(
                        item["latest_bucket_end"], "MULTI_TIMEFRAME_BUCKET_END"
                    )
    return {
        "family": family,
        "build_id": build_id,
        "version": member["version"],
        "payload_sha256": member["payload_sha256"],
        "market_as_of": _iso(member["market_as_of"], "COVERAGE_MEMBER_MARKET_AS_OF"),
        "knowledge_cutoff": _iso(member["knowledge_cutoff"], "COVERAGE_MEMBER_KNOWLEDGE_CUTOFF"),
        "published_at": _iso(member["published_at"], "COVERAGE_MEMBER_PUBLISHED_AT"),
        "timeframe_market_as_of": timeframe_market_as_of,
        "decision_eligibility_asserted": False,
    }

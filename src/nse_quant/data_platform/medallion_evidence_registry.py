"""Immutable evidence-family registry, strategy policy snapshots and evaluations.

This layer records what was evaluated and which versioned policy assigns its
role. It does not execute gates, calculate scores, size positions or grant
decision/execution eligibility.
"""
from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

REGISTRY_VERSION = "medallion-evidence-registry@1"
POLICY_SNAPSHOT_VERSION = "medallion-evidence-policy-snapshot@1"
EVALUATION_VERSION = "medallion-evidence-evaluation@1"

FAMILY_DEFINITIONS: dict[str, dict[str, str]] = {
    "spot_features": {"evidence_id": "nse.medallion.spot-features", "source": "gold.spot_feature_builds"},
    "multi_timeframe": {"evidence_id": "nse.medallion.multi-timeframe", "source": "gold.multi_timeframe_builds"},
    "har_rv": {"evidence_id": "nse.medallion.har-rv", "source": "gold.har_rv_builds_v2"},
    "vrp": {"evidence_id": "nse.medallion.vrp", "source": "gold.vrp_builds"},
    "institutional_regime": {
        "evidence_id": "nse.medallion.institutional-regime",
        "source": "gold.institutional_regime_builds",
    },
    "option_chain": {"evidence_id": "nse.medallion.option-chain", "source": "gold.option_chain_feature_sets"},
}
ALLOWED_ROLES = {
    "hard_gate", "soft_score", "confirmation", "contradiction",
    "observation", "veto", "risk_sizing",
}


class EvidenceRegistryRejected(ValueError):
    """Evidence registry or policy snapshot failed its immutable contract."""


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def normalize_policy_snapshot(policy: dict[str, Any]) -> dict[str, Any]:
    """Canonicalize a strategy-scoped policy snapshot and verify supplied pins."""
    if not isinstance(policy, dict):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_DOCUMENT_INVALID")
    strategy_id = policy.get("strategy_id")
    policy_id = policy.get("policy_id")
    policy_version = policy.get("policy_version")
    roles = policy.get("family_roles")
    if any(
        not isinstance(value, str) or not value or value != value.strip()
        for value in (strategy_id, policy_id, policy_version)
    ):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_IDENTITY_INVALID")
    if not isinstance(roles, dict) or set(roles) != set(FAMILY_DEFINITIONS):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_FAMILY_SCOPE_INVALID")
    if any(not isinstance(role, str) or role not in ALLOWED_ROLES for role in roles.values()):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_ROLE_INVALID")
    if policy.get("version") not in (None, POLICY_SNAPSHOT_VERSION):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_SNAPSHOT_VERSION_INVALID")
    if policy.get("registry_version") not in (None, REGISTRY_VERSION):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_REGISTRY_VERSION_INVALID")
    if policy.get("decision_eligibility_asserted") not in (None, False):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_ELIGIBILITY_INVALID")
    strategy_config = policy.get("strategy_config")
    if strategy_config is not None:
        if not isinstance(strategy_config, dict):
            raise EvidenceRegistryRejected("EVIDENCE_STRATEGY_CONFIG_INVALID")
        strategy_config_sha = _sha(_canonical(strategy_config))
        strategy_version_id = _sha(_canonical([strategy_id, strategy_config_sha]))
    else:
        supplied_strategy_config_sha = policy.get("strategy_config_sha256")
        supplied_strategy_version_id = policy.get("strategy_version_id")
        if (
            not isinstance(supplied_strategy_config_sha, str)
            or not isinstance(supplied_strategy_version_id, str)
            or not _pin(supplied_strategy_config_sha)
            or not _pin(supplied_strategy_version_id)
        ):
            raise EvidenceRegistryRejected("EVIDENCE_STRATEGY_VERSION_PINS_INVALID")
        strategy_config_sha = supplied_strategy_config_sha
        strategy_version_id = supplied_strategy_version_id
        if _sha(_canonical([strategy_id, strategy_config_sha])) != strategy_version_id:
            raise EvidenceRegistryRejected("EVIDENCE_STRATEGY_VERSION_ID_MISMATCH")
    document = {
        "version": POLICY_SNAPSHOT_VERSION,
        "registry_version": REGISTRY_VERSION,
        "strategy_id": strategy_id,
        "strategy_version_id": strategy_version_id,
        "strategy_config_sha256": strategy_config_sha,
        "policy_id": policy_id,
        "policy_version": policy_version,
        "family_roles": {family: roles[family] for family in sorted(FAMILY_DEFINITIONS)},
        "decision_eligibility_asserted": False,
    }
    policy_sha = _sha(_canonical(document))
    snapshot_id = _sha(_canonical([POLICY_SNAPSHOT_VERSION, policy_sha]))
    if policy.get("policy_sha256") not in (None, policy_sha):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_SNAPSHOT_HASH_MISMATCH")
    if policy.get("snapshot_id") not in (None, snapshot_id):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_SNAPSHOT_ID_MISMATCH")
    return {**document, "policy_sha256": policy_sha, "snapshot_id": snapshot_id}


def initialize(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."evidence_policy_snapshots" (
            snapshot_id VARCHAR PRIMARY KEY,
            strategy_id VARCHAR NOT NULL,
            strategy_version_id VARCHAR NOT NULL,
            policy_id VARCHAR NOT NULL,
            policy_version VARCHAR NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."evidence_evaluations" (
            evaluation_id VARCHAR PRIMARY KEY,
            symbol VARCHAR NOT NULL,
            evidence_family VARCHAR NOT NULL,
            source_build_id VARCHAR NOT NULL,
            source_payload_sha256 VARCHAR NOT NULL,
            policy_snapshot_id VARCHAR NOT NULL,
            role VARCHAR NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    expected_policy_columns = (
        "snapshot_id", "strategy_id", "strategy_version_id", "policy_id",
        "policy_version", "payload", "payload_sha256", "created_at",
    )
    expected_evaluation_columns = (
        "evaluation_id", "symbol", "evidence_family", "source_build_id",
        "source_payload_sha256", "policy_snapshot_id", "role", "payload",
        "payload_sha256", "created_at",
    )
    policy_columns = tuple(
        str(row[1]) for row in conn.execute(
            "PRAGMA table_info('gold.evidence_policy_snapshots')"
        ).fetchall()
    )
    evaluation_columns = tuple(
        str(row[1]) for row in conn.execute(
            "PRAGMA table_info('gold.evidence_evaluations')"
        ).fetchall()
    )
    if policy_columns != expected_policy_columns or evaluation_columns != expected_evaluation_columns:
        raise EvidenceRegistryRejected("EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED")


def persist_bundle_evidence(
    conn: Any,
    *,
    symbol: str,
    members: dict[str, Any],
    policy: dict[str, Any],
) -> dict[str, Any]:
    """Persist immutable policy/evaluation records and return context references."""
    snapshot = normalize_policy_snapshot(policy)
    initialize(conn)
    snapshot_raw = _canonical(snapshot)
    old_snapshot = conn.execute(
        'SELECT strategy_id,strategy_version_id,policy_id,policy_version,payload,payload_sha256 '
        'FROM "gold"."evidence_policy_snapshots" WHERE snapshot_id=?',
        [snapshot["snapshot_id"]],
    ).fetchone()
    if old_snapshot is None:
        conn.execute(
            'INSERT INTO "gold"."evidence_policy_snapshots" VALUES (?,?,?,?,?,?,?,?)',
            [
                snapshot["snapshot_id"],
                snapshot["strategy_id"],
                snapshot["strategy_version_id"],
                snapshot["policy_id"],
                snapshot["policy_version"],
                snapshot_raw,
                _sha(snapshot_raw),
                datetime.now(UTC),
            ],
        )
    elif (
        tuple(old_snapshot[:4]) != (
            snapshot["strategy_id"],
            snapshot["strategy_version_id"],
            snapshot["policy_id"],
            snapshot["policy_version"],
        )
        or bytes(old_snapshot[4]) != snapshot_raw
        or old_snapshot[5] != _sha(snapshot_raw)
    ):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_SNAPSHOT_IMMUTABLE_CONFLICT")

    references: dict[str, Any] = {}
    for family in sorted(FAMILY_DEFINITIONS):
        member = members.get(family)
        if not isinstance(member, dict):
            raise EvidenceRegistryRejected("EVIDENCE_MEMBER_MISSING")
        build_id, payload_sha = member.get("build_id"), member.get("payload_sha256")
        payload = member.get("payload")
        if not _pin(build_id) or not _pin(payload_sha) or not isinstance(payload, dict):
            raise EvidenceRegistryRejected("EVIDENCE_MEMBER_SOURCE_PIN_INVALID")
        role = snapshot["family_roles"][family]
        evidence_document = {
            "version": EVALUATION_VERSION,
            "registry_version": REGISTRY_VERSION,
            "evidence_id": FAMILY_DEFINITIONS[family]["evidence_id"],
            "family": family,
            "symbol": symbol,
            "source_build_id": build_id,
            "source_payload_sha256": payload_sha,
            "source_market_as_of": member["market_as_of"].isoformat(),
            "source_knowledge_cutoff": member["knowledge_cutoff"].isoformat(),
            "role": role,
            "source_payload_verified": True,
            "authority_applied": False,
            "decision_eligibility_asserted": False,
        }
        evaluation_raw = _canonical(evidence_document)
        evaluation_sha = _sha(evaluation_raw)
        evaluation_id = _sha(_canonical([
            EVALUATION_VERSION, symbol, family, build_id, payload_sha,
            snapshot["snapshot_id"], role, evaluation_sha,
        ]))
        old = conn.execute(
            'SELECT payload,payload_sha256 FROM "gold"."evidence_evaluations" WHERE evaluation_id=?',
            [evaluation_id],
        ).fetchone()
        if old is None:
            conn.execute(
                'INSERT INTO "gold"."evidence_evaluations" VALUES (?,?,?,?,?,?,?,?,?,?)',
                [
                    evaluation_id,
                    symbol,
                    family,
                    build_id,
                    payload_sha,
                    snapshot["snapshot_id"],
                    role,
                    evaluation_raw,
                    evaluation_sha,
                    datetime.now(UTC),
                ],
            )
        elif bytes(old[0]) != evaluation_raw or old[1] != evaluation_sha:
            raise EvidenceRegistryRejected("EVIDENCE_EVALUATION_IMMUTABLE_CONFLICT")
        references[family] = {
            "evaluation_id": evaluation_id,
            "evaluation_sha256": evaluation_sha,
            "source_build_id": build_id,
            "source_payload_sha256": payload_sha,
            "role": role,
        }
    return {
        "registry_version": REGISTRY_VERSION,
        "policy_snapshot_id": snapshot["snapshot_id"],
        "policy_snapshot_sha256": snapshot["policy_sha256"],
        "policy_snapshot": snapshot,
        "evaluations": references,
        "decision_eligibility_asserted": False,
    }


def verify_bundle_evidence(conn: Any, evidence: object, *, symbol: str, members: dict[str, Any]) -> None:
    """Verify all persisted policy/evaluation references embedded in a context."""
    if not isinstance(evidence, dict) or evidence.get("registry_version") != REGISTRY_VERSION:
        raise EvidenceRegistryRejected("EVIDENCE_CONTEXT_REGISTRY_INVALID")
    if evidence.get("decision_eligibility_asserted") is not False:
        raise EvidenceRegistryRejected("EVIDENCE_CONTEXT_ELIGIBILITY_INVALID")
    snapshot = normalize_policy_snapshot(evidence.get("policy_snapshot", {}))
    if (
        evidence.get("policy_snapshot_id") != snapshot["snapshot_id"]
        or evidence.get("policy_snapshot_sha256") != snapshot["policy_sha256"]
        or not isinstance(evidence.get("evaluations"), dict)
        or set(evidence["evaluations"]) != set(FAMILY_DEFINITIONS)
    ):
        raise EvidenceRegistryRejected("EVIDENCE_CONTEXT_POLICY_REFERENCE_INVALID")
    initialize(conn)
    stored_snapshot = conn.execute(
        'SELECT strategy_id,strategy_version_id,policy_id,policy_version,payload,payload_sha256 '
        'FROM "gold"."evidence_policy_snapshots" WHERE snapshot_id=?',
        [snapshot["snapshot_id"]],
    ).fetchone()
    snapshot_raw = _canonical(snapshot)
    if (
        stored_snapshot is None
        or tuple(stored_snapshot[:4]) != (
            snapshot["strategy_id"],
            snapshot["strategy_version_id"],
            snapshot["policy_id"],
            snapshot["policy_version"],
        )
        or bytes(stored_snapshot[4]) != snapshot_raw
        or stored_snapshot[5] != _sha(snapshot_raw)
    ):
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_SNAPSHOT_NOT_PERSISTED")
    for family in sorted(FAMILY_DEFINITIONS):
        reference = evidence["evaluations"][family]
        member = members.get(family)
        if not isinstance(reference, dict) or not isinstance(member, dict):
            raise EvidenceRegistryRejected("EVIDENCE_CONTEXT_MEMBER_REFERENCE_INVALID")
        evaluation_id = reference.get("evaluation_id")
        row = conn.execute(
            """
            SELECT symbol,evidence_family,source_build_id,source_payload_sha256,
                   policy_snapshot_id,role,payload,payload_sha256
            FROM "gold"."evidence_evaluations" WHERE evaluation_id=?
            """,
            [evaluation_id],
        ).fetchone()
        if row is None:
            raise EvidenceRegistryRejected("EVIDENCE_EVALUATION_NOT_PERSISTED")
        raw = bytes(row[6])
        try:
            document = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise EvidenceRegistryRejected("EVIDENCE_EVALUATION_PAYLOAD_INVALID") from exc
        expected_id = _sha(_canonical([
            EVALUATION_VERSION, symbol, family, member.get("build_id"),
            member.get("payload_sha256"), snapshot["snapshot_id"],
            snapshot["family_roles"][family], row[7],
        ]))
        if (
            row[:6] != (
                symbol, family, member.get("build_id"), member.get("payload_sha256"),
                snapshot["snapshot_id"], snapshot["family_roles"][family],
            )
            or _sha(raw) != row[7]
            or _canonical(document) != raw
            or evaluation_id != expected_id
            or reference.get("evaluation_sha256") != row[7]
            or reference.get("source_build_id") != member.get("build_id")
            or reference.get("source_payload_sha256") != member.get("payload_sha256")
            or reference.get("role") != snapshot["family_roles"][family]
            or document.get("authority_applied") is not False
            or document.get("decision_eligibility_asserted") is not False
        ):
            raise EvidenceRegistryRejected("EVIDENCE_EVALUATION_REFERENCE_MISMATCH")

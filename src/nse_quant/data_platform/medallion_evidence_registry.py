"""Immutable Medallion evidence, policy, and research-governance records.

This layer records immutable evidence evaluations, strategy/experiment
artifacts and research approval events. It computes bounded policy-impact
projections but does not calculate scores, size positions or grant
decision/execution eligibility.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any, TypeGuard

from nse_quant.core.regime_registry import is_canonical_regime_label
from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    loads,
)
from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes as _canonical,
)
from nse_quant.data_platform.json_codec import (
    is_sha256_hex as _pin,
)
from nse_quant.data_platform.json_codec import (
    sha256_hex as _sha,
)

REGISTRY_VERSION = "medallion-evidence-registry@1"
POLICY_SNAPSHOT_VERSION = "medallion-evidence-policy-snapshot@1"
EVALUATION_VERSION = "medallion-evidence-evaluation@1"
POLICY_IMPACT_VERSION = "medallion-evidence-policy-impact@1"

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
    "hard_gate",
    "soft_score",
    "confirmation",
    "contradiction",
    "observation",
    "veto",
    "risk_sizing",
}


class EvidenceRegistryRejected(ValueError):
    """Evidence registry or policy snapshot failed its immutable contract."""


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
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."research_governance_records" (
            record_id VARCHAR PRIMARY KEY,
            record_type VARCHAR NOT NULL,
            artifact_id VARCHAR NOT NULL,
            artifact_sha256 VARCHAR NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        )
        """
    )

    expected_policy_columns = (
        "snapshot_id",
        "strategy_id",
        "strategy_version_id",
        "policy_id",
        "policy_version",
        "payload",
        "payload_sha256",
        "created_at",
    )
    expected_evaluation_columns = (
        "evaluation_id",
        "symbol",
        "evidence_family",
        "source_build_id",
        "source_payload_sha256",
        "policy_snapshot_id",
        "role",
        "payload",
        "payload_sha256",
        "created_at",
    )
    policy_columns = tuple(
        str(row[1]) for row in conn.execute("PRAGMA table_info('gold.evidence_policy_snapshots')").fetchall()
    )
    evaluation_columns = tuple(
        str(row[1]) for row in conn.execute("PRAGMA table_info('gold.evidence_evaluations')").fetchall()
    )
    governance_columns = tuple(
        str(row[1]) for row in conn.execute("PRAGMA table_info('gold.research_governance_records')").fetchall()
    )
    if (
        policy_columns != expected_policy_columns
        or evaluation_columns != expected_evaluation_columns
        or governance_columns != GOVERNANCE_RECORD_COLUMNS
    ):
        raise EvidenceRegistryRejected("EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED")


def _finite_number(value: object) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _impact_result(
    *,
    family: str,
    role: str,
    payload: dict[str, Any],
    strategy_config: dict[str, Any] | None,
) -> dict[str, str]:
    """Apply only the currently charter-defined, source-published hard-gate semantics."""
    result = {
        "role": role,
        "status": "NOT_EVALUATED",
        "effect": "NO_DECISION_EFFECT",
        "reason": "ROLE_SEMANTICS_NOT_APPROVED",
    }
    if role == "observation":
        return {
            **result,
            "status": "OBSERVATION_ONLY",
            "reason": "OBSERVATION_ROLE_HAS_NO_DECISION_EFFECT",
        }
    if role == "confirmation":
        return {
            **result,
            "status": "UNRESOLVED_BLOCKED",
            "effect": "WOULD_BLOCK_NEW_ENTRY",
            "reason": "CONFIRMATION_CRITERIA_NOT_APPROVED",
        }
    if role != "hard_gate":
        return {
            **result,
            "status": "UNRESOLVED_BLOCKED",
            "effect": "WOULD_BLOCK_NEW_ENTRY",
        }

    result["effect"] = "WOULD_BLOCK_NEW_ENTRY"
    result["status"] = "UNRESOLVED_BLOCKED"
    if strategy_config is None:
        result["reason"] = "STRATEGY_CONFIG_NOT_PINNED"
        return result

    if family == "vrp":
        gate = payload.get("gate")
        vrp_policy = strategy_config.get("vrp_gate")
        configured_minimum = vrp_policy.get("minimum_vrp") if isinstance(vrp_policy, dict) else None
        published_minimum = gate.get("configured_minimum_vrp") if isinstance(gate, dict) else None
        if (
            not isinstance(gate, dict)
            or not isinstance(vrp_policy, dict)
            or not _finite_number(configured_minimum)
            or not _finite_number(published_minimum)
            or float(configured_minimum) != float(published_minimum)
        ):
            result["reason"] = "VRP_POLICY_THRESHOLD_MISSING_OR_MISMATCHED"
            return result
        if gate.get("available") is not True or type(gate.get("passed")) is not bool:
            result["reason"] = "VRP_PUBLISHED_GATE_UNAVAILABLE_OR_INVALID"
            return result
        if gate["passed"]:
            return {
                **result,
                "status": "PASSED",
                "effect": "WOULD_NOT_BLOCK_NEW_ENTRY",
                "reason": "PUBLISHED_VRP_GATE_PASSED",
            }
        result["status"] = "BLOCKED"
        result["reason"] = "PUBLISHED_VRP_GATE_FAILED"
        return result

    if family == "institutional_regime":
        regime = payload.get("result")
        regime_policy = strategy_config.get("regime_policy")
        if not isinstance(regime, dict):
            result["reason"] = "INSTITUTIONAL_REGIME_RESULT_MISSING"
            return result
        if regime.get("research_only") is not False or regime.get("eligibility_approved") is not True:
            result["reason"] = "INSTITUTIONAL_REGIME_DECISION_USE_NOT_APPROVED"
            return result
        if regime.get("thresholds_provisional") is not False:
            result["reason"] = "INSTITUTIONAL_REGIME_THRESHOLDS_NOT_APPROVED"
            return result
        if regime.get("available") is not True or regime.get("complete") is not True:
            result["reason"] = "INSTITUTIONAL_REGIME_INCOMPLETE"
            return result
        label = regime.get("regime_label")
        if not isinstance(label, str) or not is_canonical_regime_label(label):
            result["reason"] = "INSTITUTIONAL_REGIME_LABEL_NOT_CANONICAL"
            return result
        if not isinstance(regime_policy, dict):
            result["reason"] = "STRATEGY_REGIME_POLICY_NOT_PINNED"
            return result
        allowed = regime_policy.get("allowed_regimes")
        blocked = regime_policy.get("blocked_regimes", [])
        if (
            not isinstance(allowed, list)
            or not allowed
            or not isinstance(blocked, list)
            or any(not isinstance(item, str) or not is_canonical_regime_label(item) for item in [*allowed, *blocked])
            or bool(set(allowed) & set(blocked))
        ):
            result["reason"] = "STRATEGY_REGIME_ALLOWLIST_INVALID"
            return result
        if label in blocked or label not in allowed:
            result["status"] = "BLOCKED"
            result["reason"] = "INSTITUTIONAL_REGIME_NOT_ALLOWED_BY_STRATEGY"
            return result
        return {
            **result,
            "status": "PASSED",
            "effect": "WOULD_NOT_BLOCK_NEW_ENTRY",
            "reason": "INSTITUTIONAL_REGIME_ALLOWED_BY_STRATEGY",
        }

    result["reason"] = "HARD_GATE_FAMILY_SEMANTICS_NOT_IMPLEMENTED"
    return result


def evaluate_policy_impact(
    snapshot: dict[str, Any],
    *,
    symbol: str,
    members: dict[str, Any],
    strategy_config: object,
) -> dict[str, Any]:
    """Build a deterministic, read-only assessment from exact pinned Gold payloads."""
    config = strategy_config if isinstance(strategy_config, dict) else None
    config_sha = snapshot["strategy_config_sha256"]
    if config is not None and _sha(_canonical(config)) != config_sha:
        raise EvidenceRegistryRejected("EVIDENCE_POLICY_IMPACT_STRATEGY_CONFIG_MISMATCH")

    families: dict[str, Any] = {}
    for family in sorted(FAMILY_DEFINITIONS):
        member = members.get(family)
        if not isinstance(member, dict) or not isinstance(member.get("payload"), dict):
            raise EvidenceRegistryRejected("EVIDENCE_POLICY_IMPACT_MEMBER_INVALID")
        impact = _impact_result(
            family=family,
            role=snapshot["family_roles"][family],
            payload=member["payload"],
            strategy_config=config,
        )
        families[family] = {
            **impact,
            "source_build_id": member.get("build_id"),
            "source_payload_sha256": member.get("payload_sha256"),
        }

    blocking = sorted(family for family, item in families.items() if item["effect"] == "WOULD_BLOCK_NEW_ENTRY")
    hard_gates = sorted(family for family, item in families.items() if item["role"] == "hard_gate")
    passed = sorted(family for family, item in families.items() if item["status"] == "PASSED")
    unresolved = sorted(
        family for family, item in families.items() if item["status"] in {"NOT_EVALUATED", "UNRESOLVED_BLOCKED"}
    )
    document = {
        "version": POLICY_IMPACT_VERSION,
        "policy_snapshot_id": snapshot["snapshot_id"],
        "policy_snapshot_sha256": snapshot["policy_sha256"],
        "strategy_id": snapshot["strategy_id"],
        "strategy_version_id": snapshot["strategy_version_id"],
        "strategy_config_sha256": config_sha,
        "strategy_config": config,
        "symbol": symbol,
        "families": families,
        "summary": {
            "status": "BLOCKED"
            if blocking
            else (
                "PARTIAL" if unresolved else ("NO_BLOCKING_HARD_GATE_REPORTED" if passed else "NO_HARD_GATE_EVALUATED")
            ),
            "would_block_new_entries": bool(blocking),
            "blocking_families": blocking,
            "hard_gate_families": hard_gates,
            "passed_hard_gates": passed,
            "unresolved_families": unresolved,
        },
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
    }
    digest = _sha(_canonical(document))
    return {
        **document,
        "assessment_sha256": digest,
        "assessment_id": _sha(_canonical([POLICY_IMPACT_VERSION, digest])),
    }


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
    strategy_config = policy.get("strategy_config")
    if isinstance(strategy_config, dict):
        strategy_artifact = normalize_strategy_version(snapshot["strategy_id"], strategy_config)
        strategy_raw = _canonical(strategy_artifact)
        strategy_sha = _sha(strategy_raw)
        _persist_governance_record(
            conn,
            record_type="STRATEGY_VERSION",
            artifact_id=strategy_artifact["strategy_version_id"],
            artifact_sha256=strategy_sha,
            payload=strategy_artifact,
        )
    snapshot_raw = _canonical(snapshot)
    old_snapshot = conn.execute(
        "SELECT strategy_id,strategy_version_id,policy_id,policy_version,payload,payload_sha256 "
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
        tuple(old_snapshot[:4])
        != (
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
        evaluation_id = _sha(
            _canonical(
                [
                    EVALUATION_VERSION,
                    symbol,
                    family,
                    build_id,
                    payload_sha,
                    snapshot["snapshot_id"],
                    role,
                    evaluation_sha,
                ]
            )
        )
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
    result: dict[str, Any] = {
        "registry_version": REGISTRY_VERSION,
        "policy_snapshot_id": snapshot["snapshot_id"],
        "policy_snapshot_sha256": snapshot["policy_sha256"],
        "policy_snapshot": snapshot,
        "evaluations": references,
        "decision_eligibility_asserted": False,
    }
    if policy.get("policy_impact_enabled", True) is not False:
        result["policy_impact"] = evaluate_policy_impact(
            snapshot,
            symbol=symbol,
            members=members,
            strategy_config=policy.get("strategy_config"),
        )
    return result


def _catalog_table_columns(conn: Any, *, schema: str, table: str) -> tuple[str, ...]:
    """Read table columns without PRAGMA errors for absent schemas or tables."""
    rows = conn.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema=? AND table_name=?
        ORDER BY ordinal_position
        """,
        [schema, table],
    ).fetchall()
    return tuple(str(row[0]) for row in rows)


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
    # Verification is part of context read/replay and must never initialize
    # or mutate the registry. Check the existing schema through catalog reads.
    expected_columns = {
        "evidence_policy_snapshots": (
            "snapshot_id",
            "strategy_id",
            "strategy_version_id",
            "policy_id",
            "policy_version",
            "payload",
            "payload_sha256",
            "created_at",
        ),
        "evidence_evaluations": (
            "evaluation_id",
            "symbol",
            "evidence_family",
            "source_build_id",
            "source_payload_sha256",
            "policy_snapshot_id",
            "role",
            "payload",
            "payload_sha256",
            "created_at",
        ),
    }
    for table, expected in expected_columns.items():
        actual = _catalog_table_columns(conn, schema="gold", table=table)
        if actual != expected:
            raise EvidenceRegistryRejected("EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED")

    stored_snapshot = conn.execute(
        "SELECT strategy_id,strategy_version_id,policy_id,policy_version,payload,payload_sha256 "
        'FROM "gold"."evidence_policy_snapshots" WHERE snapshot_id=?',
        [snapshot["snapshot_id"]],
    ).fetchone()
    snapshot_raw = _canonical(snapshot)
    if (
        stored_snapshot is None
        or tuple(stored_snapshot[:4])
        != (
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
            document = loads(raw)
        except (UnicodeDecodeError, JSONDecodeError) as exc:
            raise EvidenceRegistryRejected("EVIDENCE_EVALUATION_PAYLOAD_INVALID") from exc
        expected_id = _sha(
            _canonical(
                [
                    EVALUATION_VERSION,
                    symbol,
                    family,
                    member.get("build_id"),
                    member.get("payload_sha256"),
                    snapshot["snapshot_id"],
                    snapshot["family_roles"][family],
                    row[7],
                ]
            )
        )
        if (
            row[:6]
            != (
                symbol,
                family,
                member.get("build_id"),
                member.get("payload_sha256"),
                snapshot["snapshot_id"],
                snapshot["family_roles"][family],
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

    # Legacy contexts remain readable; newly published contexts pin this assessment.
    policy_impact = evidence.get("policy_impact")
    if policy_impact is not None:
        if not isinstance(policy_impact, dict):
            raise EvidenceRegistryRejected("EVIDENCE_POLICY_IMPACT_INVALID")
        expected_impact = evaluate_policy_impact(
            snapshot,
            symbol=symbol,
            members=members,
            strategy_config=policy_impact.get("strategy_config"),
        )
        if _canonical(policy_impact) != _canonical(expected_impact):
            raise EvidenceRegistryRejected("EVIDENCE_POLICY_IMPACT_REFERENCE_MISMATCH")


# Research governance records extend this Medallion-owned registry. They are
# immutable research artifacts and approval events, not evidence-policy
# snapshots and never decision/execution authorization.
STRATEGY_VERSION_ARTIFACT_VERSION = "medallion-strategy-version@1"
EXPERIMENT_DEFINITION_VERSION = "medallion-experiment-definition@1"
RESEARCH_APPROVAL_VERSION = "medallion-research-approval@1"
GOVERNANCE_RECORD_TYPES = {
    "STRATEGY_VERSION",
    "EXPERIMENT_DEFINITION",
    "APPROVAL",
}
GOVERNANCE_RECORD_COLUMNS = (
    "record_id",
    "record_type",
    "artifact_id",
    "artifact_sha256",
    "payload",
    "payload_sha256",
    "created_at",
)


def _governance_schema(conn: Any) -> None:
    columns = _catalog_table_columns(conn, schema="gold", table="research_governance_records")
    if columns != GOVERNANCE_RECORD_COLUMNS:
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_SCHEMA_UNSUPPORTED")


def _identity(value: object, code: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise EvidenceRegistryRejected(code)
    return value


def normalize_strategy_version(
    strategy_id: str,
    strategy_config: dict[str, Any],
) -> dict[str, Any]:
    """Build the immutable strategy artifact using the existing strategy hash."""
    _identity(strategy_id, "RESEARCH_STRATEGY_ID_INVALID")
    if not isinstance(strategy_config, dict):
        raise EvidenceRegistryRejected("RESEARCH_STRATEGY_CONFIG_INVALID")
    config_sha = _sha(_canonical(strategy_config))
    strategy_version_id = _sha(_canonical([strategy_id, config_sha]))
    return {
        "version": STRATEGY_VERSION_ARTIFACT_VERSION,
        "strategy_id": strategy_id,
        "strategy_version_id": strategy_version_id,
        "strategy_config_sha256": config_sha,
        "strategy_config": strategy_config,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
    }


def normalize_experiment_definition(
    experiment_id: str,
    *,
    strategy_version_id: str,
    definition: dict[str, Any],
) -> dict[str, Any]:
    """Build an immutable experiment definition pinned to one strategy version."""
    _identity(experiment_id, "RESEARCH_EXPERIMENT_ID_INVALID")
    if not _pin(strategy_version_id):
        raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_STRATEGY_VERSION_PIN_INVALID")
    if not isinstance(definition, dict):
        raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_DEFINITION_INVALID")
    definition_sha = _sha(_canonical(definition))
    experiment_version_id = _sha(
        _canonical(
            [
                EXPERIMENT_DEFINITION_VERSION,
                experiment_id,
                strategy_version_id,
                definition_sha,
            ]
        )
    )
    return {
        "version": EXPERIMENT_DEFINITION_VERSION,
        "experiment_id": experiment_id,
        "experiment_version_id": experiment_version_id,
        "strategy_version_id": strategy_version_id,
        "definition_sha256": definition_sha,
        "definition": definition,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
    }


def _validate_research_artifact(
    record_type: str,
    artifact_id: str,
    artifact_sha256: str,
    payload: dict[str, Any],
) -> None:
    if record_type == "STRATEGY_VERSION":
        strategy_id = payload.get("strategy_id")
        strategy_config = payload.get("strategy_config")
        config_sha = _sha(_canonical(strategy_config)) if isinstance(strategy_config, dict) else None
        if (
            payload.get("version") != STRATEGY_VERSION_ARTIFACT_VERSION
            or not isinstance(strategy_id, str)
            or not isinstance(strategy_config, dict)
            or payload.get("strategy_config_sha256") != config_sha
            or payload.get("strategy_version_id") != _sha(_canonical([strategy_id, config_sha]))
            or artifact_id != payload.get("strategy_version_id")
            or payload.get("decision_eligibility_asserted") is not False
            or payload.get("execution_authorized") is not False
        ):
            raise EvidenceRegistryRejected("RESEARCH_STRATEGY_ARTIFACT_INTEGRITY_FAILED")
    elif record_type == "EXPERIMENT_DEFINITION":
        experiment_id = payload.get("experiment_id")
        strategy_version_id = payload.get("strategy_version_id")
        definition = payload.get("definition")
        definition_sha = _sha(_canonical(definition)) if isinstance(definition, dict) else None
        expected_id = _sha(
            _canonical(
                [
                    EXPERIMENT_DEFINITION_VERSION,
                    experiment_id,
                    strategy_version_id,
                    definition_sha,
                ]
            )
        )
        if (
            payload.get("version") != EXPERIMENT_DEFINITION_VERSION
            or not isinstance(experiment_id, str)
            or not experiment_id
            or not _pin(strategy_version_id)
            or not isinstance(definition, dict)
            or payload.get("definition_sha256") != definition_sha
            or payload.get("experiment_version_id") != expected_id
            or artifact_id != expected_id
            or payload.get("decision_eligibility_asserted") is not False
            or payload.get("execution_authorized") is not False
        ):
            raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_ARTIFACT_INTEGRITY_FAILED")
    else:
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_ARTIFACT_TYPE_INVALID")
    if not _pin(artifact_sha256) or artifact_sha256 != _sha(_canonical(payload)):
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_ARTIFACT_HASH_MISMATCH")


def _persist_governance_record(
    conn: Any,
    *,
    record_type: str,
    artifact_id: str,
    artifact_sha256: str,
    payload: dict[str, Any],
) -> str:
    if record_type not in GOVERNANCE_RECORD_TYPES:
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_RECORD_TYPE_INVALID")
    raw = _canonical(payload)
    payload_sha = _sha(raw)
    record_id = _sha(_canonical([REGISTRY_VERSION, record_type, artifact_id, payload_sha]))
    old = conn.execute(
        """
        SELECT record_type,artifact_id,artifact_sha256,payload,payload_sha256
        FROM gold.research_governance_records WHERE record_id=?
        """,
        [record_id],
    ).fetchone()
    if old is None:
        conn.execute(
            "INSERT INTO gold.research_governance_records VALUES (?,?,?,?,?,?,?)",
            [
                record_id,
                record_type,
                artifact_id,
                artifact_sha256,
                raw,
                payload_sha,
                datetime.now(UTC),
            ],
        )
    elif (
        old[0] != record_type
        or old[1] != artifact_id
        or old[2] != artifact_sha256
        or bytes(old[3]) != raw
        or old[4] != payload_sha
    ):
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_RECORD_IMMUTABLE_CONFLICT")
    return record_id


def _read_governance_record(conn: Any, record_id: str) -> tuple[str, str, str, dict[str, Any]] | None:
    row = conn.execute(
        """
        SELECT record_type,artifact_id,artifact_sha256,payload,payload_sha256
        FROM gold.research_governance_records WHERE record_id=?
        """,
        [record_id],
    ).fetchone()
    if row is None:
        return None
    raw = bytes(row[3])
    try:
        payload = loads(raw)
    except (UnicodeDecodeError, JSONDecodeError) as exc:
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_PAYLOAD_INVALID") from exc
    if (
        not isinstance(payload, dict)
        or _sha(raw) != row[4]
        or _canonical(payload) != raw
        or record_id != _sha(_canonical([REGISTRY_VERSION, row[0], row[1], row[4]]))
    ):
        raise EvidenceRegistryRejected("RESEARCH_GOVERNANCE_RECORD_INTEGRITY_FAILED")
    return str(row[0]), str(row[1]), str(row[2]), payload


def persist_strategy_version(
    conn: Any,
    *,
    strategy_id: str,
    strategy_config: dict[str, Any],
) -> dict[str, Any]:
    """Persist an immutable strategy definition; never approve it implicitly."""
    artifact = normalize_strategy_version(strategy_id, strategy_config)
    initialize(conn)
    _governance_schema(conn)
    raw = _canonical(artifact)
    artifact_sha = _sha(raw)
    record_id = _persist_governance_record(
        conn,
        record_type="STRATEGY_VERSION",
        artifact_id=artifact["strategy_version_id"],
        artifact_sha256=artifact_sha,
        payload=artifact,
    )
    return {**artifact, "artifact_sha256": artifact_sha, "record_id": record_id}


def persist_experiment_definition(
    conn: Any,
    *,
    experiment_id: str,
    strategy_version_id: str,
    definition: dict[str, Any],
) -> dict[str, Any]:
    """Persist an immutable experiment definition against an existing strategy version."""
    artifact = normalize_experiment_definition(
        experiment_id,
        strategy_version_id=strategy_version_id,
        definition=definition,
    )
    initialize(conn)
    _governance_schema(conn)
    strategy_row = conn.execute(
        """
        SELECT record_id FROM gold.research_governance_records
        WHERE record_type='STRATEGY_VERSION' AND artifact_id=?
        """,
        [strategy_version_id],
    ).fetchall()
    if len(strategy_row) != 1:
        raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_STRATEGY_VERSION_NOT_REGISTERED")
    strategy_record = _read_governance_record(conn, str(strategy_row[0][0]))
    if strategy_record is None or strategy_record[0] != "STRATEGY_VERSION" or strategy_record[1] != strategy_version_id:
        raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_STRATEGY_VERSION_INVALID")
    _validate_research_artifact(
        strategy_record[0],
        strategy_record[1],
        strategy_record[2],
        strategy_record[3],
    )
    raw = _canonical(artifact)
    artifact_sha = _sha(raw)
    record_id = _persist_governance_record(
        conn,
        record_type="EXPERIMENT_DEFINITION",
        artifact_id=artifact["experiment_version_id"],
        artifact_sha256=artifact_sha,
        payload=artifact,
    )
    return {**artifact, "artifact_sha256": artifact_sha, "record_id": record_id}


def record_research_approval(
    conn: Any,
    *,
    artifact_type: str,
    artifact_id: str,
    decision: str,
    approver: str,
    rationale: str,
    decided_at: datetime,
    supersedes_approval_id: str | None = None,
) -> dict[str, Any]:
    """Append an explicit research-only approval/rejection for a pinned artifact."""
    if artifact_type not in {"STRATEGY_VERSION", "EXPERIMENT_DEFINITION"}:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_ARTIFACT_TYPE_INVALID")
    _identity(artifact_id, "RESEARCH_APPROVAL_ARTIFACT_ID_INVALID")
    if decision not in {"APPROVED", "REJECTED"}:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_DECISION_INVALID")
    _identity(approver, "RESEARCH_APPROVER_REQUIRED")
    _identity(rationale, "RESEARCH_APPROVAL_RATIONALE_REQUIRED")
    if not isinstance(decided_at, datetime) or decided_at.tzinfo is None or decided_at.utcoffset() is None:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_TIMESTAMP_MUST_BE_AWARE")
    initialize(conn)
    _governance_schema(conn)
    artifact_rows = conn.execute(
        """
        SELECT record_id,artifact_sha256 FROM gold.research_governance_records
        WHERE record_type=? AND artifact_id=?
        """,
        [artifact_type, artifact_id],
    ).fetchall()
    if len(artifact_rows) != 1:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_ARTIFACT_NOT_REGISTERED")
    artifact_record = _read_governance_record(conn, str(artifact_rows[0][0]))
    if artifact_record is None or artifact_record[0] != artifact_type:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_ARTIFACT_INVALID")
    _validate_research_artifact(
        artifact_record[0],
        artifact_record[1],
        artifact_record[2],
        artifact_record[3],
    )
    if artifact_type == "EXPERIMENT_DEFINITION":
        parent = verify_research_approval(
            conn,
            artifact_type="STRATEGY_VERSION",
            artifact_id=str(artifact_record[3]["strategy_version_id"]),
        )
        if parent.get("verified") is not True:
            raise EvidenceRegistryRejected("RESEARCH_EXPERIMENT_STRATEGY_VERSION_NOT_APPROVED")
    # Validate the existing approval chain before appending a superseding event.
    verify_research_approval(
        conn,
        artifact_type=artifact_type,
        artifact_id=artifact_id,
    )
    prior_rows = conn.execute(
        """
        SELECT record_id FROM gold.research_governance_records
        WHERE record_type='APPROVAL' AND artifact_id=?
        """,
        [artifact_id],
    ).fetchall()
    prior: list[tuple[datetime, str, dict[str, Any]]] = []
    for item in prior_rows:
        approval_id = str(item[0])
        record = _read_governance_record(conn, approval_id)
        if record is None or record[0] != "APPROVAL":
            raise EvidenceRegistryRejected("RESEARCH_APPROVAL_HISTORY_INVALID")
        stamp = datetime.fromisoformat(str(record[3].get("decided_at", "")))
        prior.append((stamp, approval_id, record[3]))
    prior.sort(key=lambda item: item[0])
    if prior and prior[-1][0] >= decided_at.astimezone(UTC):
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_TIMESTAMP_NOT_MONOTONIC")
    expected_previous = prior[-1][1] if prior else None
    if supersedes_approval_id != expected_previous:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_SUPERSESSION_MISMATCH")
    approval = {
        "version": RESEARCH_APPROVAL_VERSION,
        "artifact_type": artifact_type,
        "artifact_id": artifact_id,
        "artifact_sha256": str(artifact_rows[0][1]),
        "decision": decision,
        "approver": approver,
        "rationale": rationale,
        "decided_at": decided_at.astimezone(UTC).isoformat(),
        "scope": "research_only",
        "supersedes_approval_id": supersedes_approval_id,
        "research_execution_permitted": False,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
    }
    raw = _canonical(approval)
    approval_sha = _sha(raw)
    approval_id = _persist_governance_record(
        conn,
        record_type="APPROVAL",
        artifact_id=artifact_id,
        artifact_sha256=str(artifact_rows[0][1]),
        payload=approval,
    )
    return {**approval, "approval_id": approval_id, "approval_sha256": approval_sha}


def verify_research_approval(
    conn: Any,
    *,
    artifact_type: str,
    artifact_id: str,
) -> dict[str, Any]:
    """Read-only verification of the latest append-only research approval."""
    if artifact_type not in {"STRATEGY_VERSION", "EXPERIMENT_DEFINITION"}:
        raise EvidenceRegistryRejected("RESEARCH_APPROVAL_ARTIFACT_TYPE_INVALID")
    _identity(artifact_id, "RESEARCH_APPROVAL_ARTIFACT_ID_INVALID")
    _governance_schema(conn)
    artifact_rows = conn.execute(
        """
        SELECT record_id,artifact_sha256 FROM gold.research_governance_records
        WHERE record_type=? AND artifact_id=?
        """,
        [artifact_type, artifact_id],
    ).fetchall()
    if len(artifact_rows) != 1:
        return {
            "verified": False,
            "reason": "RESEARCH_ARTIFACT_NOT_REGISTERED",
            "artifact_type": artifact_type,
            "artifact_id": artifact_id,
        }
    artifact = _read_governance_record(conn, str(artifact_rows[0][0]))
    if (
        artifact is None
        or artifact[0] != artifact_type
        or artifact[1] != artifact_id
        or artifact[2] != str(artifact_rows[0][1])
    ):
        raise EvidenceRegistryRejected("RESEARCH_ARTIFACT_INTEGRITY_FAILED")
    _validate_research_artifact(
        artifact[0],
        artifact[1],
        artifact[2],
        artifact[3],
    )
    if artifact_type == "EXPERIMENT_DEFINITION":
        parent = verify_research_approval(
            conn,
            artifact_type="STRATEGY_VERSION",
            artifact_id=str(artifact[3]["strategy_version_id"]),
        )
        if parent.get("verified") is not True:
            return {
                "verified": False,
                "reason": "RESEARCH_EXPERIMENT_PARENT_STRATEGY_NOT_APPROVED",
                "artifact_type": artifact_type,
                "artifact_id": artifact_id,
                "strategy_version_id": artifact[3]["strategy_version_id"],
                "research_execution_permitted": False,
                "decision_eligibility_asserted": False,
                "execution_authorized": False,
            }
    rows = conn.execute(
        """
        SELECT record_id FROM gold.research_governance_records
        WHERE record_type='APPROVAL' AND artifact_id=?
        """,
        [artifact_id],
    ).fetchall()
    approvals: list[tuple[datetime, str, dict[str, Any]]] = []
    for row in rows:
        approval_id = str(row[0])
        record = _read_governance_record(conn, approval_id)
        if record is None or record[0] != "APPROVAL":
            raise EvidenceRegistryRejected("RESEARCH_APPROVAL_HISTORY_INVALID")
        document = record[3]
        try:
            stamp = datetime.fromisoformat(str(document["decided_at"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise EvidenceRegistryRejected("RESEARCH_APPROVAL_TIMESTAMP_INVALID") from exc
        if (
            document.get("version") != RESEARCH_APPROVAL_VERSION
            or document.get("artifact_type") != artifact_type
            or document.get("artifact_id") != artifact_id
            or document.get("artifact_sha256") != artifact[2]
            or record[2] != artifact[2]
            or document.get("scope") != "research_only"
            or document.get("research_execution_permitted") is not False
            or document.get("decision_eligibility_asserted") is not False
            or document.get("execution_authorized") is not False
            or document.get("decision") not in {"APPROVED", "REJECTED"}
            or not isinstance(document.get("approver"), str)
            or not document["approver"]
            or not isinstance(document.get("rationale"), str)
            or not document["rationale"]
            or stamp.tzinfo is None
            or stamp.utcoffset() is None
        ):
            raise EvidenceRegistryRejected("RESEARCH_APPROVAL_RECORD_INVALID")
        approvals.append((stamp.astimezone(UTC), approval_id, document))
    approvals.sort(key=lambda item: item[0])
    previous: str | None = None
    prior_stamp: datetime | None = None
    for stamp, approval_id, document in approvals:
        if document.get("supersedes_approval_id") != previous or (prior_stamp is not None and stamp <= prior_stamp):
            raise EvidenceRegistryRejected("RESEARCH_APPROVAL_HISTORY_FORKED_OR_INVALID")
        previous = approval_id
        prior_stamp = stamp
    if not approvals:
        return {
            "verified": False,
            "reason": "RESEARCH_APPROVAL_NOT_RECORDED",
            "artifact_type": artifact_type,
            "artifact_id": artifact_id,
            "artifact_sha256": artifact[2],
        }
    latest_stamp, latest_id, latest = approvals[-1]
    return {
        "verified": latest["decision"] == "APPROVED",
        "reason": None if latest["decision"] == "APPROVED" else "LATEST_RESEARCH_APPROVAL_REJECTED",
        "artifact_type": artifact_type,
        "artifact_id": artifact_id,
        "artifact_sha256": artifact[2],
        "approval_id": latest_id,
        "decision": latest["decision"],
        "approver": latest["approver"],
        "rationale": latest["rationale"],
        "decided_at": latest_stamp.isoformat(),
        "scope": "research_only",
        "research_execution_permitted": False,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
    }

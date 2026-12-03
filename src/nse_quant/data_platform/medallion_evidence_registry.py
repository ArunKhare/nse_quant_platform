"""Immutable evidence-family registry, strategy policy snapshots and evaluations.

This layer records immutable evidence evaluations and computes a bounded
policy-impact projection from approved, source-published hard-gate semantics.
It does not calculate scores, size positions or grant decision/execution
eligibility.
"""
from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime
from typing import Any, TypeGuard

from nse_quant.core.regime_registry import is_canonical_regime_label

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


def _finite_number(value: object) -> TypeGuard[int | float]:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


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
        configured_minimum = (
            vrp_policy.get("minimum_vrp") if isinstance(vrp_policy, dict) else None
        )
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
        if (
            regime.get("research_only") is not False
            or regime.get("eligibility_approved") is not True
        ):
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
            or any(
                not isinstance(item, str) or not is_canonical_regime_label(item)
                for item in [*allowed, *blocked]
            )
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

    blocking = sorted(
        family for family, item in families.items()
        if item["effect"] == "WOULD_BLOCK_NEW_ENTRY"
    )
    hard_gates = sorted(
        family for family, item in families.items()
        if item["role"] == "hard_gate"
    )
    passed = sorted(
        family for family, item in families.items()
        if item["status"] == "PASSED"
    )
    unresolved = sorted(
        family for family, item in families.items()
        if item["status"] in {"NOT_EVALUATED", "UNRESOLVED_BLOCKED"}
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
            "status": "BLOCKED" if blocking else (
                "PARTIAL" if unresolved else (
                    "NO_BLOCKING_HARD_GATE_REPORTED" if passed else "NO_HARD_GATE_EVALUATED"
                )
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
            "snapshot_id", "strategy_id", "strategy_version_id", "policy_id",
            "policy_version", "payload", "payload_sha256", "created_at",
        ),
        "evidence_evaluations": (
            "evaluation_id", "symbol", "evidence_family", "source_build_id",
            "source_payload_sha256", "policy_snapshot_id", "role", "payload",
            "payload_sha256", "created_at",
        ),
    }
    for table, expected in expected_columns.items():
        actual = tuple(
            str(row[1])
            for row in conn.execute(f"PRAGMA table_info('gold.{table}')").fetchall()
        )
        if actual != expected:
            raise EvidenceRegistryRejected("EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED")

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

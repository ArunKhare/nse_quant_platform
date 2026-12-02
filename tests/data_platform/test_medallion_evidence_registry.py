"""Immutable evidence registry and policy-snapshot tests."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform import medallion_evidence_registry as registry


def _policy(role: str = "observation") -> dict[str, Any]:
    return {
        "strategy_id": "iron_condor_monitor",
        "strategy_config": {"strategy_type": "iron_condor", "enabled": True},
        "policy_id": "iron-condor-evidence-policy",
        "policy_version": "1",
        "family_roles": {family: role for family in registry.FAMILY_DEFINITIONS},
    }


def _members() -> dict[str, dict[str, Any]]:
    now = datetime(2026, 12, 2, tzinfo=UTC)
    return {
        family: {
            "build_id": str(index) * 64,
            "payload_sha256": str(index + 1) * 64,
            "payload": {"family": family},
            "market_as_of": now,
            "knowledge_cutoff": now,
        }
        for index, family in enumerate(registry.FAMILY_DEFINITIONS, start=1)
    }


def test_policy_snapshot_and_evaluation_ids_are_deterministic_and_immutable() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        first = registry.persist_bundle_evidence(conn, symbol="NIFTY", members=members, policy=_policy())
        second = registry.persist_bundle_evidence(conn, symbol="NIFTY", members=members, policy=_policy())
        assert first == second
        assert first["decision_eligibility_asserted"] is False
        assert set(first["evaluations"]) == set(registry.FAMILY_DEFINITIONS)
        assert conn.execute('SELECT count(*) FROM "gold"."evidence_policy_snapshots"').fetchone()[0] == 1
        assert conn.execute('SELECT count(*) FROM "gold"."evidence_evaluations"').fetchone()[0] == 6
        registry.verify_bundle_evidence(conn, first, symbol="NIFTY", members=members)
    finally:
        conn.close()


def test_policy_role_change_creates_distinct_evaluation_identity() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        observation = registry.persist_bundle_evidence(conn, symbol="NIFTY", members=members, policy=_policy())
        hard_gate = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=_policy("hard_gate")
        )
        assert observation["policy_snapshot_id"] != hard_gate["policy_snapshot_id"]
        assert observation["evaluations"]["vrp"]["evaluation_id"] != hard_gate["evaluations"]["vrp"]["evaluation_id"]
    finally:
        conn.close()


@pytest.mark.parametrize(
    "mutate",
    [
        lambda policy: policy.update(family_roles={"spot_features": "hard_gate"}),
        lambda policy: policy["family_roles"].update({"spot_features": "execute"}),
    ],
)
def test_invalid_policy_scope_or_role_is_rejected(mutate) -> None:
    policy = _policy()
    mutate(policy)
    with pytest.raises(registry.EvidenceRegistryRejected):
        registry.normalize_policy_snapshot(policy)



def test_policy_snapshot_rejects_version_or_eligibility_tampering() -> None:
    policy = _policy()
    policy["version"] = "unsupported"
    with pytest.raises(registry.EvidenceRegistryRejected, match="EVIDENCE_POLICY_SNAPSHOT_VERSION_INVALID"):
        registry.normalize_policy_snapshot(policy)

    policy = _policy()
    policy["decision_eligibility_asserted"] = True
    with pytest.raises(registry.EvidenceRegistryRejected, match="EVIDENCE_POLICY_ELIGIBILITY_INVALID"):
        registry.normalize_policy_snapshot(policy)


def test_registry_rejects_schema_drift() -> None:
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("CREATE SCHEMA gold")
        conn.execute('CREATE TABLE "gold"."evidence_policy_snapshots" (snapshot_id VARCHAR)')
        with pytest.raises(registry.EvidenceRegistryRejected, match="EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED"):
            registry.initialize(conn)
    finally:
        conn.close()


def test_policy_snapshot_metadata_tampering_is_detected() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=_policy()
        )
        conn.execute(
            'UPDATE "gold"."evidence_policy_snapshots" SET strategy_id=? WHERE snapshot_id=?',
            ["other_strategy", evidence["policy_snapshot_id"]],
        )
        with pytest.raises(registry.EvidenceRegistryRejected, match="EVIDENCE_POLICY_SNAPSHOT_NOT_PERSISTED"):
            registry.verify_bundle_evidence(conn, evidence, symbol="NIFTY", members=members)
    finally:
        conn.close()


def test_evaluation_reference_tampering_is_rejected() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        evidence = registry.persist_bundle_evidence(conn, symbol="NIFTY", members=members, policy=_policy())
        evidence["evaluations"]["vrp"]["role"] = "veto"
        with pytest.raises(registry.EvidenceRegistryRejected):
            registry.verify_bundle_evidence(conn, evidence, symbol="NIFTY", members=members)
    finally:
        conn.close()

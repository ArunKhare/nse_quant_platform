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
        policy_snapshot_count = conn.execute(
            'SELECT count(*) FROM "gold"."evidence_policy_snapshots"'
        ).fetchone()
        evaluation_count = conn.execute(
            'SELECT count(*) FROM "gold"."evidence_evaluations"'
        ).fetchone()
        assert policy_snapshot_count is not None
        assert evaluation_count is not None
        assert policy_snapshot_count[0] == 1
        assert evaluation_count[0] == 6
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



def test_policy_impact_uses_exact_published_vrp_gate_and_pinned_strategy_threshold() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["vrp"] = "hard_gate"
        policy["strategy_config"]["vrp_gate"] = {"minimum_vrp": 0.02}
        members = _members()
        members["vrp"]["payload"] = {
            "gate": {
                "available": True,
                "passed": True,
                "configured_minimum_vrp": 0.02,
                "effective_minimum_vrp": 0.03,
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]
        assert impact["families"]["vrp"]["status"] == "PASSED"
        assert impact["families"]["vrp"]["effect"] == "WOULD_NOT_BLOCK_NEW_ENTRY"
        assert impact["summary"]["would_block_new_entries"] is False
        assert impact["decision_eligibility_asserted"] is False
        assert impact["execution_authorized"] is False
        registry.verify_bundle_evidence(conn, evidence, symbol="NIFTY", members=members)
    finally:
        conn.close()


def test_policy_impact_fails_closed_on_vrp_threshold_mismatch() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["vrp"] = "hard_gate"
        policy["strategy_config"]["vrp_gate"] = {"minimum_vrp": 0.01}
        members = _members()
        members["vrp"]["payload"] = {
            "gate": {
                "available": True,
                "passed": True,
                "configured_minimum_vrp": 0.02,
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]["families"]["vrp"]
        assert impact["status"] == "UNRESOLVED_BLOCKED"
        assert impact["effect"] == "WOULD_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "VRP_POLICY_THRESHOLD_MISSING_OR_MISMATCHED"
        assert evidence["policy_impact"]["summary"]["would_block_new_entries"] is True
    finally:
        conn.close()


def test_policy_impact_blocks_research_mode_provisional_institutional_regime() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["institutional_regime"] = "hard_gate"
        policy["strategy_config"]["regime_policy"] = {
            "allowed_regimes": ["HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"],
            "blocked_regimes": [],
        }
        members = _members()
        members["institutional_regime"]["payload"] = {
            "result": {
                "available": True,
                "complete": True,
                "mode": "observation",
                "research_only": True,
                "eligibility_approved": False,
                "thresholds_provisional": True,
                "regime_label": "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]["families"]["institutional_regime"]
        assert impact["status"] == "UNRESOLVED_BLOCKED"
        assert impact["effect"] == "WOULD_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "INSTITUTIONAL_REGIME_DECISION_USE_NOT_APPROVED"
        assert evidence["policy_impact"]["summary"]["would_block_new_entries"] is True
    finally:
        conn.close()


def test_policy_impact_tampering_is_rejected() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=_policy()
        )
        evidence["policy_impact"]["summary"]["would_block_new_entries"] = True
        with pytest.raises(
            registry.EvidenceRegistryRejected,
            match="EVIDENCE_POLICY_IMPACT_REFERENCE_MISMATCH",
        ):
            registry.verify_bundle_evidence(conn, evidence, symbol="NIFTY", members=members)
    finally:
        conn.close()



def test_unresolved_confirmation_role_fails_closed_until_criteria_are_pinned() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["spot_features"] = "confirmation"
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=_members(), policy=policy
        )
        impact = evidence["policy_impact"]["families"]["spot_features"]
        assert impact["status"] == "UNRESOLVED_BLOCKED"
        assert impact["effect"] == "WOULD_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "CONFIRMATION_CRITERIA_NOT_APPROVED"
        assert evidence["policy_impact"]["summary"]["would_block_new_entries"] is True
    finally:
        conn.close()



def test_policy_impact_evaluates_current_iron_condor_role_map_conservatively() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"] = {
            "spot_features": "confirmation",
            "multi_timeframe": "confirmation",
            "har_rv": "observation",
            "vrp": "hard_gate",
            "institutional_regime": "hard_gate",
            "option_chain": "observation",
        }
        policy["strategy_config"].update(
            {
                "vrp_gate": {"minimum_vrp": 0.0},
                "regime_policy": {
                    "allowed_regimes": ["HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"],
                    "blocked_regimes": [],
                },
            }
        )
        members = _members()
        members["vrp"]["payload"] = {
            "gate": {
                "available": True,
                "passed": True,
                "configured_minimum_vrp": 0.0,
                "effective_minimum_vrp": 0.01,
            }
        }
        members["institutional_regime"]["payload"] = {
            "result": {
                "available": True,
                "complete": True,
                "mode": "observation",
                "thresholds_provisional": True,
                "regime_label": "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]
        assert impact["families"]["vrp"]["status"] == "PASSED"
        assert impact["families"]["institutional_regime"]["status"] == "UNRESOLVED_BLOCKED"
        assert impact["families"]["spot_features"]["status"] == "UNRESOLVED_BLOCKED"
        assert impact["families"]["multi_timeframe"]["status"] == "UNRESOLVED_BLOCKED"
        assert impact["families"]["har_rv"]["effect"] == "NO_DECISION_EFFECT"
        assert impact["families"]["option_chain"]["effect"] == "NO_DECISION_EFFECT"
        assert impact["summary"]["status"] == "BLOCKED"
        assert impact["summary"]["would_block_new_entries"] is True
        assert set(impact["summary"]["blocking_families"]) == {
            "institutional_regime",
            "multi_timeframe",
            "spot_features",
        }
    finally:
        conn.close()


def test_policy_impact_accepts_only_canonical_allowed_approved_regime() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["institutional_regime"] = "hard_gate"
        policy["strategy_config"]["regime_policy"] = {
            "allowed_regimes": ["HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"],
            "blocked_regimes": [],
        }
        members = _members()
        members["institutional_regime"]["payload"] = {
            "result": {
                "available": True,
                "complete": True,
                "research_only": False,
                "eligibility_approved": True,
                "thresholds_provisional": False,
                "regime_label": "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]["families"]["institutional_regime"]
        assert impact["status"] == "PASSED"
        assert impact["effect"] == "WOULD_NOT_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "INSTITUTIONAL_REGIME_ALLOWED_BY_STRATEGY"
    finally:
        conn.close()


def test_policy_impact_blocks_failed_published_vrp_gate() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["vrp"] = "hard_gate"
        policy["strategy_config"]["vrp_gate"] = {"minimum_vrp": 0.0}
        members = _members()
        members["vrp"]["payload"] = {
            "gate": {
                "available": True,
                "passed": False,
                "configured_minimum_vrp": 0.0,
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]["families"]["vrp"]
        assert impact["status"] == "BLOCKED"
        assert impact["effect"] == "WOULD_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "PUBLISHED_VRP_GATE_FAILED"
    finally:
        conn.close()



def test_policy_impact_rejects_tampered_content_addressed_strategy_config() -> None:
    conn = duckdb.connect(":memory:")
    try:
        members = _members()
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=_policy()
        )
        evidence["policy_impact"]["strategy_config"]["enabled"] = False
        with pytest.raises(
            registry.EvidenceRegistryRejected,
            match="EVIDENCE_POLICY_IMPACT_STRATEGY_CONFIG_MISMATCH",
        ):
            registry.verify_bundle_evidence(conn, evidence, symbol="NIFTY", members=members)
    finally:
        conn.close()



def test_policy_impact_requires_explicit_regime_decision_use_approval() -> None:
    conn = duckdb.connect(":memory:")
    try:
        policy = _policy()
        policy["family_roles"]["institutional_regime"] = "hard_gate"
        policy["strategy_config"]["regime_policy"] = {
            "allowed_regimes": ["HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"],
            "blocked_regimes": [],
        }
        members = _members()
        members["institutional_regime"]["payload"] = {
            "result": {
                "available": True,
                "complete": True,
                "mode": "decision",
                "thresholds_provisional": False,
                "regime_label": "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
            }
        }
        evidence = registry.persist_bundle_evidence(
            conn, symbol="NIFTY", members=members, policy=policy
        )
        impact = evidence["policy_impact"]["families"]["institutional_regime"]
        assert impact["status"] == "UNRESOLVED_BLOCKED"
        assert impact["effect"] == "WOULD_BLOCK_NEW_ENTRY"
        assert impact["reason"] == "INSTITUTIONAL_REGIME_DECISION_USE_NOT_APPROVED"
    finally:
        conn.close()

def test_bundle_evidence_verification_is_read_only(tmp_path) -> None:
    database = tmp_path / "evidence.duckdb"
    writer = duckdb.connect(str(database))
    members = _members()
    evidence = registry.persist_bundle_evidence(
        writer, symbol="NIFTY", members=members, policy=_policy()
    )
    writer.close()

    reader = duckdb.connect(str(database), read_only=True)
    try:
        registry.verify_bundle_evidence(
            reader, evidence, symbol="NIFTY", members=members
        )
    finally:
        reader.close()


def test_bundle_evidence_verification_fails_closed_without_schema_read_only(tmp_path) -> None:
    database = tmp_path / "empty.duckdb"
    writer = duckdb.connect(str(database))
    writer.close()

    reader = duckdb.connect(str(database), read_only=True)
    try:
        with pytest.raises(
            registry.EvidenceRegistryRejected,
            match="EVIDENCE_REGISTRY_SCHEMA_UNSUPPORTED",
        ):
            registry.verify_bundle_evidence(
                reader,
                {
                    "registry_version": registry.REGISTRY_VERSION,
                    "decision_eligibility_asserted": False,
                    "policy_snapshot": registry.normalize_policy_snapshot(_policy()),
                    "policy_snapshot_id": registry.normalize_policy_snapshot(_policy())["snapshot_id"],
                    "policy_snapshot_sha256": registry.normalize_policy_snapshot(_policy())["policy_sha256"],
                    "evaluations": {
                        family: {} for family in registry.FAMILY_DEFINITIONS
                    },
                },
                symbol="NIFTY",
                members=_members(),
            )
    finally:
        reader.close()


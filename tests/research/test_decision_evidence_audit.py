"""Tests for read-only operational decision and backtest artifact audits."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

import duckdb

from nse_quant.persistence.operational_schema import StoreSchemaRole, initialize_role_schema
from nse_quant.research.decision_evidence_audit import audit_backtest_artifacts, audit_decision_store


def test_decision_store_verifies_existing_role_schema_and_bundle_receipt() -> None:
    conn = duckdb.connect(":memory:")
    try:
        initialize_role_schema(conn, StoreSchemaRole.DECISIONS)
        payload = {
            "version": "medallion-decision-context@1",
            "symbol": "NIFTY",
            "instrument": "NSE:NIFTY",
            "instrument_token": 256265,
            "market_as_of": "2026-12-03T04:30:00+00:00",
            "knowledge_cutoff": "2026-12-03T04:31:00+00:00",
            "feature_set_version": "feature-set-v1",
            "member_manifest_sha256": "a" * 64,
            "publication_asserted": True,
            "members": {
                family: {"build_id": f"{index + 1:064x}"}
                for index, family in enumerate((
                    "spot_features", "multi_timeframe", "har_rv", "vrp",
                    "institutional_regime", "option_chain",
                ))
            },
            "decision_eligibility_asserted": False,
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False)
        payload_sha = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        bundle_id = hashlib.sha256(
            json.dumps(
                [
                    payload["version"], payload["symbol"], payload["instrument_token"],
                    payload["market_as_of"], payload["knowledge_cutoff"],
                    payload["feature_set_version"], payload["member_manifest_sha256"], payload_sha,
                ],
                sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False,
            ).encode("utf-8")
        ).hexdigest()
        conn.execute(
            """
            INSERT INTO decision_context_inbox
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, FALSE)
            """,
            [
                bundle_id, bundle_id, "NIFTY", 1,
                payload_sha,
                raw, "2026-12-03T10:00:00+05:30", "paper-loop-test",
            ],
        )
        result = audit_decision_store(conn)
        assert result["assessment"] == "verified"
        assert result["role_schema"] == "operational_schema.DECISIONS_DDL"
        assert result["decision_context_receipts"]["verified_receipt_count"] == 1
        assert result["decision_context_receipts"]["invalid_receipt_count"] == 0
        assert result["decision_eligibility_asserted"] is False
    finally:
        conn.close()


def test_decision_store_fails_closed_for_receipt_hash_mismatch() -> None:
    conn = duckdb.connect(":memory:")
    try:
        initialize_role_schema(conn, StoreSchemaRole.DECISIONS)
        conn.execute(
            """
            INSERT INTO decision_context_inbox
            VALUES ('event-1','bundle-1','NIFTY',1,?, ?, CURRENT_TIMESTAMP,'paper-loop',FALSE)
            """,
            ["0" * 64, '{"bundle_id":"bundle-1","symbol":"NIFTY"}'],
        )
        result = audit_decision_store(conn)
        assert result["assessment"] == "partial_or_failed"
        assert result["decision_context_receipts"]["assessment"] == "failed"
        assert result["decision_context_receipts"]["invalid_receipt_count"] == 1
    finally:
        conn.close()


def _write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]) if rows else ["ts"])
        writer.writeheader()
        writer.writerows(rows)


def _artifact_dir(path: Path) -> Path:
    path.mkdir()
    summary = {
        "run_id": "run-1",
        "strategy_version_id": "strategy-v1",
        "experiment_family_id": "family-1",
        "experiment_version_id": "experiment-v1",
        "underlying": "NIFTY",
        "start_date": "2026-01-01",
        "end_date": "2026-12-01",
        "snapshot_count": 1,
        "closed_trade_count": 1,
        "trade_leg_fill_observation_count": 2,
    }
    (path / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    _write_csv(path / "decisions.csv", [{"ts": "2026-12-01T09:30:00+05:30", "proposal_id": "proposal-1"}])
    _write_csv(path / "equity_curve.csv", [{"ts": "2026-12-01T09:30:00+05:30", "equity": 100000}])
    _write_csv(
        path / "trades.csv",
        [{
            "proposal_id": "proposal-1",
            "backtest_run_id": "run-1",
            "strategy_version_id": "strategy-v1",
            "experiment_family_id": "family-1",
            "experiment_version_id": "experiment-v1",
        }],
    )
    _write_csv(
        path / "trade_leg_fills.csv",
        [
            {"proposal_id": "proposal-1", "fill_kind": "SIMULATED_ENTRY_FILL"},
            {"proposal_id": "proposal-1", "fill_kind": "EXIT_MARK_ESTIMATE"},
        ],
    )
    return path


def test_backtest_artifact_audit_verifies_lineage_and_marks_exit_estimates(tmp_path: Path) -> None:
    root = _artifact_dir(tmp_path / "run-1")
    result = audit_backtest_artifacts(root)
    assert result["assessment"] == "verified"
    assert result["lineage_consistent"] is True
    assert result["summary"]["run_id"] == "run-1"
    assert result["decision_rows_carry_run_lineage"] is False
    assert result["run_lineage_bound_by_summary_metadata"] is True
    assert result["fill_semantics"] == "simulated_entries_and_exit_mark_estimates_not_broker_fills"
    assert len(result["artifact_manifest_sha256"]) == 64


def test_backtest_artifact_audit_rejects_mixed_trade_lineage(tmp_path: Path) -> None:
    root = _artifact_dir(tmp_path / "run-1")
    with (root / "trades.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "proposal_id", "backtest_run_id", "strategy_version_id",
                "experiment_family_id", "experiment_version_id",
            ],
        )
        writer.writeheader()
        writer.writerow({
            "proposal_id": "proposal-1",
            "backtest_run_id": "different-run",
            "strategy_version_id": "strategy-v1",
            "experiment_family_id": "family-1",
            "experiment_version_id": "experiment-v1",
        })
    result = audit_backtest_artifacts(root)
    assert result["assessment"] == "failed"
    assert "trade_lineage_conflicts_with_summary" in result["reason"]


def test_audit_inputs_are_optional_but_never_claim_verified_when_absent() -> None:
    assert audit_decision_store(None)["assessment"] == "not_supplied"
    assert audit_backtest_artifacts(None)["assessment"] == "not_supplied"

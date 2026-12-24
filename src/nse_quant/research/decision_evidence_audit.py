"""Read-only verification of operational decision receipts and backtest artifacts."""

from __future__ import annotations

import csv
import hashlib
from pathlib import Path
from typing import Any

from nse_quant.data_platform.json_codec import (
    canonical_utf8_bytes,
    is_sha256_hex,
    loads,
    sha256_canonical,
    sha256_hex,
)

DECISION_TABLES = {
    "decisions": {
        "decision_id",
        "ts",
        "run_id",
        "decision_type",
        "proposal_id",
        "strategy",
        "underlying",
        "expiry",
        "payload",
    },
    "gate_results": {
        "gate_result_id",
        "ts",
        "run_id",
        "proposal_id",
        "strategy",
        "gate",
        "passed",
        "reason",
        "details",
    },
    "risk_decisions": {
        "risk_decision_id",
        "ts",
        "run_id",
        "proposal_id",
        "strategy",
        "approved",
        "reasons",
        "checks",
    },
    "decision_evidence": {"evidence_id", "run_id", "ts", "symbol", "plugin", "available", "payload_json"},
    "evidence_snapshots": {"run_id", "ts", "symbol", "plugin_name", "payload_json"},
    "decision_context_inbox": {
        "event_id",
        "bundle_id",
        "symbol",
        "publication_seq",
        "payload_sha256",
        "payload_json",
        "received_at",
        "receiver_id",
        "decision_eligibility_asserted",
    },
}


def _columns(conn: Any, table: str) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='main' AND table_name=?",
            [table],
        ).fetchall()
    }


def audit_decision_store(conn: Any | None) -> dict[str, Any]:
    """Inspect the existing decisions-role schema and received bundle receipts."""
    if conn is None:
        return {
            "assessment": "not_supplied",
            "store_inspected": False,
            "reason": "DECISIONS_DATABASE_PATH_NOT_SUPPLIED",
            "decision_eligibility_asserted": False,
        }

    tables: dict[str, Any] = {}
    for table, required in DECISION_TABLES.items():
        present = (
            conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema='main' AND table_name=? LIMIT 1",
                [table],
            ).fetchone()
            is not None
        )
        if not present:
            tables[table] = {
                "present": False,
                "schema_compatible": False,
                "row_count": None,
                "reason": "TABLE_NOT_PRESENT",
            }
            continue
        columns = _columns(conn, table)
        missing = sorted(required - columns)
        count = int(conn.execute(f'SELECT count(*) FROM main."{table}"').fetchone()[0])
        tables[table] = {
            "present": True,
            "schema_compatible": not missing,
            "missing_columns": missing,
            "row_count": count,
        }

    inbox = tables["decision_context_inbox"]
    receipt_audit: dict[str, Any] = {
        "verified_receipt_count": 0,
        "invalid_receipt_count": 0,
        "decision_eligibility_asserted": False,
        "assessment": "not_assessed",
    }
    if inbox["present"] and inbox["schema_compatible"]:
        rows = conn.execute(
            "SELECT event_id,bundle_id,symbol,publication_seq,payload_sha256,payload_json,"
            "received_at,receiver_id,decision_eligibility_asserted "
            "FROM main.decision_context_inbox ORDER BY publication_seq,bundle_id"
        ).fetchall()
        invalid: list[str] = []
        for row in rows:
            event_id, bundle_id, symbol, sequence, digest, payload, received_at, receiver, eligible = row
            try:
                raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
                decoded = loads(raw)
                canonical = canonical_utf8_bytes(decoded)
                if (
                    not is_sha256_hex(event_id)
                    or event_id != bundle_id
                    or not is_sha256_hex(bundle_id)
                    or not isinstance(symbol, str)
                    or not symbol
                    or type(sequence) is not int
                    or sequence < 1
                    or not isinstance(digest, str)
                    or sha256_hex(canonical) != digest
                    or canonical != raw
                    or not isinstance(decoded, dict)
                    or decoded.get("version") != "medallion-decision-context@1"
                    or decoded.get("symbol") != symbol
                    or decoded.get("instrument") != f"NSE:{symbol}"
                    or decoded.get("publication_asserted") is not True
                    or decoded.get("decision_eligibility_asserted") is not False
                    or type(decoded.get("instrument_token")) is not int
                    or decoded.get("instrument_token", 0) <= 0
                    or not all(
                        isinstance(decoded.get(key), str) and decoded[key]
                        for key in (
                            "market_as_of",
                            "knowledge_cutoff",
                            "feature_set_version",
                        )
                    )
                    or not is_sha256_hex(decoded.get("member_manifest_sha256"))
                    or not isinstance(decoded.get("members"), dict)
                    or set(decoded["members"])
                    != {
                        "spot_features",
                        "multi_timeframe",
                        "har_rv",
                        "vrp",
                        "institutional_regime",
                        "option_chain",
                    }
                    or any(
                        not isinstance(member, dict) or not is_sha256_hex(member.get("build_id"))
                        for member in decoded["members"].values()
                    )
                    or sha256_hex(
                        canonical_utf8_bytes(
                            [
                                decoded.get("version"),
                                symbol,
                                decoded.get("instrument_token"),
                                decoded.get("market_as_of"),
                                decoded.get("knowledge_cutoff"),
                                decoded.get("feature_set_version"),
                                decoded.get("member_manifest_sha256"),
                                digest,
                            ]
                        )
                    )
                    != bundle_id
                    or received_at is None
                    or getattr(received_at, "tzinfo", None) is None
                    or received_at.utcoffset() is None
                    or receiver != "paper_loop"
                    or eligible is not False
                ):
                    raise ValueError("receipt_contract_invalid")
            except (TypeError, ValueError):
                invalid.append(str(bundle_id))
        receipt_audit = {
            "verified_receipt_count": len(rows) - len(invalid),
            "invalid_receipt_count": len(invalid),
            "invalid_bundle_ids": invalid[:100],
            "decision_eligibility_asserted": False,
            "assessment": "verified" if rows and not invalid else ("failed" if invalid else "empty"),
            "payload_hash_contract": "sha256(canonical_utf8_json_payload)",
            "receipt_contract": "event_id/bundle_id/symbol/publication_seq/receiver_id",
        }

    schema_ok = all(item["present"] and item["schema_compatible"] for item in tables.values())
    receipt_ok = receipt_audit["assessment"] == "verified"
    return {
        "assessment": "verified" if schema_ok and receipt_ok else "partial_or_failed",
        "store_inspected": True,
        "role_schema": "operational_schema.DECISIONS_DDL",
        "tables": tables,
        "decision_context_receipts": receipt_audit,
        "legacy_plugin_evidence_tables_are_not_bundle_receipts": True,
        "decision_eligibility_asserted": False,
    }


def _sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def audit_backtest_artifacts(path: Path | None) -> dict[str, Any]:
    """Verify an existing BacktestEngine.save output directory without modifying it."""
    if path is None:
        return {
            "assessment": "not_supplied",
            "artifacts_inspected": False,
            "reason": "BACKTEST_ARTIFACT_DIRECTORY_NOT_SUPPLIED",
        }
    root = path.expanduser()
    if root.is_symlink() or not root.is_dir():
        return {
            "assessment": "failed",
            "artifacts_inspected": False,
            "reason": "BACKTEST_ARTIFACT_DIRECTORY_MUST_BE_EXISTING_NON_SYMLINK_DIRECTORY",
        }

    required_files = (
        "summary.json",
        "decisions.csv",
        "equity_curve.csv",
        "trades.csv",
        "trade_leg_fills.csv",
    )
    files: dict[str, Any] = {}
    for name in required_files:
        item = root / name
        if item.is_symlink() or not item.is_file():
            files[name] = {"present": False, "reason": "MISSING_OR_SYMLINK"}
        else:
            files[name] = {
                "present": True,
                "sha256": _sha_file(item),
                "bytes": item.stat().st_size,
            }

    missing = [name for name, item in files.items() if not item["present"]]
    if missing:
        return {
            "assessment": "failed",
            "artifacts_inspected": True,
            "directory": str(root.resolve()),
            "files": files,
            "reason": "BACKTEST_ARTIFACT_FILES_MISSING_OR_UNSAFE",
            "missing_files": missing,
        }

    try:
        summary = loads((root / "summary.json").read_bytes())
        if not isinstance(summary, dict):
            raise ValueError("summary_not_object")
        expected = {
            "run_id": summary.get("run_id"),
            "strategy_version_id": summary.get("strategy_version_id"),
            "experiment_family_id": summary.get("experiment_family_id"),
            "experiment_version_id": summary.get("experiment_version_id"),
        }
        if not isinstance(expected["run_id"], str) or not expected["run_id"].strip():
            raise ValueError("run_id_missing")
        for key in ("strategy_version_id", "experiment_family_id", "experiment_version_id"):
            value = expected[key]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{key}_missing")
        if root.name != expected["run_id"]:
            raise ValueError("artifact_directory_name_does_not_match_run_id")

        trade_proposal_ids: set[str] = set()
        trade_count = 0
        with (root / "trades.csv").open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            required = {
                "proposal_id",
                "backtest_run_id",
                "strategy_version_id",
                "experiment_family_id",
                "experiment_version_id",
            }
            if not reader.fieldnames or not required.issubset(reader.fieldnames):
                raise ValueError("trades.csv_required_columns_missing")
            for row in reader:
                proposal_id = row.get("proposal_id", "")
                if not proposal_id or proposal_id in trade_proposal_ids:
                    raise ValueError("trade_proposal_id_missing_or_duplicate")
                trade_proposal_ids.add(proposal_id)
                trade_count += 1
                if row.get("backtest_run_id") != expected["run_id"] or any(
                    row.get(key) != expected[key]
                    for key in (
                        "strategy_version_id",
                        "experiment_family_id",
                        "experiment_version_id",
                    )
                ):
                    raise ValueError("trade_lineage_conflicts_with_summary")

        decision_count = 0
        decision_trade_proposal_ids: set[str] = set()
        with (root / "decisions.csv").open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or not {"ts", "proposal_id"}.issubset(reader.fieldnames):
                raise ValueError("decisions.csv_required_columns_missing")
            for row in reader:
                if not row.get("ts"):
                    raise ValueError("decision_timestamp_missing")
                proposal_id = row.get("proposal_id", "")
                if proposal_id in trade_proposal_ids:
                    decision_trade_proposal_ids.add(proposal_id)
                decision_count += 1
        if trade_proposal_ids != decision_trade_proposal_ids:
            raise ValueError("closed_trade_proposal_missing_from_decisions")

        equity_count = 0
        with (root / "equity_curve.csv").open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or not {"ts", "equity"}.issubset(reader.fieldnames):
                raise ValueError("equity_curve.csv_required_columns_missing")
            for row in reader:
                if not row.get("ts") or not row.get("equity"):
                    raise ValueError("equity_curve_observation_invalid")
                equity_count += 1

        fill_count = 0
        exit_mark_estimate_count = 0
        with (root / "trade_leg_fills.csv").open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or not {"proposal_id", "fill_kind"}.issubset(reader.fieldnames):
                raise ValueError("trade_leg_fills.csv_required_columns_missing")
            for row in reader:
                if row.get("proposal_id", "") not in trade_proposal_ids:
                    raise ValueError("fill_proposal_without_closed_trade")
                if row.get("fill_kind") == "EXIT_MARK_ESTIMATE":
                    exit_mark_estimate_count += 1
                fill_count += 1

        if decision_count != int(summary.get("snapshot_count", -1)):
            raise ValueError("decision_snapshot_count_mismatch")
        if equity_count != decision_count:
            raise ValueError("equity_curve_snapshot_count_mismatch")
        if trade_count != int(summary.get("closed_trade_count", -1)):
            raise ValueError("closed_trade_count_mismatch")
        if fill_count != int(summary.get("trade_leg_fill_observation_count", -1)):
            raise ValueError("trade_leg_fill_count_mismatch")

        return {
            "assessment": "verified",
            "artifacts_inspected": True,
            "directory": str(root.resolve()),
            "files": files,
            "summary": {
                **expected,
                "underlying": summary.get("underlying"),
                "start_date": summary.get("start_date"),
                "end_date": summary.get("end_date"),
                "snapshot_count": decision_count,
                "closed_trade_count": trade_count,
                "trade_leg_fill_observation_count": fill_count,
            },
            "lineage_consistent": True,
            "decision_rows_carry_run_lineage": False,
            "run_lineage_bound_by_summary_metadata": True,
            "fill_semantics": (
                "simulated_entries_and_exit_mark_estimates_not_broker_fills"
                if exit_mark_estimate_count
                else "simulated_backtest_fill_observations"
            ),
            "exit_mark_estimate_count": exit_mark_estimate_count,
            "artifact_manifest_sha256": sha256_canonical(files, ensure_ascii=True),
            "reason": None,
        }
    except (OSError, ValueError, TypeError, csv.Error) as exc:
        return {
            "assessment": "failed",
            "artifacts_inspected": True,
            "directory": str(root.resolve()),
            "files": files,
            "reason": f"{type(exc).__name__}:{str(exc)[:200]}",
        }

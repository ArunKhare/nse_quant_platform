"""Read-only verification of operational decision receipts and backtest artifacts."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from typing import Any

DECISION_TABLES = {
    "decisions": {
        "decision_id", "ts", "run_id", "decision_type", "proposal_id",
        "strategy", "underlying", "expiry", "payload",
    },
    "gate_results": {
        "gate_result_id", "ts", "run_id", "proposal_id", "strategy",
        "gate", "passed", "reason", "details",
    },
    "risk_decisions": {
        "risk_decision_id", "ts", "run_id", "proposal_id", "strategy",
        "approved", "reasons", "checks",
    },
    "decision_evidence": {"evidence_id", "run_id", "ts", "symbol", "plugin", "available", "payload_json"},
    "evidence_snapshots": {"run_id", "ts", "symbol", "plugin_name", "payload_json"},
    "decision_context_inbox": {
        "event_id", "bundle_id", "symbol", "publication_seq", "payload_sha256",
        "payload_json", "received_at", "receiver_id", "decision_eligibility_asserted",
    },
}


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"),
        allow_nan=False, ensure_ascii=False,
    ).encode("utf-8")


def _columns(conn: Any, table: str) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='main' AND table_name=?",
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
        present = conn.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema='main' AND table_name=? LIMIT 1",
            [table],
        ).fetchone() is not None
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
                decoded = json.loads(raw)
                canonical = json.dumps(
                    decoded, sort_keys=True, separators=(",", ":"),
                    allow_nan=False, ensure_ascii=False,
                ).encode("utf-8")
                if (
                    not _pin(event_id) or event_id != bundle_id
                    or not _pin(bundle_id)
                    or not isinstance(symbol, str) or not symbol
                    or type(sequence) is not int or sequence < 1
                    or not isinstance(digest, str) or _sha(canonical) != digest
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
                            "market_as_of", "knowledge_cutoff", "feature_set_version",
                        )
                    )
                    or not _pin(decoded.get("member_manifest_sha256"))
                    or not isinstance(decoded.get("members"), dict)
                    or set(decoded["members"]) != {
                        "spot_features", "multi_timeframe", "har_rv", "vrp",
                        "institutional_regime", "option_chain",
                    }
                    or any(
                        not isinstance(member, dict)
                        or not _pin(member.get("build_id"))
                        for member in decoded["members"].values()
                    )
                    or _sha(_canonical([
                        decoded.get("version"),
                        symbol,
                        decoded.get("instrument_token"),
                        decoded.get("market_as_of"),
                        decoded.get("knowledge_cutoff"),
                        decoded.get("feature_set_version"),
                        decoded.get("member_manifest_sha256"),
                        digest,
                    ])) != bundle_id
                    or received_at is None
                    or getattr(received_at, "tzinfo", None) is None
                    or received_at.utcoffset() is None
                    or not isinstance(receiver, str) or not receiver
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
        "summary.json", "decisions.csv", "equity_curve.csv", "trades.csv",
        "trade_leg_fills.csv",
    )
    files: dict[str, Any] = {}
    for name in required_files:
        item = root / name
        if item.is_symlink() or not item.is_file():
            files[name] = {"present": False, "reason": "MISSING_OR_SYMLINK"}
        else:
            raw = item.read_bytes()
            files[name] = {"present": True, "sha256": _sha(raw), "bytes": len(raw)}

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
        summary = json.loads((root / "summary.json").read_text(encoding="utf-8"))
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
            if not isinstance(expected[key], str) or not expected[key].strip():
                raise ValueError(f"{key}_missing")

        csv_data: dict[str, list[dict[str, str]]] = {}
        csv_columns: dict[str, set[str]] = {}
        for name in required_files[1:]:
            with (root / name).open("r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                if not reader.fieldnames:
                    raise ValueError(f"{name}_header_missing")
                csv_columns[name] = set(reader.fieldnames)
                csv_data[name] = list(reader)

        decisions = csv_data["decisions.csv"]
        trades = csv_data["trades.csv"]
        fills = csv_data["trade_leg_fills.csv"]
        required_columns = {
            "decisions.csv": {"ts", "proposal_id"},
            "equity_curve.csv": {"ts", "equity"},
            "trades.csv": {
                "proposal_id", "backtest_run_id", "strategy_version_id",
                "experiment_family_id", "experiment_version_id",
            },
            "trade_leg_fills.csv": {"proposal_id", "fill_kind"},
        }
        for name, required in required_columns.items():
            if not required.issubset(csv_columns[name]):
                raise ValueError(f"{name}_required_columns_missing")
        if root.name != expected["run_id"]:
            raise ValueError("artifact_directory_name_does_not_match_run_id")
        if len(decisions) != int(summary.get("snapshot_count", -1)):
            raise ValueError("decision_snapshot_count_mismatch")
        if len(trades) != int(summary.get("closed_trade_count", -1)):
            raise ValueError("closed_trade_count_mismatch")
        if len(fills) != int(summary.get("trade_leg_fill_observation_count", -1)):
            raise ValueError("trade_leg_fill_count_mismatch")
        proposal_ids = {row.get("proposal_id", "") for row in trades}
        decision_proposal_ids = {
            row.get("proposal_id", "") for row in decisions if row.get("proposal_id", "")
        }
        if not proposal_ids.issubset(decision_proposal_ids):
            raise ValueError("closed_trade_proposal_missing_from_decisions")
        if any(
            row.get("backtest_run_id") != expected["run_id"]
            or any(row.get(key) != expected[key] for key in (
                "strategy_version_id", "experiment_family_id", "experiment_version_id"
            ))
            for row in trades
        ):
            raise ValueError("trade_lineage_conflicts_with_summary")
        if any(row.get("proposal_id", "") not in proposal_ids for row in fills):
            raise ValueError("fill_proposal_without_closed_trade")
        if any(not row.get("ts") for row in decisions):
            raise ValueError("decision_timestamp_missing")
        if any(row.get("fill_kind") == "EXIT_MARK_ESTIMATE" for row in fills):
            fill_semantics = "simulated_entries_and_exit_mark_estimates_not_broker_fills"
        else:
            fill_semantics = "simulated_backtest_fill_observations"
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
                "snapshot_count": len(decisions),
                "closed_trade_count": len(trades),
                "trade_leg_fill_observation_count": len(fills),
            },
            "lineage_consistent": True,
            "decision_rows_carry_run_lineage": False,
            "run_lineage_bound_by_summary_metadata": True,
            "fill_semantics": fill_semantics,
            "artifact_manifest_sha256": _sha(
                json.dumps(files, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ),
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

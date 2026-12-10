"""Read-only inventory of explicitly declared Medallion migration source families."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.live_option_stream_bronze import option_stream_bronze_path
from nse_quant.data_platform.native_iv30_store import NativeIV30StorePaths
from nse_quant.persistence.store_paths import OperationalStore, operational_store_path

DEFAULT_REQUIRED = (
    "legacy_market_data",
    "operational_market_data",
    "option_stream_live_bronze",
    "option_stream_historical_bronze",
    "option_stream_silver",
    "option_stream_gold",
    "native_iv30_bronze",
    "native_iv30_silver",
    "native_iv30_silver_sidecar",
    "black76_gold",
    "kite_capture_journal",
    "immutable_market_state_snapshots",
    "captured_rv",
    "legacy_daily_rv_bronze",
    "legacy_daily_rv_observations_bronze",
    "legacy_underlying_iv_observations_bronze",
    "reference_data",
    "reference_data_silver_sidecar",
    "decisions",
    "paper_orders",
    "other_analytics",
)
LOGICAL_TABLE_FAMILY_SCOPES = {
    # Logical source families inside legacy_market_data; these are not Bronze migrations.
    "option_stream_historical_bronze": ("main.option_stream", "LEGACY_SQL_SOURCE_NOT_BRONZE"),
    "legacy_daily_rv_bronze": ("main.daily_rv_observations", "LEGACY_SQL_SOURCE_NOT_BRONZE"),
    "legacy_daily_rv_observations_bronze": ("main.daily_rv_observations", "LEGACY_SQL_SOURCE_NOT_BRONZE"),
    "legacy_underlying_iv_observations_bronze": ("main.underlying_iv_observations", "LEGACY_SQL_SOURCE_NOT_BRONZE"),
}
TIME_COLUMNS = (
    "event_ts", "exchange_ts", "received_at", "recorded_at", "created_at",
    "committed_at", "as_of", "timestamp", "ts", "session_date", "trading_date",
)

LEGACY_SOURCE_CONTRACTS = (
    {
        "family": "legacy_option_stream_sql_source",
        "source_table": "main.option_stream",
        "producer_module": "option_stream_history_migration",
        "payload_format": "legacy-option-stream-snapshot@1",
        "origin_kind": "historical_import",
        "classification": "ENRICHED_LEGACY_SNAPSHOT_NOT_NATIVE_PROVIDER_PAYLOAD",
        "calculated_fields_policy": "RETAINED_AUDIT_ONLY_RECOMPUTE_IN_MEDALLION",
        "bronze_target_status": "EXPLICIT_STAGING_DATABASE_ARGUMENT_REQUIRED",
    },
    {
        "family": "legacy_spot_candles_sql_source",
        "source_table": "main.spot_candles",
        "producer_module": "legacy_spot_candles_bronze",
        "payload_format": "legacy-spot-candles-snapshot@1",
        "origin_kind": "legacy_snapshot",
        "classification": "RETAINED_LEGACY_CANDLE_SNAPSHOT_NOT_NATIVE_MARKET_TRUTH",
        "bronze_target_status": "EXPLICIT_TARGET_DATABASE_REQUIRED",
    },
    {
        "family": "legacy_daily_rv_bronze",
        "source_table": "main.daily_rv_observations",
        "producer_module": "legacy_daily_rv_bronze",
        "payload_format": "legacy-daily-rv-snapshot@1",
        "origin_kind": "legacy_snapshot",
        "bronze_target_status": "NOT_CONFIGURED_IN_SETTINGS",
    },
    {
        "family": "legacy_daily_rv_observations_bronze",
        "source_table": "main.daily_rv_observations",
        "producer_module": "legacy_daily_rv_observations_bronze",
        "payload_format": "legacy-daily-rv-observations-snapshot@1",
        "origin_kind": "legacy_snapshot",
        "bronze_target_status": "NOT_CONFIGURED_IN_SETTINGS",
    },
    {
        "family": "legacy_underlying_iv_observations_bronze",
        "source_table": "main.underlying_iv_observations",
        "producer_module": "legacy_underlying_iv_bronze",
        "payload_format": "legacy-underlying-iv-snapshot@1",
        "origin_kind": "legacy_snapshot",
        "bronze_target_status": "NOT_CONFIGURED_IN_SETTINGS",
    },
)


def configured_database_specs() -> list[tuple[str, Path]]:
    """Resolve source paths that are explicitly governed by current application settings."""
    settings = get_settings()
    owner_db = Path(settings.medallion.root_path).expanduser() / "medallion.duckdb"
    NativeIV30StorePaths.from_settings(settings)
    native_bronze = (
        Path(settings.medallion.bronze.root_path).expanduser()
        / "native_iv30"
        / "option_chain_bronze.duckdb"
    )
    native_silver = (
        Path(settings.medallion.silver.root_path).expanduser()
        / "native_iv30"
        / "surface_silver.duckdb"
    )
    return [
        ("legacy_market_data", Path(settings.storage.db_path).expanduser()),
        *[
            (family, Path(settings.storage.db_path).expanduser())
            for family in LOGICAL_TABLE_FAMILY_SCOPES
        ],
        (
            "operational_market_data",
            operational_store_path(OperationalStore.MARKET_DATA),
        ),
        ("option_stream_live_bronze", option_stream_bronze_path(settings)),
        # Option-stream Silver is already owned by the unified Medallion
        # database. The old standalone path is a transitional sidecar and must
        # not be treated as the configured target merely because it is absent.
        ("option_stream_silver", owner_db),
        # Option-stream Gold is also owned by the unified Medallion database.
        # Do not inventory the former standalone Gold sidecar as the configured
        # target: its absence is expected after the unified-store migration.
        ("option_stream_gold", owner_db),
        ("native_iv30_bronze", native_bronze),
        # Canonical native IV30 Silver lives in the unified owner.
        ("native_iv30_silver", owner_db),
        # Former dedicated S2 Silver catalog remains an explicit source family.
        ("native_iv30_silver_sidecar", native_silver),
        ("black76_gold", owner_db),
        # Reference-data Silver is owned by the unified Medallion database.
        ("reference_data", owner_db),
        # Retain the former dedicated catalog as an explicit migration source.
        (
            "reference_data_silver_sidecar",
            Path(settings.medallion.silver.root_path).expanduser() / "reference_data.duckdb",
        ),
        (
            "decisions",
            operational_store_path(OperationalStore.DECISIONS),
        ),
        (
            "paper_orders",
            operational_store_path(OperationalStore.PAPER_ORDERS),
        ),
        ("other_analytics", Path(settings.storage.db_path).expanduser()),
    ]


def configured_artifact_root_specs() -> list[tuple[str, Path]]:
    """Resolve capture and market-state artifact roots from active settings."""
    settings = get_settings()
    data_root = Path(settings.medallion.root_path).expanduser().parent
    return [
        (
            "kite_capture_journal",
            Path(settings.medallion.bronze.root_path).expanduser() / "journals",
        ),
        (
            "immutable_market_state_snapshots",
            data_root / "market_state",
        ),
        (
            "captured_rv",
            data_root / "market_state" / "snapshots",
        ),
    ]


def _has_symlink_component(path: Path) -> bool:
    candidate = path.expanduser()
    return any(part.is_symlink() for part in (candidate, *candidate.parents))


def _sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _assignment(value: str) -> tuple[str, Path]:
    if "=" not in value:
        raise argparse.ArgumentTypeError("Use FAMILY=PATH")
    family, raw_path = value.split("=", 1)
    if not family.strip() or not raw_path.strip():
        raise argparse.ArgumentTypeError("Use nonempty FAMILY=PATH")
    return family.strip(), Path(raw_path).expanduser()


def _inventory_database(family: str, path: Path, metadata: dict[str, Any]) -> dict[str, Any]:
    if _has_symlink_component(path):
        return {"family": family, "path": str(path), "status": "REJECTED_SYMLINK"}
    if not path.is_file():
        return {"family": family, "path": str(path), "status": "MISSING"}
    resolved = path.resolve()
    result: dict[str, Any] = {
        "family": family,
        "path": str(resolved),
        "status": "INSPECTED",
        "file_size_bytes": resolved.stat().st_size,
        "file_sha256": _sha(resolved),
        "owner": metadata.get("owner"),
        "writer": metadata.get("writer"),
        "readers": metadata.get("readers", []),
        "ownership_evidence": metadata.get("ownership_evidence", "OPERATOR_DECLARED"),
        "writer_lock_status": metadata.get("writer_lock_status"),
        "schemas": [],
        "tables": [],
    }
    with duckdb.connect(str(resolved), read_only=True) as conn:
        schemas = conn.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE catalog_name=current_database() ORDER BY schema_name"
        ).fetchall()
        result["schemas"] = [row[0] for row in schemas]
        tables = conn.execute(
            "SELECT table_schema, table_name, table_type FROM information_schema.tables "
            "WHERE table_catalog=current_database() ORDER BY table_schema, table_name"
        ).fetchall()
        scoped_table = LOGICAL_TABLE_FAMILY_SCOPES.get(family)
        if scoped_table is not None:
            wanted_schema, wanted_table = scoped_table[0].split(".", 1)
            tables = [
                row for row in tables
                if str(row[0]) == wanted_schema and str(row[1]) == wanted_table
            ]
        for schema, table, table_type in tables:
            quoted_schema = '"' + str(schema).replace('"', '""') + '"'
            quoted_table = '"' + str(table).replace('"', '""') + '"'
            quoted = quoted_schema + "." + quoted_table
            count_row = conn.execute(f"SELECT count(*) FROM {quoted}").fetchone()
            if count_row is None:
                raise RuntimeError("INVENTORY_TABLE_COUNT_UNAVAILABLE")
            count = count_row[0]
            columns = conn.execute(f"DESCRIBE SELECT * FROM {quoted}").fetchall()
            names = {str(row[0]).lower() for row in columns}
            time_column = next((name for name in TIME_COLUMNS if name in names), None)
            date_range: dict[str, str | None] | None = None
            if time_column is not None:
                qcolumn = '"' + time_column.replace('"', '""') + '"'
                try:
                    bounds = conn.execute(
                        f"SELECT min({qcolumn}), max({qcolumn}) FROM {quoted}"
                    ).fetchone()
                    if bounds is None:
                        date_range = {"column": time_column, "status": "UNAVAILABLE"}
                    else:
                        date_range = {
                            "column": time_column,
                            "minimum": str(bounds[0]) if bounds[0] is not None else None,
                            "maximum": str(bounds[1]) if bounds[1] is not None else None,
                        }
                except (duckdb.Error, OSError):
                    date_range = {"column": time_column, "status": "UNAVAILABLE"}
            result["tables"].append(
                {
                    "schema": schema,
                    "table": table,
                    "type": table_type,
                    "row_count": count,
                    "date_range": date_range,
                    "columns": [str(row[0]) for row in columns],
                }
            )
    table_names = {
        (str(schema), str(table))
        for schema, table, _table_type in tables
    }
    audit_summary: dict[str, Any] = {"status": "NOT_PRESENT"}
    if (
        ("medallion_audit", "jobs") in table_names
        and ("medallion_audit", "job_events") in table_names
    ):
        with duckdb.connect(str(resolved), read_only=True) as audit_conn:
            command_rows = audit_conn.execute(
                """
                SELECT command_name, count(*),
                       min(created_at AT TIME ZONE 'UTC'),
                       max(created_at AT TIME ZONE 'UTC')
                FROM medallion_audit.jobs
                GROUP BY command_name ORDER BY command_name
                """
            ).fetchall()
            state_rows = audit_conn.execute(
                """
                SELECT state, count(*)
                FROM medallion_audit.job_events
                GROUP BY state ORDER BY state
                """
            ).fetchall()
        audit_summary = {
            "status": "INSPECTED",
            "job_count": sum(row[1] for row in command_rows),
            "commands": [
                {
                    "command": row[0],
                    "job_count": row[1],
                    "first_created_at": str(row[2]) if row[2] is not None else None,
                    "last_created_at": str(row[3]) if row[3] is not None else None,
                }
                for row in command_rows
            ],
            "event_states": [
                {"state": row[0], "event_count": row[1]} for row in state_rows
            ],
        }

    if family == "legacy_market_data":
        observed_tables = {
            f"{item['schema']}.{item['table']}": item for item in result["tables"]
        }
        contracts = []
        for contract in LEGACY_SOURCE_CONTRACTS:
            source_table_names = contract["source_table"].split("; ")
            observed = [observed_tables.get(name) for name in source_table_names]
            contracts.append(
                {
                    **contract,
                    "source_tables_observed": [
                        {
                            "table": name,
                            "status": "INSPECTED" if item is not None else "NOT_FOUND",
                            "row_count": item["row_count"] if item is not None else None,
                            "columns": item["columns"] if item is not None else [],
                        }
                        for name, item in zip(source_table_names, observed, strict=True)
                    ],
                    "source_table_status": (
                        "INSPECTED"
                        if all(item is not None for item in observed)
                        else "PARTIALLY_OR_NOT_FOUND"
                    ),
                }
            )
        result["legacy_source_contracts"] = contracts
    scoped_table = LOGICAL_TABLE_FAMILY_SCOPES.get(family)
    if scoped_table is not None:
        wanted_schema, wanted_table = scoped_table[0].split(".", 1)
        scope_table_observed = any(
            str(schema) == wanted_schema and str(table) == wanted_table
            for schema, table, _table_type in tables
        )
        result["source_role"] = scoped_table[1]
        result["source_table_scope"] = scoped_table[0]
        result["source_table_status"] = (
            "INSPECTED" if scope_table_observed else "NOT_FOUND"
        )
        if not scope_table_observed:
            result["status"] = "SOURCE_TABLE_NOT_FOUND"
    elif family == "option_stream_live_bronze":
        result["source_role"] = "NATIVE_BRONZE_DATABASE"
    result["audit_summary"] = audit_summary
    result["contract_or_registry_tables"] = sorted(
        f"{schema}.{table}"
        for schema, table in table_names
        if "contract" in table.lower() or "registry" in table.lower()
    )
    after_stat = resolved.stat()
    after_sha = _sha(resolved)
    if (
        after_stat.st_size != result["file_size_bytes"]
        or after_sha != result["file_sha256"]
    ):
        result["status"] = "UNSTABLE_OBSERVATION"
        result["file_sha256_after"] = after_sha
    return result


def _inventory_artifact_root(family: str, path: Path, metadata: dict[str, Any]) -> dict[str, Any]:
    if _has_symlink_component(path) or not path.is_dir():
        return {"family": family, "path": str(path), "status": "MISSING_OR_UNSAFE"}
    files = []
    unstable = False
    for item in sorted(path.rglob("*")):
        if item.is_symlink():
            raise ValueError(f"ARTIFACT_ROOT_CONTAINS_SYMLINK:{item}")
        if item.is_file():
            before = item.stat()
            digest = _sha(item)
            after = item.stat()
            unstable |= (
                before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns
            )
            files.append(
                {
                    "relative_path": item.relative_to(path).as_posix(),
                    "size_bytes": before.st_size,
                    "sha256": digest,
                }
            )
    return {
        "family": family,
        "path": str(path.resolve()),
        "status": "UNSTABLE_OBSERVATION" if unstable else "INSPECTED",
        "owner": metadata.get("owner"),
        "writer": metadata.get("writer"),
        "readers": metadata.get("readers", []),
        "ownership_evidence": metadata.get("ownership_evidence", "OPERATOR_DECLARED"),
        "writer_lock_status": metadata.get("writer_lock_status"),
        "file_count": len(files),
        "total_bytes": sum(item["size_bytes"] for item in files),
        "files": files,
    }


def build_inventory(
    databases: list[tuple[str, Path, dict[str, Any]]],
    artifact_roots: list[tuple[str, Path, dict[str, Any]]],
    required_families: tuple[str, ...] = DEFAULT_REQUIRED,
    confirmed_absent_families: tuple[str, ...] = (),
) -> dict[str, Any]:
    declared = [family for family, _path, _meta in databases + artifact_roots]
    duplicates = sorted({family for family in declared if declared.count(family) > 1})
    if duplicates:
        raise ValueError("DUPLICATE_SOURCE_FAMILY:" + ",".join(duplicates))
    absent_set = set(confirmed_absent_families)
    if absent_set - set(declared):
        raise ValueError("CONFIRMED_ABSENT_FAMILY_NOT_DECLARED")
    entries = []
    for family, path, metadata in databases:
        if family in absent_set:
            if path.exists() or _has_symlink_component(path):
                raise ValueError("CONFIRMED_ABSENT_SOURCE_PATH_EXISTS")
            entries.append(
                {
                    "family": family,
                    "path": str(path),
                    "status": "NO_SOURCE_ROWS_CONFIRMED",
                    "owner": metadata.get("owner"),
                    "writer": metadata.get("writer"),
                    "readers": metadata.get("readers", []),
                    "writer_lock_status": metadata.get("writer_lock_status"),
                    "ownership_evidence": metadata.get("ownership_evidence", "OPERATOR_DECLARED"),
                }
            )
            continue
        try:
            entries.append(_inventory_database(family, path, metadata))
        except (duckdb.Error, OSError):
            entries.append(
                {
                    "family": family,
                    "path": str(path),
                    "status": "BUSY_OR_UNREADABLE",
                }
            )
    for family, path, metadata in artifact_roots:
        if family in absent_set:
            if path.exists() or path.is_symlink():
                raise ValueError("CONFIRMED_ABSENT_SOURCE_PATH_EXISTS")
            entries.append(
                {
                    "family": family,
                    "path": str(path),
                    "status": "NO_SOURCE_ROWS_CONFIRMED",
                    "owner": metadata.get("owner"),
                    "writer": metadata.get("writer"),
                    "readers": metadata.get("readers", []),
                    "writer_lock_status": metadata.get("writer_lock_status"),
                    "ownership_evidence": metadata.get("ownership_evidence", "OPERATOR_DECLARED"),
                }
            )
        else:
            entries.append(_inventory_artifact_root(family, path, metadata))
    by_family = {item["family"]: item for item in entries}

    # Several logical datasets can share the single configured Medallion
    # database. Report that physical relationship explicitly instead of
    # making a missing legacy sidecar look like a missing target dataset.
    paths_by_family: dict[str, list[str]] = {}
    for item in entries:
        if item.get("status") == "INSPECTED" and item.get("path"):
            paths_by_family.setdefault(str(Path(item["path"]).resolve()), []).append(
                str(item["family"])
            )
    for item in entries:
        if item.get("status") == "INSPECTED" and item.get("path"):
            related = sorted(paths_by_family[str(Path(item["path"]).resolve())])
            item["physical_store_families"] = related
            item["storage_layout"] = (
                "LOGICAL_TABLE_ALIAS"
                if item.get("source_role") == "LEGACY_SQL_SOURCE_NOT_BRONZE"
                else (
                    "SHARED_UNIFIED_MEDALLION_DATABASE"
                    if "black76_gold" in related and len(related) > 1
                    else "DEDICATED_DATABASE"
                )
            )

    missing = sorted(set(required_families) - set(by_family))
    unresolved = sorted(
        family for family, item in by_family.items()
        if item["status"] not in {"INSPECTED", "NO_SOURCE_ROWS_CONFIRMED"}
    )
    ownership_fields = ("owner", "writer", "readers", "writer_lock_status")
    metadata_by_family = {
        family: metadata for family, _path, metadata in databases + artifact_roots
    }
    missing_ownership = sorted(
        family
        for family in required_families
        if family in by_family
        and any(
            metadata_by_family[family].get(field) in (None, "", [])
            for field in ownership_fields
        )
    )
    report = {
        "schema_version": "medallion-source-inventory@1",
        "observed_at": datetime.now(UTC).isoformat(),
        "required_families": list(required_families),
        "declared_families": sorted(declared),
        "missing_required_families": missing,
        "unresolved_families": unresolved,
        "missing_ownership_metadata_families": missing_ownership,
        "source_scope_complete": not missing and not unresolved and not missing_ownership,
        "ownership_is_operator_declared": True,
        "databases_and_roots": entries,
        "migration_authorization": False,
        "sidecar_retirement_authorized": False,
        "writer_cutover_authorized": False,
        "decision_eligibility_asserted": False,
    }
    report["report_sha256"] = hashlib.sha256(
        json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discover-configured", action="store_true")
    parser.add_argument("--database", action="append", type=_assignment, default=[])
    parser.add_argument("--artifact-root", action="append", type=_assignment, default=[])
    parser.add_argument("--owner", action="append", type=_assignment, default=[])
    parser.add_argument("--writer", action="append", type=_assignment, default=[])
    parser.add_argument("--readers", action="append", type=_assignment, default=[])
    parser.add_argument("--writer-lock-status", action="append", type=_assignment, default=[])
    parser.add_argument("--required-family", action="append", default=None)
    parser.add_argument("--confirmed-absent-family", action="append", default=[])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    metadata: dict[str, dict[str, Any]] = {}
    for key, values in (
        ("owner", args.owner),
        ("writer", args.writer),
        ("readers", args.readers),
        ("writer_lock_status", args.writer_lock_status),
    ):
        for family, value in values:
            metadata.setdefault(family, {})[key] = (
                [part.strip() for part in str(value).split(",") if part.strip()]
                if key == "readers" else str(value)
            )
    # Logical aliases inherit physical-store ownership unless explicitly
    # overridden. This avoids inventing separate owners for tables in one DB.
    for family in LOGICAL_TABLE_FAMILY_SCOPES:
        metadata.setdefault(family, dict(metadata.get("legacy_market_data", {})))
    database_paths = list(args.database)
    artifact_paths = list(args.artifact_root)
    explicit_families = {
        family for family, _path in database_paths + artifact_paths
    }
    if args.discover_configured:
        database_paths.extend(
            (family, path)
            for family, path in configured_database_specs()
            if family not in explicit_families
        )
        artifact_paths.extend(
            (family, path)
            for family, path in configured_artifact_root_specs()
            if family not in explicit_families
        )
    databases = [
        (family, path, metadata.get(family, {}))
        for family, path in database_paths
    ]
    roots = [(family, path, metadata.get(family, {})) for family, path in artifact_paths]
    report = build_inventory(
        databases,
        roots,
        tuple(args.required_family) if args.required_family else DEFAULT_REQUIRED,
        tuple(args.confirmed_absent_family),
    )
    output = args.output.expanduser()
    if _has_symlink_component(output):
        parser.error("Output path must not traverse symlink components")
    resolved_output = output.resolve()
    resolved_database_paths = {path.resolve() for _family, path, _meta in databases}
    artifact_paths = [path.resolve() for _family, path, _meta in roots]
    if resolved_output in resolved_database_paths or any(
        root == resolved_output or root in resolved_output.parents
        for root in artifact_paths
    ):
        parser.error("Output must be outside every inventoried database and artifact root")
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["source_scope_complete"] else 2


if __name__ == "__main__":
    raise SystemExit(main())

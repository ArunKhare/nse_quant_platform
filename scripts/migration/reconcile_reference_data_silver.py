"""Inspect or migrate legacy reference Silver into the unified Medallion DB."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

from nse_quant.data_platform.reference_data_silver import initialize_reference_data_silver
from nse_quant.data_platform.reference_data_silver_migration import (
    inventory_reference_data_silver,
    migrate_reference_data_silver,
)
from nse_quant.data_platform.rbi_session_freeze_store import initialize as initialize_rbi_freezes


def _path(value: str) -> Path:
    path = Path(value).expanduser()
    if path.is_symlink():
        raise ValueError("REFERENCE_MIGRATION_PATH_SYMLINK_REJECTED")
    return path.resolve()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(\n        "--legacy-bronze-db", required=True,\n        help="Read-only DB containing source reference Bronze batches",\n    )
    parser.add_argument("--legacy-silver-db", required=True, help="Read-only legacy reference_data.duckdb")
    parser.add_argument("--target-medallion-db", required=True, help="Unified Medallion owner database")
    parser.add_argument(\n        "--apply", action="store_true",\n        help="Apply exact-byte migration; default is read-only inventory",\n    )
    args = parser.parse_args()

    bronze_path = _path(args.legacy_bronze_db)
    silver_path = _path(args.legacy_silver_db)
    target_path = _path(args.target_medallion_db)
    if silver_path == target_path:
        raise ValueError("REFERENCE_MIGRATION_LEGACY_AND_TARGET_SILVER_MUST_DIFFER")
    if not bronze_path.is_file() or not silver_path.is_file() or not target_path.is_file():
        raise ValueError("REFERENCE_MIGRATION_DATABASE_FILE_MISSING")

    with (
        duckdb.connect(str(silver_path), read_only=True) as legacy_silver,
        duckdb.connect(str(target_path), read_only=not args.apply) as target,
    ):
        same_bronze = bronze_path == target_path
        legacy_bronze = target if same_bronze else duckdb.connect(str(bronze_path), read_only=True)
        try:
            if args.apply:
                initialize_reference_data_silver(target, owner_managed=True)
                initialize_rbi_freezes(target)
                result = migrate_reference_data_silver(legacy_bronze, legacy_silver, target)
            else:
                result = inventory_reference_data_silver(legacy_bronze, legacy_silver, target)
        finally:
            if not same_bronze:
                legacy_bronze.close()

    print(json.dumps(result, sort_keys=True, indent=2, default=str))
    return 0 if result.get("status") in {"READY", "MIGRATED"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

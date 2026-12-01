"""Run the native IV30 sidecar migration under the unified Medallion owner lock."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer
from nse_quant.data_platform.native_iv30_migration import migrate_native_iv30_sidecars


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-bronze-db", type=Path, required=True)
    parser.add_argument("--source-silver-db", type=Path, required=True)
    parser.add_argument("--owner-db", type=Path, required=True)
    parser.add_argument("--actor", required=True)
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    sources = [args.source_bronze_db.expanduser(), args.source_silver_db.expanduser()]
    owner_path = args.owner_db.expanduser()
    output = args.output.expanduser()
    if any(path.is_symlink() or not path.is_file() for path in [*sources, owner_path]):
        parser.error("Source and owner databases must be existing regular non-symlink files")
    resolved_sources = [path.resolve() for path in sources]
    resolved_owner = owner_path.resolve()
    if len(set(resolved_sources)) != 2 or resolved_owner in resolved_sources:
        parser.error("Source databases must be distinct from each other and the owner database")
    if output.is_symlink() or output.resolve() in {*resolved_sources, resolved_owner}:
        parser.error("Output must be a separate non-symlink report path")

    owner = MedallionCaptureConsumer(
        journal_root=resolved_owner.parent / "capture_journals",
        medallion_db=resolved_owner,
        manifest_root=resolved_owner.parent / "manifests" / "capture_ingestion",
        actor=args.actor,
        code_revision=args.code_revision,
    )
    with owner._owner_lock():
        with duckdb.connect(str(resolved_owner)) as target:
            report = migrate_native_iv30_sidecars(
                resolved_sources[0],
                resolved_sources[1],
                target,
                actor_id=args.actor,
                code_revision=args.code_revision,
            )
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(output)
    print(json.dumps(report, sort_keys=True))
    bronze_complete = (
        report["bronze"]["migrated_event_count"] + report["bronze"]["exact_retry_count"]
        == report["bronze"]["source_event_count"]
    )
    silver_complete = (
        report["silver"]["migrated_surface_count"] + report["silver"]["exact_retry_count"]
        == report["silver"]["source_surface_count"]
    )
    return 0 if bronze_complete and silver_complete else 2


if __name__ == "__main__":
    raise SystemExit(main())

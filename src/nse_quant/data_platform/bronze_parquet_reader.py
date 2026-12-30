from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def list_offloaded_session_ids(parquet_root: Path) -> list[str]:
    """Return session IDs that have a verified offload manifest on disk."""
    events_root = parquet_root / "event_variants"
    if not events_root.exists():
        return []

    session_ids: list[str] = []
    for manifest_path in sorted(events_root.rglob("_offload_manifest.json")):
        try:
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        session_id = payload.get("session_id")
        if isinstance(session_id, str) and session_id:
            session_ids.append(session_id)
    return sorted(set(session_ids))


def has_offloaded_parquet_files(parquet_root: Path) -> bool:
    events_root = parquet_root / "event_variants"
    if not events_root.exists():
        return False
    return any(events_root.rglob("*.parquet"))


def ensure_event_variants_union_view(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_root: Path,
    view_name: str = "bronze.event_variants_unified",
    base_table: str = "bronze.event_variants",
) -> list[str]:
    """Create or replace a DuckDB view unioning live DuckDB rows and Parquet partitions.

    Excludes offloaded session_ids from the live table leg so staged-but-unpruned
    sessions are never read twice.
    """
    offloaded_ids = list_offloaded_session_ids(parquet_root)
    has_parquet = has_offloaded_parquet_files(parquet_root)

    if offloaded_ids:
        quoted_ids = ", ".join(_sql_quote(sid) for sid in offloaded_ids)
        live_select = f"SELECT * FROM {base_table} WHERE capture_session_id NOT IN ({quoted_ids})"
    else:
        live_select = f"SELECT * FROM {base_table}"

    if has_parquet:
        glob_pattern = str(parquet_root / "event_variants" / "**" / "*.parquet")
        parquet_select = (
            f"SELECT * FROM read_parquet({_sql_quote(glob_pattern)}, hive_partitioning=true, union_by_name=true)"
        )
        sql = f"CREATE OR REPLACE VIEW {view_name} AS {live_select} UNION ALL BY NAME {parquet_select}"
    else:
        sql = f"CREATE OR REPLACE VIEW {view_name} AS {live_select}"

    conn.execute(sql)
    return offloaded_ids

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from nse_quant.data_platform.bronze_parquet_offload import verify_manifest_files
from nse_quant.data_platform.json_codec import loads

if TYPE_CHECKING:
    import duckdb


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _scan(files: list[Path]) -> str:
    paths = ", ".join(_quote(p.as_posix()) for p in files)
    return f"read_parquet([{paths}], hive_partitioning=false, union_by_name=true)"


def _snapshots(root: Path, only: str | None = None) -> dict[str, tuple[list[Path], int, bool]]:
    result: dict[str, tuple[list[Path], int, bool]] = {}
    for path in sorted((root.resolve() / "event_variants").rglob("_offload_manifest.json")):
        if path.resolve() != path or path.is_symlink():
            raise ValueError(f"Unsafe manifest path: {path}")
        obj = loads(path.read_bytes())
        sid = obj.get("session_id") if isinstance(obj, dict) else None
        if not isinstance(sid, str) or not sid or path.parent.name != f"session_id={sid}":
            raise ValueError(f"Invalid partition identity: {path}")
        if only is not None and sid != only:
            continue
        if sid in result:
            raise ValueError(f"Ambiguous offload: {sid}")
        valid, reason = verify_manifest_files(path, obj, require_pruned=False)
        if not valid:
            raise ValueError(f"{sid}: {reason}")
        files = [path.parent / item["name"] for item in obj["parquet_files"]]
        count = obj.get("row_count")
        if type(count) is not int or count <= 0 or type(obj.get("duckdb_pruned")) is not bool:
            raise ValueError(f"Invalid offload metadata: {sid}")
        if any(any(c in str(file) for c in "*?[]") for file in files):
            raise ValueError("Glob characters in partition path")
        result[sid] = files, count, obj["duckdb_pruned"]
    return result


def list_offloaded_session_ids(parquet_root: Path) -> list[str]:
    return sorted(_snapshots(parquet_root))


def has_offloaded_parquet_files(parquet_root: Path) -> bool:
    return any((parquet_root / "event_variants").rglob("*.parquet"))


def _checked_scan(conn: duckdb.DuckDBPyConnection, sid: str, files: list[Path], count: int) -> str:
    raw = _scan(files)
    stats = conn.execute(
        f"SELECT count(*), count(*) FILTER (WHERE capture_session_id IS DISTINCT FROM ?) FROM {raw}", [sid]
    ).fetchone()
    if stats != (count, 0):
        raise ValueError(f"Unexpected Parquet session or count: {sid}")
    return raw


def _covered(conn: duckdb.DuckDBPyConnection, live: str, raw: str, sid: str, cols: str) -> bool:
    return (
        conn.execute(
            f"SELECT {cols} FROM {live} WHERE capture_session_id = ? EXCEPT ALL SELECT {cols} FROM {raw} LIMIT 1",
            [sid],
        ).fetchone()
        is None
    )


def source_identity_preserved(conn: duckdb.DuckDBPyConnection, root: Path, sid: str) -> bool:
    """Check the event/format/source multiset across all Bronze payload formats."""
    snapshot = _snapshots(root, sid).get(sid)
    if not snapshot:
        return False
    files, count, _ = snapshot
    raw = _checked_scan(conn, sid, files, count)
    view = "bronze.event_variants_unified"
    rows = conn.execute(f"SELECT count(*) FROM {view} WHERE capture_session_id=?", [sid]).fetchone()
    return rows == (count,) and _covered(conn, view, raw, sid, "capture_event_id, payload_format, source")


def ensure_event_variants_union_view(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_root: Path,
    view_name: str = "bronze.event_variants_unified",
    base_table: str = "bronze.event_variants",
    cutover_session: str | None = None,
) -> list[str]:
    """Publish a fixed routing snapshot offline, before any physical deletion."""
    snapshots = _snapshots(parquet_root)
    if cutover_session is not None and cutover_session not in snapshots:
        raise ValueError(f"Missing cutover session: {cutover_session}")
    counts = dict(conn.execute(f"SELECT capture_session_id, count(*) FROM {base_table} GROUP BY 1").fetchall())
    routed: dict[str, list[Path]] = {}
    for sid, (files, total, pruned) in snapshots.items():
        remaining = counts.get(sid, 0)
        if remaining > total or (remaining and pruned):
            raise ValueError(f"Inconsistent live/offload state: {sid}")
        if remaining == total and sid != cutover_session:
            continue
        raw = _checked_scan(conn, sid, files, total)
        if remaining:
            columns = ", ".join(
                '"' + row[0].replace('"', '""') + '"' for row in conn.execute(f"DESCRIBE {base_table}").fetchall()
            )
            if not _covered(conn, base_table, raw, sid, columns):
                raise ValueError(f"Offload does not cover physical rows: {sid}")
        routed[sid] = files

    sql = f"SELECT * FROM {base_table}"
    if routed:
        ids = ", ".join(_quote(sid) for sid in routed)
        sql += f" WHERE capture_session_id IS NULL OR capture_session_id NOT IN ({ids})"
        paths = [p for group in routed.values() for p in group]
        sql += f" UNION ALL BY NAME SELECT * FROM {_scan(paths)}"
    schema, _, name = view_name.rpartition(".")
    if conn.execute(
        "SELECT 1 FROM duckdb_views() WHERE schema_name=? AND view_name=?", [schema or "main", name]
    ).fetchone():
        lost = conn.execute(
            f"SELECT DISTINCT capture_session_id FROM {view_name} WHERE capture_session_id IS NOT NULL "
            f"EXCEPT SELECT capture_session_id FROM ({sql}) LIMIT 1"
        ).fetchone()
        if lost:
            raise ValueError(f"Refresh would drop session: {lost[0]}")
    conn.execute(f"CREATE OR REPLACE VIEW {view_name} AS {sql}")
    return sorted(routed)

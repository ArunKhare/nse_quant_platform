from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import batched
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


class RoutingCache:
    """Only reuse unchanged non-target manifests within one exclusive maintenance run."""

    def __init__(self) -> None:
        self._checked: dict[Path, tuple[bytes, tuple[tuple[int, ...], ...]]] = {}

    @staticmethod
    def _signature(files: list[Path]) -> tuple[tuple[int, ...], ...]:
        result = []
        for path in files:
            if path.is_symlink() or not path.is_file():
                raise ValueError(f"Invalid partition path: {path}")
            st = path.stat()
            result.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
        return tuple(result)

    def verify(self, path: Path, raw: bytes, force: bool) -> None:
        obj = loads(raw)
        prior = self._checked.get(path)
        if not force and prior and prior[0] == raw:
            paths = [path.parent / item["name"] for item in obj["parquet_files"]]
            if self._signature(paths) == prior[1]:
                return
        valid, reason = verify_manifest_files(path, obj, require_pruned=False)
        if not valid:
            raise ValueError(f"{path}: {reason}")
        paths = [path.parent / item["name"] for item in obj["parquet_files"]]
        self._checked[path] = raw, self._signature(paths)


def _snapshots(
    root: Path,
    only: str | None = None,
    *,
    cache: RoutingCache | None = None,
    force: str | None = None,
) -> dict[str, tuple[list[Path], int, bool]]:
    result: dict[str, tuple[list[Path], int, bool]] = {}
    for path in sorted((root.resolve() / "event_variants").rglob("_offload_manifest.json")):
        if path.resolve() != path or path.is_symlink():
            raise ValueError(f"Unsafe manifest path: {path}")
        raw = path.read_bytes()
        obj = loads(raw)
        sid = obj.get("session_id") if isinstance(obj, dict) else None
        if not isinstance(sid, str) or not sid or path.parent.name != f"session_id={sid}":
            raise ValueError(f"Invalid partition identity: {path}")
        if only is not None and sid != only:
            continue
        if sid in result:
            raise ValueError(f"Ambiguous offload: {sid}")
        if cache is not None:
            cache.verify(path, raw, force=sid == force)
        else:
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


def ordered_reads[T, U](task: Callable[[T], U], items: Iterable[T], workers: int) -> Iterator[U]:
    """Keep a small bounded queue. Drain or cancel outstanding reads before leaving the stage."""
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError("INVALID_READ_WORKERS")
    if workers == 1:
        yield from map(task, items)
        return
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="bronze_check") as pool:
        for group in batched(items, 2 * workers):
            yield from pool.map(task, group)


@dataclass(frozen=True)
class RowCheck:
    workers: int = 3
    window: int = 100_000
    report: Callable[[int, int], None] | None = None


_DEFAULT_ROW_CHECK = RowCheck()


def compare_bronze_rows(
    conn: duckdb.DuckDBPyConnection,
    live: str,
    sid: str,
    files: list[Path],
    *,
    partial: bool = False,
    check: RowCheck = _DEFAULT_ROW_CHECK,
) -> None:
    """Exact, bounded wide-row comparison. A partial prune permits only extra Parquet rows.

    Both sides must have a unique, non-null sequence per row. Matching counts plus
    a one-to-one join with no distinct values then prove full multiset equality.
    The preliminary inventory groups integer keys only, not payloads or envelopes.
    """
    window = check.window
    if type(check.workers) is not int or not 1 <= check.workers <= 4:
        raise ValueError("INVALID_COMPARISON_WORKERS")
    if type(window) is not int or not 1 <= window <= 250_000 or window * check.workers > 500_000:
        raise ValueError("INVALID_COMPARISON_WINDOW")
    if not files or any(any(c in str(p) for c in "*?[]") for p in files):
        raise ValueError("INVALID_COMPARISON_PATH")
    raw = _scan(files)
    left = f"SELECT * FROM {live} WHERE capture_session_id = ?"
    right = f"SELECT * FROM {raw}"
    schema = [(r[0], r[1]) for r in conn.execute(f"DESCRIBE {live}").fetchall()]
    disk_schema = [(r[0], r[1]) for r in conn.execute(f"DESCRIBE {right}").fetchall()]
    if schema != disk_schema or dict(schema).get("ingest_sequence") not in {"INTEGER", "BIGINT", "UBIGINT"}:
        raise ValueError(f"FULL_ROW_MISMATCH:{sid}:SCHEMA_OR_SEQUENCE")

    def inventory(query: str, args: list[str]) -> dict[int, tuple[int, int, int]]:
        rows = conn.execute(
            f"""
            SELECT ingest_sequence // {window}, min(ingest_sequence), max(ingest_sequence),
                   count(*), count(DISTINCT ingest_sequence),
                   count(*) FILTER (WHERE capture_session_id IS DISTINCT FROM ?)
            FROM ({query}) AS items GROUP BY 1
            """,
            [sid, *args],
        ).fetchall()
        result = {}
        for key, start, end, count, distinct, wrong in rows:
            if key is None or start < 0 or count != distinct or count > window or wrong:
                raise ValueError(f"FULL_ROW_MISMATCH:{sid}:SESSION_OR_SEQUENCE")
            result[key] = (start, end, count)
        return result

    physical = inventory(left, [sid])
    parquet = inventory(right, [])
    if not physical or (not partial and physical != parquet) or not physical.keys() <= parquet.keys():
        raise ValueError(f"FULL_ROW_MISMATCH:{sid}:WINDOW_COVERAGE")
    names = ['"' + name.replace('"', '""') + '"' for name, _ in schema if name != "ingest_sequence"]
    mismatch = " OR ".join(f"l.{n} IS DISTINCT FROM r.{n}" for n in names)
    # Never turn payloads into join keys. Only the unique integer sequence is hashed.
    sql = f"""
        SELECT count(*), count(*) FILTER (WHERE {mismatch})
        FROM ({left} AND ingest_sequence BETWEEN ? AND ?) l
        JOIN ({right} WHERE ingest_sequence BETWEEN ? AND ?) r
        ON l.ingest_sequence = r.ingest_sequence
    """
    total = sum(v[2] for v in physical.values())
    done = 0
    if check.report:
        check.report(done, total)
    workers = min(check.workers, len(physical))

    def verify_window(key: int) -> int:
        lo, hi, expected = physical[key]
        if expected > parquet[key][2]:
            raise ValueError(f"FULL_ROW_MISMATCH:{sid}:TOO_MANY_ROWS")
        # Workers get independent cursors on the same database, never the writer cursor.
        # Only SELECT runs in this pool. DuckDB's memory_limit and threads are shared.
        if workers == 1:
            matched = conn.execute(sql, [sid, lo, hi, lo, hi]).fetchone()
        else:
            with conn.cursor() as read_cursor:
                matched = read_cursor.execute(sql, [sid, lo, hi, lo, hi]).fetchone()
        if matched != (expected, 0):
            raise ValueError(f"FULL_ROW_MISMATCH:{sid}:SEQUENCE_{lo}_{hi}")
        return expected

    for size in ordered_reads(verify_window, sorted(physical), workers):
        done += size
        if check.report:
            check.report(done, total)
    if done != total:
        raise ValueError(f"FULL_ROW_MISMATCH:{sid}:INCOMPLETE")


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
    cache: RoutingCache | None = None,
    check: RowCheck = _DEFAULT_ROW_CHECK,
) -> list[str]:
    """Publish a fixed routing snapshot offline, before any physical deletion."""
    snapshots = _snapshots(parquet_root, cache=cache, force=cutover_session)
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
        _checked_scan(conn, sid, files, total)
        if remaining:
            compare_bronze_rows(
                conn,
                base_table,
                sid,
                files,
                partial=remaining < total,
                check=check if sid == cutover_session else RowCheck(),
            )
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

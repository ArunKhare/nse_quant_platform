from __future__ import annotations

import argparse
import inspect
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform import json_codec
from nse_quant.data_platform.medallion_market_silver import (
    MAX_ROWS,
    normalize_kite_session,
)

DEFAULT_DB_PATH = Path(r"C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb")
DEFAULT_SESSION_ID = "8f4a8cde2c0e417b93d80352045c7452"


def _code_revision(repo_root: Path) -> str:
    env_rev = os.environ.get("GIT_SHA") or os.environ.get("CODE_REVISION")
    if env_rev and env_rev.strip():
        return env_rev.strip()
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=repo_root,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        if out:
            return out
    except Exception:
        pass
    return "manual-replay"


def _check_owner_lock(db_path: Path) -> None:
    lock_candidates = [
        Path(f"{db_path}.wal"),
        Path(f"{db_path}.lock"),
    ]
    present = [str(p) for p in lock_candidates if p.exists()]
    if present:
        print(f"WARNING: lock/WAL artifacts present: {present}", file=sys.stderr)


def _supports_kw(name: str) -> bool:
    return name in inspect.signature(normalize_kite_session).parameters


def _fetchone_int(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[Any] | None = None,
) -> int:
    row = conn.execute(sql, params or []).fetchone()
    if row is None:
        raise RuntimeError("Expected aggregate row from DuckDB, got None")
    return int(row[0])


def _query_counts(conn: duckdb.DuckDBPyConnection, session_id: str) -> dict[str, Any]:
    silver_obs = _fetchone_int(
        conn,
        'SELECT COUNT(*) FROM "silver"."market_observations" WHERE capture_session_id = ?',
        [session_id],
    )

    receipts_count: int | None = None
    has_receipts = _fetchone_int(
        conn,
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'silver'
          AND table_name = 'native_option_chain_session_receipts'
        """,
    )
    if has_receipts:
        receipt_cols = {
            r[0] for r in conn.execute('DESCRIBE "silver"."native_option_chain_session_receipts"').fetchall()
        }
        col = "capture_session_id" if "capture_session_id" in receipt_cols else "session_id"
        receipts_count = _fetchone_int(
            conn,
            f'SELECT COUNT(*) FROM "silver"."native_option_chain_session_receipts" WHERE {col} = ?',
            [session_id],
        )

    return {
        "silver_market_observations": silver_obs,
        "silver_option_chain_receipts": receipts_count,
    }


def _replay_one(
    conn: duckdb.DuckDBPyConnection,
    *,
    session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    max_rows_override: int | None,
    allow_kite_source: bool,
    unified_fallback: bool,
    dry_run: bool,
) -> dict[str, Any]:
    cols = {r[0] for r in conn.execute('DESCRIBE "bronze"."event_variants_unified"').fetchall()}
    sid_col = "capture_session_id" if "capture_session_id" in cols else "session_id"
    breakdown = conn.execute(
        f"""
        SELECT source, payload_format, COUNT(*)
        FROM "bronze"."event_variants_unified"
        WHERE {sid_col} = ?
        GROUP BY 1, 2
        ORDER BY 3 DESC
        """,
        [session_id],
    ).fetchall()

    tick_rows = sum(
        int(cnt)
        for src, fmt, cnt in breakdown
        if fmt == "kite_decoded_tick_json@1" and (src == "kite_websocket" or (allow_kite_source and src == "kite"))
    )

    before = _query_counts(conn, session_id)
    if dry_run:
        return {
            "session_id": session_id,
            "mode": "DRY_RUN",
            "unified_breakdown": [(s, f, int(c)) for s, f, c in breakdown],
            "eligible_tick_rows": tick_rows,
            "effective_max_rows": max_rows_override if max_rows_override is not None else MAX_ROWS,
            "before": before,
        }

    kwargs: dict[str, Any] = {
        "capture_session_id": session_id,
        "parent_job_id": parent_job_id,
        "actor_id": actor_id,
        "code_revision": code_revision,
    }
    if _supports_kw("replay_unified_fallback"):
        kwargs["replay_unified_fallback"] = unified_fallback
    if _supports_kw("replay_allow_kite_source"):
        kwargs["replay_allow_kite_source"] = allow_kite_source
    if _supports_kw("max_rows_override"):
        kwargs["max_rows_override"] = max_rows_override

    started = time.perf_counter()
    result = normalize_kite_session(conn, **kwargs)
    elapsed_s = round(time.perf_counter() - started, 2)
    after = _query_counts(conn, session_id)

    return {
        "session_id": session_id,
        "mode": "REPLAYED",
        "elapsed_seconds": elapsed_s,
        "result": result,
        "before": before,
        "after": after,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Manual Silver replay for offloaded Bronze sessions.")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--session-id", default=DEFAULT_SESSION_ID)
    parser.add_argument("--include-historical-1m", action="store_true")
    parser.add_argument("--max-rows-override", type=int, default=10_500_000)
    parser.add_argument("--no-kite-source", action="store_true")
    parser.add_argument("--no-unified-fallback", action="store_true")
    parser.add_argument("--memory-limit", default=None, help="Optional DuckDB memory_limit, e.g. 12GB")
    parser.add_argument("--temp-directory", type=Path, default=None, help="Optional DuckDB temp_directory")
    parser.add_argument("--parent-job-id", default=None)
    parser.add_argument("--actor-id", default="replay_pruned_silver_session.py")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[1]
    revision = _code_revision(repo_root)
    _check_owner_lock(args.db_path)

    sessions = [args.session_id]
    if args.include_historical_1m:
        sessions.append(f"{args.session_id}-historical-1m")

    conn = duckdb.connect(str(args.db_path), read_only=args.dry_run)
    try:
        parent_job_id = args.parent_job_id
        if not args.dry_run and not parent_job_id:
            from nse_quant.data_platform.audit import AuditLedger

            ledger = AuditLedger(conn)
            ledger.initialize()
            _tables = {
                r[0]
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
                ).fetchall()
            }
            existing_job = None
            audit_tables = {
                r[0]
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'medallion_audit'"
                ).fetchall()
            }
            if "jobs" in audit_tables:
                row = conn.execute('SELECT job_id FROM "medallion_audit"."jobs" ORDER BY rowid DESC LIMIT 1').fetchone()
                if row:
                    existing_job = row[0]
            if existing_job:
                parent_job_id = existing_job
            else:
                parent_job_id = ledger.plan_job(
                    command_name="medallion.manual_silver_replay_root@1",
                    actor_id=args.actor_id,
                    scope_ref=f"session:{args.session_id}",
                    code_revision=revision,
                    parent_job_id=None,
                    config_hash="manual-replay-bootstrap",
                )
        if not args.dry_run:
            if args.memory_limit:
                conn.execute(f"SET memory_limit='{args.memory_limit}'")
            if args.temp_directory:
                args.temp_directory.mkdir(parents=True, exist_ok=True)
                escaped = str(args.temp_directory).replace("'", "''")
                conn.execute(f"SET temp_directory='{escaped}'")

        reports = [
            _replay_one(
                conn,
                session_id=sid,
                parent_job_id=parent_job_id,
                actor_id=args.actor_id,
                code_revision=revision,
                max_rows_override=args.max_rows_override,
                allow_kite_source=not args.no_kite_source,
                unified_fallback=not args.no_unified_fallback,
                dry_run=args.dry_run,
            )
            for sid in sessions
        ]
    finally:
        conn.close()

    print(json_codec.dumps_pretty(reports, sort_keys=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

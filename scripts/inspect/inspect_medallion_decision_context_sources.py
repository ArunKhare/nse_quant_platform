"""Read-only inventory of source and Gold tables for six-family context replay.

This is a diagnostic preflight, not a completeness, freshness, or acceptance test.
It never initializes schemas or invokes ingestion/build/publication code.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import duckdb

# (schema, table, timestamp column, optional scope column)
_TABLES: tuple[tuple[str, str, str, str | None], ...] = (
    ("silver", "market_candles_1m", "candle_ts", "symbol"),
    ("silver", "india_vix_eod_history", "trade_date", None),
    ("silver", "native_option_chain_snapshots", "snapshot_ts", "underlying"),
    ("silver", "native_option_quotes", "snapshot_ts", "underlying"),
    ("silver", "option_stream_revisions", "recorded_at", None),
    ("gold", "spot_feature_builds", "published_at", "symbol"),
    ("gold", "multi_timeframe_builds", "published_at", "symbol"),
    ("gold", "har_rv_builds_v2", "published_at", "symbol"),
    ("gold", "vrp_builds", "published_at", "underlying"),
    ("gold", "institutional_regime_builds", "published_at", "underlying"),
    ("gold", "option_chain_feature_sets", "recorded_at", None),
)


def _columns(conn: Any, schema: str, table: str) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema=? AND table_name=?
            """,
            [schema, table],
        ).fetchall()
    }


def inspect_sources(*, database: Path, symbol: str) -> dict[str, Any]:
    """Inventory known source/Gold tables without mutating the database."""
    if not isinstance(symbol, str) or not symbol or symbol != symbol.strip() or symbol != symbol.upper():
        raise ValueError("PREFLIGHT_SYMBOL_INVALID")
    if database.is_symlink() or not database.is_file():
        raise FileNotFoundError("PREFLIGHT_MEDALLION_DATABASE_MISSING_OR_UNSAFE")

    conn = duckdb.connect(str(database), read_only=True)
    try:
        items: list[dict[str, Any]] = []
        for schema, table, timestamp_column, scope_column in _TABLES:
            columns = _columns(conn, schema, table)
            if not columns:
                items.append({
                    "schema": schema,
                    "table": table,
                    "status": "MISSING",
                    "row_count": None,
                    "symbol_row_count": None,
                    "latest_timestamp": None,
                    "decision_eligibility_true_count": None,
                })
                continue

            qualified = f'"{schema}"."{table}"'
            total = conn.execute(f"SELECT count(*) FROM {qualified}").fetchone()
            if total is None:
                raise RuntimeError("PREFLIGHT_COUNT_UNAVAILABLE")

            scoped_count: int | None = None
            if scope_column is not None and scope_column in columns:
                scoped = conn.execute(
                    f"SELECT count(*) FROM {qualified} WHERE {scope_column}=?",
                    [symbol],
                ).fetchone()
                scoped_count = int(scoped[0]) if scoped is not None else 0

            latest: str | None = None
            if timestamp_column in columns:
                row = conn.execute(
                    f"SELECT max({timestamp_column}) FROM {qualified}"
                    + (f" WHERE {scope_column}=?" if scope_column in columns and scope_column is not None else ""),
                    [symbol] if scope_column is not None and scope_column in columns else [],
                ).fetchone()
                if row is not None and row[0] is not None:
                    latest = row[0].isoformat() if hasattr(row[0], "isoformat") else str(row[0])

            unsafe_count: int | None = None
            if "decision_eligibility_asserted" in columns:
                row = conn.execute(
                    f"SELECT count(*) FROM {qualified} WHERE decision_eligibility_asserted IS TRUE"
                ).fetchone()
                unsafe_count = int(row[0]) if row is not None else 0

            count = int(total[0])
            scoped_empty = scoped_count == 0 if scope_column is not None and scope_column in columns else count == 0
            items.append({
                "schema": schema,
                "table": table,
                "status": "EMPTY" if scoped_empty else "INVENTORIED",
                "row_count": count,
                "symbol_row_count": scoped_count,
                "latest_timestamp": latest,
                "decision_eligibility_true_count": unsafe_count,
            })

        missing = sum(item["status"] == "MISSING" for item in items)
        empty = sum(item["status"] == "EMPTY" for item in items)
        return {
            "status": "INVENTORY_ONLY",
            "symbol": symbol,
            "database": str(database.resolve()),
            "tables": items,
            "summary": {
                "table_count": len(items),
                "missing_table_count": missing,
                "empty_table_count": empty,
                "tables_with_decision_eligibility_true": sum(
                    item["decision_eligibility_true_count"] not in (None, 0) for item in items
                ),
            },
            "acceptance_asserted": False,
            "decision_eligibility_asserted": False,
        }
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--medallion-db", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    args = parser.parse_args(argv)
    try:
        report = inspect_sources(database=args.medallion_db.expanduser(), symbol=args.symbol)
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"status": "BLOCKED", "reason": f"{type(exc).__name__}:{str(exc)[:240]}"}))
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

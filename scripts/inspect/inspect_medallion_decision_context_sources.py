"""Discover and profile the actual tables in a unified Medallion database.

The command is read-only. It creates a JSON inventory report, not database
inventory rows, and does not initialize schemas or invoke pipeline builders.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

_EXPECTED: dict[str, str] = {
    "silver.market_candles_1m": "spot_features_and_har_rv_source",
    "silver.india_vix_eod_history": "institutional_regime_source",
    "silver.native_option_chain_snapshots": "native_option_surface_source",
    "silver.native_option_quotes": "native_option_surface_source",
    "silver.option_stream_revisions": "option_chain_source",
    "gold.spot_feature_builds": "spot_features",
    "gold.multi_timeframe_builds": "multi_timeframe",
    "gold.har_rv_builds_v2": "har_rv",
    "gold.vrp_builds": "vrp",
    "gold.institutional_regime_builds": "institutional_regime",
    "gold.option_chain_feature_sets": "option_chain",
}
_SCOPE_COLUMNS = ("symbol", "underlying")
_TIME_COLUMNS = (
    "candle_ts",
    "snapshot_ts",
    "event_ts",
    "market_as_of",
    "as_of",
    "published_at",
    "recorded_at",
    "normalized_at",
    "trade_date",
    "session_date",
    "imported_at",
    "created_at",
)


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _columns(conn: Any, schema: str, table: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema=? AND table_name=?
        ORDER BY ordinal_position
        """,
        [schema, table],
    ).fetchall()
    return [str(row[0]) for row in rows]


def _latest_column(columns: list[str]) -> str | None:
    available = set(columns)
    return next((name for name in _TIME_COLUMNS if name in available), None)


def inspect_sources(*, database: Path, symbol: str) -> dict[str, Any]:
    """Discover every user table/view and profile its actual contents."""
    if (
        not isinstance(symbol, str)
        or not symbol
        or symbol != symbol.strip()
        or symbol != symbol.upper()
    ):
        raise ValueError("PREFLIGHT_SYMBOL_INVALID")
    if database.is_symlink() or not database.is_file():
        raise FileNotFoundError("PREFLIGHT_MEDALLION_DATABASE_MISSING_OR_UNSAFE")

    conn = duckdb.connect(str(database), read_only=True)
    try:
        objects = conn.execute(
            """
            SELECT table_schema, table_name, table_type
            FROM information_schema.tables
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
              AND table_type IN ('BASE TABLE', 'VIEW')
            ORDER BY table_schema, table_name
            """
        ).fetchall()

        items: list[dict[str, Any]] = []
        for schema_value, table_value, type_value in objects:
            schema, table, object_type = str(schema_value), str(table_value), str(type_value)
            columns = _columns(conn, schema, table)
            qualified = f"{_quote(schema)}.{_quote(table)}"
            count_row = conn.execute(f"SELECT count(*) FROM {qualified}").fetchone()
            if count_row is None:
                raise RuntimeError("PREFLIGHT_COUNT_UNAVAILABLE")
            row_count = int(count_row[0])

            scope_column = next((name for name in _SCOPE_COLUMNS if name in columns), None)
            symbol_count: int | None = None
            if scope_column is not None:
                scoped = conn.execute(
                    f"SELECT count(*) FROM {qualified} WHERE {_quote(scope_column)}=?",
                    [symbol],
                ).fetchone()
                symbol_count = int(scoped[0]) if scoped is not None else 0

            timestamp_column = _latest_column(columns)
            latest_timestamp: str | None = None
            if timestamp_column is not None:
                latest = conn.execute(
                    f"SELECT max({_quote(timestamp_column)}) FROM {qualified}"
                    + (
                        f" WHERE {_quote(scope_column)}=?"
                        if scope_column is not None
                        else ""
                    ),
                    [symbol] if scope_column is not None else [],
                ).fetchone()
                if latest is not None and latest[0] is not None:
                    value = latest[0]
                    latest_timestamp = value.isoformat() if hasattr(value, "isoformat") else str(value)

            unsafe_count: int | None = None
            if "decision_eligibility_asserted" in columns:
                unsafe = conn.execute(
                    f"SELECT count(*) FROM {qualified} "
                    "WHERE decision_eligibility_asserted IS TRUE"
                ).fetchone()
                unsafe_count = int(unsafe[0]) if unsafe is not None else 0

            key = f"{schema}.{table}"
            scoped_count = symbol_count if symbol_count is not None else row_count
            items.append(
                {
                    "schema": schema,
                    "table": table,
                    "object_type": object_type,
                    "role": _EXPECTED.get(key, "unmapped"),
                    "status": "EMPTY" if scoped_count == 0 else "INVENTORIED",
                    "row_count": row_count,
                    "scope_column": scope_column,
                    "symbol_row_count": symbol_count,
                    "latest_timestamp_column": timestamp_column,
                    "latest_timestamp": latest_timestamp,
                    "columns": columns,
                    "decision_eligibility_true_count": unsafe_count,
                }
            )

        discovered = {f"{item['schema']}.{item['table']}" for item in items}
        missing_expected = [
            {"dataset": key, "role": role}
            for key, role in _EXPECTED.items()
            if key not in discovered
        ]
        return {
            "inventory_version": "medallion-database-inventory@1",
            "status": "INVENTORY_CREATED",
            "generated_at": datetime.now(UTC).isoformat(),
            "symbol": symbol,
            "database": str(database.resolve()),
            "objects": items,
            "missing_expected_datasets": missing_expected,
            "summary": {
                "object_count": len(items),
                "table_count": sum(item["object_type"] == "BASE TABLE" for item in items),
                "view_count": sum(item["object_type"] == "VIEW" for item in items),
                "empty_object_count": sum(item["status"] == "EMPTY" for item in items),
                "unmapped_object_count": sum(item["role"] == "unmapped" for item in items),
                "missing_expected_dataset_count": len(missing_expected),
                "objects_with_decision_eligibility_true": sum(
                    item["decision_eligibility_true_count"] not in (None, 0)
                    for item in items
                ),
            },
            "acceptance_asserted": False,
            "decision_eligibility_asserted": False,
        }
    finally:
        conn.close()


def _write_report(path: Path, report: dict[str, Any], database: Path) -> None:
    if path.is_symlink():
        raise ValueError("PREFLIGHT_OUTPUT_MUST_NOT_BE_SYMLINK")
    if path.resolve() == database.resolve():
        raise ValueError("PREFLIGHT_OUTPUT_MUST_NOT_OVERWRITE_DATABASE")
    temporary = path.with_suffix(path.suffix + ".tmp")
    if temporary.is_symlink():
        raise ValueError("PREFLIGHT_TEMP_OUTPUT_MUST_NOT_BE_SYMLINK")
    rendered = json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary.write_text(rendered, encoding="utf-8")
    temporary.replace(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--medallion-db", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--output", type=Path, help="Optional JSON inventory report path")
    args = parser.parse_args(argv)
    database = args.medallion_db.expanduser()
    try:
        report = inspect_sources(database=database, symbol=args.symbol)
        if args.output is not None:
            output = args.output.expanduser()
            _write_report(output, report, database)
            print(
                json.dumps(
                    {
                        "status": report["status"],
                        "report_path": str(output),
                        "summary": report["summary"],
                        "missing_expected_datasets": report["missing_expected_datasets"],
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
        else:
            print(json.dumps(report, indent=2, sort_keys=True))
    except Exception as exc:  # noqa: BLE001
        print(
            json.dumps(
                {"status": "BLOCKED", "reason": f"{type(exc).__name__}:{str(exc)[:240]}"}
            )
        )
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
